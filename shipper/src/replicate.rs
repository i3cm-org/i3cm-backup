//! Replica out of house: copies from the in-house target set by set what a signed head state
//! covers, checks every object without keys (signed descriptor, manifest chain up to the signed
//! tip, ciphertext checksums), writes it under its own retention, and writes a signed
//! acknowledgement back into the in-house target. The production instance has no route to the
//! replica. Holder files and tenant lists are copied as they are, also those added later.
//!
//! The same pass is the dead man's switch at the target: no valid signed head state of the
//! current set for `dead` (15 min) raises an alarm; so do invalid head states, a head state older
//! than one seen before (rollback), and a new set that gets no head state.

use crate::alerts::{Alerter, alert};
use crate::config::{Alerts, Policy};
use crate::crypto::SigningKey;
use crate::journal::{ZERO, sha256_hex};
use crate::layout::{self, HeadChain, HeadsBody, KIND_ACK, KIND_HEADS, Manifest, ObjRef, ReplicaAck, Signed};
use crate::state::Alert;
use crate::store::ObjectStore;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

/// A head state dated more than this into the future is not believed.
const CLOCK_SKEW: i64 = 300;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct ReplChain {
    pub last: i64,
    pub last_entry: String,
    pub last_manifest: String,
    pub last_manifest_key: Option<String>,
    pub complete: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReplSet {
    pub chains: BTreeMap<String, ReplChain>,
    pub heads_key: Option<String>,
    /// Highest head state number seen, by signing key.
    #[serde(default)]
    pub heads_n: BTreeMap<String, u64>,
    /// When the last pass renewing the retention on the replica ended.
    #[serde(default)]
    pub renewed_at: Option<DateTime<Utc>>,
    /// Hash and number of the last head state copied: the next must follow it.
    #[serde(default)]
    pub heads_hash: Option<String>,
    #[serde(default)]
    pub heads_last_n: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ReplState {
    #[serde(default)]
    pub sets: BTreeMap<String, ReplSet>,
    #[serde(default)]
    pub alerts: BTreeMap<String, Alert>,
    /// Webhook events not yet delivered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outbox: Vec<crate::alerts::Queued>,
}

pub struct Heads {
    pub key: String,
    pub bytes: Vec<u8>,
    pub body: HeadsBody,
}

/// Newest valid signed head state of a set (`store` is the set), and what was found invalid on
/// the way (newer objects under `heads/` that do not verify, belong to another set, or are dated
/// in the future).
pub async fn latest_heads(store: &dyn ObjectStore, set: &str, trusted: &[String], now: DateTime<Utc>) -> Result<(Option<Heads>, Vec<String>)> {
    let keys = store.list("heads/", None).await?;
    let mut invalid = vec![];
    for k in keys.iter().rev() {
        let check = async {
            // the name carries the time: a name in the future is skipped without being read
            let stamp = k
                .strip_prefix("heads/")
                .and_then(|x| x.split('-').next())
                .and_then(|x| chrono::NaiveDateTime::parse_from_str(x, "%Y%m%dT%H%M%S%.6fZ").ok());
            let stamp = stamp.context("name does not carry a time")?.and_utc();
            anyhow::ensure!((stamp - now).num_seconds() <= CLOCK_SKEW, "named {} in the future", stamp);
            let bytes = store.get(k).await?.context("listed but not found")?;
            let body: HeadsBody = serde_json::from_slice(&Signed::open(&bytes, KIND_HEADS, trusted)?)?;
            anyhow::ensure!(body.v == layout::VERSION, "unknown head state version {}", body.v);
            anyhow::ensure!(body.set == set, "belongs to set {}", body.set);
            anyhow::ensure!((body.at - now).num_seconds() <= CLOCK_SKEW, "dated {} in the future", body.at);
            anyhow::ensure!(layout::heads_key(body.at, body.n) == *k, "stored under another name than its content says");
            Ok::<_, anyhow::Error>(Heads { key: k.clone(), bytes, body })
        };
        match check.await {
            Ok(h) => return Ok((Some(h), invalid)),
            Err(e) => invalid.push(format!("{k}: {e:#}")),
        }
    }
    Ok((None, invalid))
}

/// Dead man's switch: an alert if the newest valid head state is older than `dead`, or missing.
pub fn deadman(target: &str, heads: Option<&HeadsBody>, alerts: &Alerts, now: DateTime<Utc>) -> Option<Alert> {
    match heads {
        None => Some(alert("backup.target_dead", "alarm", target, None, now, format!("no valid signed head state on {target}"))),
        // a sealed set, or one whose chains are all closed, gets no more head states on purpose
        Some(h) if h.at_rest() => None,
        Some(h) => {
            let age = (now - h.at).to_std().unwrap_or_default();
            (age >= alerts.dead).then(|| {
                alert(
                    "backup.target_dead",
                    "alarm",
                    target,
                    None,
                    now,
                    format!("newest signed head state on {target} is {}s old", age.as_secs()),
                )
            })
        }
    }
}

pub struct Replicator {
    pub name: String,
    pub from_name: String,
    pub src: Arc<dyn ObjectStore>,
    pub dst: Arc<dyn ObjectStore>,
    pub policy: Policy,
    pub signer: Arc<SigningKey>,
    /// Keys trusted for head states (the instance's).
    pub trusted: Vec<String>,
    pub alerts: Alerts,
    pub alerter: Alerter,
    pub state_path: PathBuf,
    pub state: ReplState,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub struct ReplReport {
    pub manifests: usize,
    pub objects: usize,
    pub errors: Vec<String>,
}

impl Replicator {
    pub fn load_state(path: &std::path::Path) -> Result<ReplState> {
        match std::fs::read(path) {
            Ok(d) if d.is_empty() => Ok(ReplState::default()),
            Ok(d) => Ok(serde_json::from_slice(&d)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(ReplState::default()),
            Err(e) => Err(e.into()),
        }
    }

    fn save(&self) -> Result<()> {
        crate::state::write_atomic(&self.state_path, &serde_json::to_vec_pretty(&self.state)?)
    }

    async fn copy(&self, src: &dyn ObjectStore, dst: &dyn ObjectStore, key: &str, sha: &str, data: Option<Vec<u8>>, now: DateTime<Utc>) -> Result<bool> {
        if let Some(m) = dst.head(key).await? {
            if m.sha256.as_deref() == Some(sha) {
                return Ok(false);
            }
            bail!("replica {} holds {key} with other content", self.name);
        }
        let data = match data {
            Some(d) => d,
            None => src.get(key).await?.with_context(|| format!("{key} missing on {}", self.from_name))?,
        };
        if sha256_hex(&data) != sha {
            bail!("{key} on {} does not match its checksum (bit rot or tampering)", self.from_name);
        }
        let r = dst.put(key, data, self.policy.retain_until(now)).await?;
        let m = dst.head(key).await?.with_context(|| format!("{key} not on the replica right after writing"))?;
        if m.sha256.as_deref() != Some(r.sha256.as_str()) {
            bail!("replica holds other content for {key} than written");
        }
        if self.policy.lock.require && self.policy.lock.days > 0 && m.retain_until.is_none() {
            bail!("replica did not confirm the retention of {key}");
        }
        Ok(true)
    }

    /// Copy a record: whole, or in the same parts (so its composite checksum stays the same).
    async fn copy_obj(&self, src: &dyn ObjectStore, dst: &dyn ObjectStore, o: &ObjRef, now: DateTime<Utc>) -> Result<bool> {
        if let Some(sha) = &o.sha256 {
            return self.copy(src, dst, &o.key, sha, None, now).await;
        }
        let sum = o.stored_checksum();
        if let Some(m) = dst.head_full(&o.key).await? {
            if m.checksum().as_deref() == Some(sum.as_str()) {
                return Ok(false);
            }
            bail!("replica {} holds {} with other content", self.name, o.key);
        }
        let m = src.head(&o.key).await?.with_context(|| format!("{} missing on {}", o.key, self.from_name))?;
        anyhow::ensure!(m.size == o.size, "{} on {} has another size than its manifest says", o.key, self.from_name);
        let up = dst.multipart_start(&o.key, self.policy.retain_until(now)).await?;
        let mut parts = vec![];
        let mut off = 0u64;
        // one part at a time: a record in parts is never held whole
        for (i, p) in o.parts.iter().enumerate() {
            let chunk = match src.get_range(&o.key, off, p.size).await {
                Ok(Some(c)) => c,
                Ok(None) => {
                    let _ = dst.multipart_abort(&o.key, &up).await;
                    bail!("{} vanished on {}", o.key, self.from_name);
                }
                Err(e) => {
                    let _ = dst.multipart_abort(&o.key, &up).await;
                    return Err(e);
                }
            };
            off += p.size;
            if chunk.len() as u64 != p.size || sha256_hex(&chunk) != p.sha256 {
                let _ = dst.multipart_abort(&o.key, &up).await;
                bail!("part {} of {} on {} does not match its checksum (bit rot or tampering)", i + 1, o.key, self.from_name);
            }
            match dst.multipart_part(&o.key, &up, i as u32 + 1, chunk).await {
                Ok(u) => parts.push(u),
                Err(e) => {
                    let _ = dst.multipart_abort(&o.key, &up).await;
                    return Err(e);
                }
            }
        }
        let r = dst.multipart_complete(&o.key, &up, &parts).await?;
        let m = dst.head_full(&o.key).await?.with_context(|| format!("{} not on the replica right after writing", o.key))?;
        anyhow::ensure!(
            m.checksum().as_deref() == Some(r.sha256.as_str()) && r.sha256 == sum,
            "replica holds other content for {} than written",
            o.key
        );
        if self.policy.lock.require && self.policy.lock.days > 0 && m.retain_until.is_none() {
            bail!("replica did not confirm the retention of {}", o.key);
        }
        Ok(true)
    }

    /// Bring one chain up to the signed head state: first walk the manifests from the known
    /// position to the signed tip and check the chain, only then copy.
    async fn chain(&self, src: &dyn ObjectStore, dst: &dyn ObjectStore, hc: &HeadChain, rc: &mut ReplChain, now: DateTime<Utc>, rep: &mut ReplReport) -> Result<bool> {
        if rc.last_manifest == hc.manifest {
            return Ok(false);
        }
        let keys = src.list(&layout::manifest_prefix(&hc.chain), rc.last_manifest_key.as_deref()).await?;
        let (mut last, mut mhash, mut ehash) = (rc.last, rc.last_manifest.clone(), rc.last_entry.clone());
        let mut walk: Vec<(String, Vec<u8>, Manifest)> = vec![];
        for k in keys {
            let bytes = src.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
            let m = Manifest::parse(&bytes).with_context(|| k.clone())?;
            m.follows(&mhash, last, &ehash).with_context(|| format!("{k} on {}", self.from_name))?;
            if m.last > hc.last {
                bail!("{k} on {} goes beyond the signed head state without reaching its manifest", self.from_name);
            }
            last = m.last;
            ehash = m.last_entry.clone();
            mhash = layout::manifest_hash(&bytes);
            walk.push((k, bytes, m));
            if mhash == hc.manifest {
                break;
            }
        }
        if mhash != hc.manifest || last != hc.last || ehash != hc.last_entry {
            bail!(
                "the manifests of {} on {} do not lead to the signed head state ({} of {})",
                hc.chain,
                self.from_name,
                last,
                hc.last
            );
        }
        for (k, bytes, m) in walk {
            if let Some(seg) = &m.segment {
                rep.objects += self.copy_obj(src, dst, seg, now).await? as usize;
            }
            for b in &m.blobs {
                rep.objects += self.copy_obj(src, dst, &b.obj(&hc.chain), now).await? as usize;
            }
            let h = sha256_hex(&bytes);
            rep.objects += self.copy(src, dst, &k, &h, Some(bytes), now).await? as usize;
            rep.manifests += 1;
            rc.last = m.last;
            rc.last_entry = m.last_entry.clone();
            rc.last_manifest = h;
            rc.last_manifest_key = Some(k);
        }
        Ok(true)
    }

    /// One set: descriptor and holder files, then every chain of its newest valid head state.
    /// Returns that head state.
    async fn set_round(&mut self, set: &str, now: DateTime<Utc>, rep: &mut ReplReport, alerts: &mut Vec<Alert>) -> Result<Option<HeadsBody>> {
        let prefix = layout::set_prefix(set);
        let src = crate::store::Sub::new(self.src.clone(), prefix.clone());
        let dst = crate::store::Sub::new(self.dst.clone(), prefix.clone());
        // the descriptor is signed: copied as it is, after the check
        let dbytes = src.get(layout::DESCRIPTOR).await?.context("descriptor vanished")?;
        self.copy(&src, &dst, layout::DESCRIPTOR, &sha256_hex(&dbytes), Some(dbytes), now).await?;
        // holder files (each a data key wrapped for one holder); tenant lists go with the head
        // states that name them
        for k in src.list("holders/", None).await? {
            if dst.head(&k).await?.is_none() {
                let data = src.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
                rep.objects += self.copy(&src, &dst, &k, &sha256_hex(&data), Some(data), now).await? as usize;
            }
        }
        let (heads, invalid) = latest_heads(&src, set, &self.trusted, now).await?;
        for i in &invalid {
            alerts.push(alert("backup.heads_invalid", "alarm", &self.from_name, None, now, format!("set {set}: {i}")));
        }
        let Some(h) = heads else { return Ok(None) };
        let mut st = self.state.sets.get(set).cloned().unwrap_or_default();
        let seen = st.heads_n.get(&h.body.key_id).copied().unwrap_or(0);
        if h.body.n < seen {
            alerts.push(alert(
                "backup.heads_rollback",
                "alarm",
                &self.from_name,
                None,
                now,
                format!(
                    "set {set}: newest valid head state on {} is number {}, but {} was seen before",
                    self.from_name, h.body.n, seen
                ),
            ));
            return Ok(Some(h.body));
        }
        st.heads_n.insert(h.body.key_id.clone(), h.body.n);
        let mut errors = 0;
        for hc in &h.body.chains {
            let mut rc = st.chains.get(&hc.chain).cloned().unwrap_or(ReplChain {
                last: 0,
                last_entry: ZERO.into(),
                last_manifest: layout::ZERO.into(),
                last_manifest_key: None,
                complete: 0,
            });
            let res = async {
                self.chain(&src, &dst, hc, &mut rc, now, rep).await?;
                if rc.last_manifest == hc.manifest && rc.complete < hc.complete {
                    rc.complete = hc.complete;
                }
                // one acknowledgement per position and head state (also the replica's heartbeat);
                // a repeat after a crash finds it there
                let key = layout::ack_key(&self.name, &hc.chain, rc.last, rc.complete, h.body.n);
                if rc.last > 0 && src.head(&key).await?.is_none() {
                    let ack = ReplicaAck {
                        v: layout::VERSION,
                        replica: self.name.clone(),
                        chain: hc.chain.clone(),
                        last: rc.last,
                        manifest: rc.last_manifest.clone(),
                        complete: rc.complete,
                        at: now,
                    };
                    let r = src.put(&key, Signed::sign(&self.signer, KIND_ACK, &ack)?, self.policy.retain_until(now)).await?;
                    let m = src.head(&key).await?.with_context(|| format!("acknowledgement {key} not found right after writing"))?;
                    anyhow::ensure!(m.sha256.as_deref() == Some(r.sha256.as_str()), "acknowledgement {key}: other content on {}", self.from_name);
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            if let Err(e) = res {
                let msg = format!("set {set}: {e:#}");
                tracing::error!(replica = %self.name, chain = %hc.chain, "{msg}");
                alerts.push(alert("backup.replica_error", "alarm", &self.name, Some(&hc.chain), now, msg.clone()));
                rep.errors.push(msg);
                errors += 1;
            }
            if rc.last < hc.last {
                alerts.push(alert(
                    "backup.replica_behind",
                    "warn",
                    &self.name,
                    Some(&hc.chain),
                    now,
                    format!("replica {} is at {} of {} in set {set}", self.name, rc.last, hc.last),
                ));
            }
            st.chains.insert(hc.chain.clone(), rc);
            self.state.sets.insert(set.into(), st.clone());
            self.save()?;
        }
        // a running set: the replica renews the retention of its records like the shipper does
        let days = self.policy.lock.days as i64;
        if days > 0 && h.body.successor.is_none() && !h.body.sealed && st.renewed_at.is_none_or(|t| now - t >= chrono::Duration::days(days) / 4) {
            let full = chrono::Duration::days(days);
            let mut failed = None;
            for k in dst.list("", None).await? {
                let Some(m) = dst.head(&k).await? else { continue };
                let until = m.retain_until.unwrap_or(now);
                if until - now < full / 2
                    && let Err(e) = dst.extend_retention(&k, (self.policy.lock.mode, now + full)).await
                {
                    failed = Some(match failed {
                        Some((u, x)) if u <= until => (u, x),
                        _ => (until, format!("{e:#}")),
                    });
                }
            }
            match failed {
                Some((until, e)) => {
                    let lvl = if until - now < full / 4 { "alarm" } else { "warn" };
                    alerts.push(alert(
                        "backup.retention_error",
                        lvl,
                        &self.name,
                        None,
                        now,
                        format!("set {set}: the retention on the replica could not be renewed (earliest end {until}): {e}"),
                    ));
                }
                None => st.renewed_at = Some(now),
            }
            self.state.sets.insert(set.into(), st.clone());
        }
        // the head states go to the replica only once it holds everything the newest names: every
        // one not yet there, in order, each following the one before (number and hash), with the
        // tenant list it names checked against it
        if errors == 0 && st.heads_key.as_deref() != Some(h.key.as_str()) {
            if let Err(e) = self.copy_heads(&src, &dst, set, &h.key, &mut st, now, alerts).await {
                let msg = format!("set {set}: {e:#}");
                alerts.push(alert("backup.replica_error", "alarm", &self.name, None, now, msg.clone()));
                rep.errors.push(msg);
            }
            self.state.sets.insert(set.into(), st);
            self.save()?;
        }
        Ok(Some(h.body))
    }

    #[allow(clippy::too_many_arguments)]
    async fn copy_heads(&self, src: &dyn ObjectStore, dst: &dyn ObjectStore, set: &str, newest: &str, st: &mut ReplSet, now: DateTime<Utc>, alerts: &mut Vec<Alert>) -> Result<()> {
        for k in src.list("heads/", st.heads_key.as_deref()).await? {
            if k.as_str() > newest {
                break;
            }
            let bytes = src.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
            let body = match Signed::open(&bytes, KIND_HEADS, &self.trusted).and_then(|b| Ok(serde_json::from_slice::<HeadsBody>(&b)?)) {
                Ok(b) if b.set == set && layout::heads_key(b.at, b.n) == k => b,
                // not a head state of this set: never copied (the newest valid one is reported)
                Ok(_) | Err(_) => {
                    alerts.push(alert(
                        "backup.heads_invalid",
                        "alarm",
                        &self.from_name,
                        None,
                        now,
                        format!("set {set}: {k} does not verify"),
                    ));
                    continue;
                }
            };
            let follows = match (&st.heads_hash, st.heads_key.is_some()) {
                (Some(prev), _) => body.prev == *prev && body.n == st.heads_last_n + 1,
                // the first head state of the set
                (None, false) => body.prev == layout::ZERO && body.n == 1,
                // a state from before the chain was kept: taken as it is
                (None, true) => true,
            };
            if !follows {
                alerts.push(alert(
                    "backup.heads_invalid",
                    "alarm",
                    &self.from_name,
                    None,
                    now,
                    format!("set {set}: head state {k} (number {}) does not follow the one before (number {})", body.n, st.heads_last_n),
                ));
                return Ok(());
            }
            if let Some(t) = &body.tenants {
                self.copy_obj(src, dst, t, now).await.with_context(|| format!("tenant list named by {k}"))?;
            }
            self.copy(src, dst, &k, &sha256_hex(&bytes), Some(bytes.clone()), now).await?;
            st.heads_key = Some(k.clone());
            st.heads_hash = Some(sha256_hex(&bytes));
            st.heads_last_n = body.n;
        }
        Ok(())
    }

    pub async fn round(&mut self, now: DateTime<Utc>) -> Result<ReplReport> {
        let mut rep = ReplReport::default();
        if self.policy.lock.require && !self.dst.lock_enabled().await? {
            bail!("replica {} has no Object Lock", self.name);
        }
        let mut alerts: Vec<Alert> = vec![];
        // the current set: the newest with a valid head state that no other names as predecessor
        let mut with_heads: Vec<HeadsBody> = vec![];
        let mut descriptors: BTreeMap<String, crate::layout::SetDescriptor> = BTreeMap::new();
        let mut replaced: std::collections::BTreeSet<String> = Default::default();
        let mut replaced_at: BTreeMap<String, DateTime<Utc>> = BTreeMap::new();
        let mut newest_without_heads: Option<crate::layout::SetDescriptor> = None;
        for set in crate::sets::list(&*self.src).await? {
            let d = match crate::sets::descriptor(&*self.src, &set, &self.trusted).await {
                Ok(Some(d)) => d,
                // being written, or retired on the target
                Ok(None) => continue,
                Err(e) => {
                    alerts.push(alert("backup.set_invalid", "alarm", &self.from_name, None, now, format!("{e:#}")));
                    continue;
                }
            };
            if let Some(p) = &d.predecessor {
                replaced.insert(p.clone());
                replaced_at.insert(p.clone(), d.created_at);
            }
            descriptors.insert(set.clone(), d.clone());
            match self.set_round(&set, now, &mut rep, &mut alerts).await {
                Ok(Some(h)) => {
                    with_heads.push(h);
                    newest_without_heads = None;
                }
                Ok(None) => newest_without_heads = Some(d),
                Err(e) => {
                    let msg = format!("set {set}: {e:#}");
                    alerts.push(alert("backup.replica_error", "alarm", &self.name, None, now, msg.clone()));
                    rep.errors.push(msg);
                }
            }
        }
        // of two sets built beside the same one, or beside one that named another its successor, one
        // belongs to a second drone (a copied volume): both count then
        // (a descriptor alone, left by a set that never got a head state, is no drone)
        let beside = |p: &str| {
            let of = |h: &&HeadsBody| descriptors.get(&h.set).is_some_and(|d| d.beside && d.predecessor.as_deref() == Some(p));
            with_heads.iter().filter(of).count()
        };
        // a set its drone still builds beside the running one: neither a second running set, nor
        // the current one, nor the end of its predecessor
        let building: Vec<String> = with_heads
            .iter()
            .filter_map(|h| {
                let d = descriptors.get(&h.set).filter(|d| d.beside)?;
                let p = d.predecessor.as_ref()?;
                let old = with_heads.iter().find(|x| &x.set == p)?;
                (old.successor.is_none() && beside(p) == 1 && !crate::sets::has_replaced(d, descriptors.get(p)?, old)).then(|| h.set.clone())
            })
            .collect();
        for b in &building {
            if let Some(p) = descriptors.get(b).and_then(|d| d.predecessor.as_ref()) {
                replaced.remove(p);
            }
        }
        with_heads.retain(|h| !building.contains(&h.set));
        // two running sets of one target (two deployments under one name): the target is invalid
        let running: Vec<&str> = with_heads
            .iter()
            // a set named as predecessor that still gets head states after its successor began runs too
            .filter(|h| h.successor.is_none() && !h.sealed && replaced_at.get(&h.set).is_none_or(|t| h.at > *t))
            .map(|h| h.set.as_str())
            .collect();
        if running.len() > 1 {
            alerts.push(alert(
                "backup.set_invalid",
                "alarm",
                &self.from_name,
                None,
                now,
                format!("{} holds more than one running set: {}", self.from_name, running.join(", ")),
            ));
        }
        // a set a newer one names as predecessor is not current (also if the clock went back)
        let current = match with_heads.iter().rposition(|h| !replaced.contains(&h.set)) {
            Some(i) => Some(with_heads.swap_remove(i)),
            None => with_heads.pop(),
        };
        alerts.extend(deadman(&self.from_name, current.as_ref(), &self.alerts, now));
        if let Some(d) = newest_without_heads
            && (now - d.created_at).to_std().unwrap_or_default() >= self.alerts.dead
        {
            alerts.push(alert(
                "backup.set_without_heads",
                "alarm",
                &self.from_name,
                None,
                now,
                format!("set {} on {} was started {} and has no valid head state", d.set, self.from_name, d.created_at),
            ));
        }
        let name = self.name.clone();
        let (mine, theirs): (Vec<Alert>, Vec<Alert>) = alerts.into_iter().partition(|a| a.target == name);
        self.alerter.sync(&mut self.state.alerts, &name, mine, &mut self.state.outbox, now).await;
        let from = self.from_name.clone();
        self.alerter.sync(&mut self.state.alerts, &from, theirs, &mut self.state.outbox, now).await;
        self.save()?;
        Ok(rep)
    }
}
