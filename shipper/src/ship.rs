//! One target: read the journal, seal it with the data key of the target's current set, write
//! bases, segments, contents, manifests and signed head states, report watermarks back, raise
//! alerts; start a new set when told to, or when the target has none.

use crate::alerts::{Alerter, alert};
use crate::config::{Alerts, BinariesWhen, Policy, Replica, Target};
use crate::crypto::{self, SetKey, SigningKey};
use crate::journal::{Base, Entry, sha256_hex, verify_run};
use crate::keys::Keys;
use crate::layout::{
    self, BasePlain, BlobRef, HeadChain, HeadsBody, HolderRef, KIND_ACK, KIND_HEADS, KIND_SET, Manifest, ObjRef, ReplicaAck, Scope, SegmentPlain, SetDescriptor, Signed,
};
use crate::source::{Ack, Head, Source, TargetReport};
use crate::state::{Alert, ChainState, OldSet, StateFile, TargetState};
use crate::store::{ObjectStore, Receipt, Sub};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

const READ_BATCH: i64 = 256;
/// At most this many segment times are kept per chain (replica lag).
const SEG_TIMES_MAX: usize = 20_000;

struct SegInfo {
    first: i64,
    last: i64,
    last_entry: String,
    last_committed: DateTime<Utc>,
    epoch: i64,
    obj: ObjRef,
}

/// Why a chain does not ship. `Fork` stops its acknowledgements: the instance must not clean up
/// a journal that the target does not hold.
#[derive(Debug)]
enum ChainError {
    Fork(String),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for ChainError {
    fn from(e: anyhow::Error) -> Self {
        ChainError::Other(e)
    }
}

pub struct Shipper {
    pub name: String,
    pub mandatory: bool,
    pub location: String,
    pub avv: String,
    pub policy: Policy,
    pub target: Target,
    /// The whole bucket (sets, probes).
    pub root: Arc<dyn ObjectStore>,
    /// The current set (below `sets/<set>/`); the root until a set is open.
    pub store: Arc<dyn ObjectStore>,
    set_key: Option<SetKey>,
    pub source: Arc<dyn Source>,
    pub keys: Arc<Keys>,
    pub signer: Arc<SigningKey>,
    pub instance: String,
    pub alerts: Alerts,
    pub heads_interval: Duration,
    pub replicas: Vec<Replica>,
    /// Public keys of the replicas (acknowledgements).
    pub trusted_acks: Vec<String>,
    /// Keys of the instance's head states (own key and earlier ones), to continue after a lost state.
    pub trusted_heads: Vec<String>,
    pub config_hash: String,
    pub state_file: StateFile,
    pub state: TargetState,
    pub alerter: Alerter,
    /// Chains reconciled with the target since start (or since their last error).
    reconciled: BTreeSet<String>,
    /// The target is used by this process only (held for the shipper's life).
    _lock: std::fs::File,
    /// Chains with a gap after what the old set holds, while a new set is started for it.
    gapped: BTreeMap<String, i64>,
    /// The gaps behind `gapped`, settled once the new set is written.
    gap_ids: Vec<String>,
    /// A gap that made this round start a new set (raised as an alert once).
    gap_note: Option<String>,
    /// Chains forked in the last pass (acknowledged as holding nothing).
    forked: BTreeSet<String>,
    /// Heads of the source in the last round.
    source_heads: BTreeMap<String, Head>,
    lock_checked: bool,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct RoundReport {
    /// A new set was started in this round.
    pub new_set: Option<String>,
    /// Why a new set was started on its own: a gap the kernel recorded.
    pub gap: Option<String>,
    pub bases: usize,
    pub segments: usize,
    pub blobs: usize,
    pub heads: bool,
    pub errors: Vec<String>,
}

/// Whether a chain can be shipped from this first entry on, without a base: it is entry 0, and
/// not a genesis that stands for rows the journal does not hold (the genesis of an existing
/// instance, or of a new epoch after a restore). Only a genesis marked
/// `"empty": true` (a chain that starts without rows) or an ordinary first entry qualifies.
pub fn starts_whole(e: &Entry) -> bool {
    if e.seq != 0 {
        return false;
    }
    // an erased or unreadable payload could hide a genesis: take a base rather than lose rows
    e.events.iter().all(|ev| {
        let Some(p) = ev.payload.as_ref().filter(|_| !ev.erased) else { return false };
        match serde_json::from_slice::<serde_json::Value>(p) {
            Ok(v) if v["fact"] == "genesis" => v["empty"] == serde_json::Value::Bool(true) && v.get("from").is_none(),
            Ok(_) => true,
            Err(_) => false,
        }
    })
}

fn gap_id(g: &crate::source::Gap) -> String {
    format!("{}:{}", g.chain, g.from_seq)
}

fn level(lag: Duration, a: &Alerts) -> Option<(&'static str, &'static str)> {
    if lag >= a.alarm {
        Some(("backup.lag_alarm", "alarm"))
    } else if lag >= a.warn {
        Some(("backup.lag_warn", "warn"))
    } else {
        None
    }
}

fn age(now: DateTime<Utc>, t: DateTime<Utc>) -> Duration {
    (now - t).to_std().unwrap_or_default()
}

impl Shipper {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        target: &crate::config::Target,
        root: Arc<dyn ObjectStore>,
        source: Arc<dyn Source>,
        keys: Arc<Keys>,
        signer: Arc<SigningKey>,
        cfg: &crate::config::Config,
        config_hash: String,
    ) -> Result<Shipper> {
        target.validate_shipping().with_context(|| format!("target {}", target.name))?;
        std::fs::create_dir_all(&cfg.state_dir)?;
        let lock_path = cfg.state_dir.join(format!("target-{}.lock", target.name));
        let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path)?;
        lock.try_lock()
            .map_err(|_| anyhow::anyhow!("another process works on target {} ({} is locked)", target.name, lock_path.display()))?;
        let state_file = StateFile::new(&cfg.state_dir, &target.name);
        let state = state_file.load()?;
        let mut trusted_heads = cfg.trusted_heads_keys.clone();
        anyhow::ensure!(
            !cfg.trusted_ack_keys.contains(&signer.public_hex()),
            "the instance's signing key is listed in trusted_ack_keys; acknowledgements need keys of their own"
        );
        trusted_heads.push(signer.public_hex());
        Ok(Shipper {
            name: target.name.clone(),
            mandatory: target.mandatory,
            location: target.location.clone(),
            avv: target.avv.clone(),
            policy: target.policy.clone(),
            target: target.clone(),
            store: root.clone(),
            root,
            set_key: None,
            source,
            keys,
            signer,
            instance: cfg.instance.clone(),
            alerts: cfg.alerts.clone(),
            heads_interval: cfg.heads_interval,
            replicas: cfg.replicas.iter().filter(|r| r.via == target.name).cloned().collect(),
            trusted_acks: cfg.trusted_ack_keys.clone(),
            trusted_heads,
            config_hash,
            state_file,
            state,
            alerter: Alerter::new(cfg.alerts.webhook.clone()),
            reconciled: BTreeSet::new(),
            forked: BTreeSet::new(),
            gap_note: None,
            gapped: BTreeMap::new(),
            gap_ids: vec![],
            _lock: lock,
            source_heads: BTreeMap::new(),
            lock_checked: false,
        })
    }

    /// Confirm a write: the object is there with the expected checksum and, where the target
    /// requires it, under retention. This is the target's acknowledgement.
    async fn confirm(&self, r: &Receipt) -> Result<()> {
        self.confirm_on(&*self.store, r).await
    }

    async fn confirm_on(&self, store: &dyn ObjectStore, r: &Receipt) -> Result<()> {
        let m = store.head(&r.key).await?.with_context(|| format!("{} not found right after writing", r.key))?;
        if m.sha256.as_deref() != Some(r.sha256.as_str()) {
            bail!("{}: target holds other content than written", r.key);
        }
        if self.policy.lock.require && self.policy.lock.days > 0 && m.retain_until.is_none() {
            bail!("{}: target did not confirm the retention (Object Lock)", r.key);
        }
        Ok(())
    }

    async fn put(&self, key: &str, data: Vec<u8>, now: DateTime<Utc>) -> Result<Receipt> {
        let r = self.store.put(key, data, self.policy.retain_until(now)).await?;
        self.confirm(&r).await?;
        Ok(r)
    }

    /// The source's entry at `seq`, if it still holds it.
    async fn source_entry(&self, chain: &str, seq: i64) -> Result<Option<Entry>> {
        Ok(self.source.read(chain, seq - 1, 1).await?.into_iter().next().filter(|e| e.seq == seq))
    }

    /// Adopt manifests on the target the state does not know yet (a crash after writing, a lost
    /// state), so the shipper never writes a second manifest for the same position. A manifest is
    /// adopted only if it agrees with the source: within its head, and with the source's hash of
    /// its last entry where the source still holds it.
    async fn reconcile(&mut self, h: &Head) -> Result<(), ChainError> {
        let chain = h.chain.as_str();
        let p = self.sk()?.pseudonym(chain);
        let st = self.state.chains.entry(chain.into()).or_insert_with(|| ChainState::new(p.clone())).clone();
        let mut st = st;
        let keys = self.store.list(&layout::manifest_prefix(&p), st.last_manifest_key.as_deref()).await?;
        let mut adopted = vec![];
        let mut listed: BTreeSet<String> = BTreeSet::new();
        for k in keys {
            let bytes = self.store.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
            let m = Manifest::parse(&bytes).with_context(|| k.clone())?;
            m.follows(&st.last_manifest, st.shipped_seq, &st.shipped_hash)
                .map_err(|e| ChainError::Fork(format!("target {} holds {k}, which does not follow the known state: {e:#}", self.name)))?;
            if m.last > h.seq {
                return Err(ChainError::Fork(format!(
                    "target {} holds {k} beyond the source's head {} (restored source?)",
                    self.name, h.seq
                )));
            }
            if m.count > 0
                && let Some(e) = self.source_entry(chain, m.last).await?
                && e.hash != m.last_entry
            {
                return Err(ChainError::Fork(format!("target {} holds {k}, whose last entry differs from the source", self.name)));
            }
            for b in &m.blobs {
                st.unlisted.remove(&b.name);
                listed.insert(b.name.clone());
            }
            if m.count > 0 {
                adopted.push((m.first, m.last));
                st.late_n = 0;
            } else {
                st.late_n = layout::manifest_k(&k);
            }
            st.shipped_seq = m.last;
            st.shipped_hash = m.last_entry.clone();
            st.last_manifest = layout::manifest_hash(&bytes);
            st.last_manifest_key = Some(k.clone());
            st.epoch = m.epoch;
        }
        self.state.chains.insert(chain.into(), st);
        if !adopted.is_empty() {
            tracing::info!(target = %self.name, chain, "adopted {} manifests from the target", adopted.len());
            // contents of adopted entries the source still holds: check they are there
            let (first, last) = (adopted[0].0, adopted.last().expect("one").1);
            let sk = self.sk()?.clone();
            let mut after = first - 1;
            loop {
                let batch = self.source.read(chain, after, READ_BATCH).await?;
                let Some(l) = batch.last().map(|e| e.seq) else { break };
                for e in batch.iter().filter(|e| e.seq <= last) {
                    let erased = e.events.iter().any(|x| x.erased);
                    for r in e.verify(&e.prev)?.refs {
                        let name = sk.blob_name(chain, &r);
                        match self.store.head(&layout::blob_key(&p, &name)).await? {
                            None if !erased => {
                                let st = self.state.chains.get_mut(chain).expect("present");
                                st.pending_blobs.entry(e.seq).or_insert_with(|| (e.committed_at, vec![])).1.push(r);
                            }
                            // written but listed in no manifest seen (sent late before the state
                            // was lost): list it again, so replicas copy it
                            Some(meta) if !listed.contains(&name) => {
                                let st = self.state.chains.get_mut(chain).expect("present");
                                let sha256 = meta.sha256.context("content without sha256 mark")?;
                                st.unlisted.insert(
                                    name.clone(),
                                    BlobRef {
                                        name: name.clone(),
                                        size: meta.size,
                                        sha256,
                                    },
                                );
                                st.late = true;
                            }
                            _ => {}
                        }
                    }
                }
                if l >= last {
                    break;
                }
                after = l;
            }
        }
        let st = self.state.chains.get_mut(chain).expect("present");
        st.listed_complete = st.listed_complete.max(if st.unlisted.is_empty() { st.complete_seq() } else { -1 });
        self.reconciled.insert(chain.into());
        Ok(())
    }

    /// Write one content if it is not on the target yet. `Ok(false)`: the source does not have it.
    async fn ship_blob(&mut self, chain: &str, keys: &SetKey, sha: &str, now: DateTime<Utc>) -> Result<bool> {
        let st = self.state.chains.get(chain).expect("present");
        let p = st.pseudonym.clone();
        let name = keys.blob_name(chain, sha);
        if st.unlisted.contains_key(&name) {
            return Ok(true);
        }
        let key = layout::blob_key(&p, &name);
        let bref = if let Some(m) = self.store.head(&key).await? {
            BlobRef {
                name: name.clone(),
                size: m.size,
                sha256: m.sha256.context("content without sha256 mark")?,
            }
        } else {
            let Some(data) = self.source.blob(sha).await? else { return Ok(false) };
            if sha256_hex(&data) != sha {
                bail!("content {sha} in the source does not match its name");
            }
            let ct = keys.seal(&layout::blob_context(&p, &name), &data)?;
            let r = self.put(&key, ct, now).await?;
            BlobRef {
                name: name.clone(),
                size: r.size,
                sha256: r.sha256,
            }
        };
        self.state.chains.get_mut(chain).expect("present").unlisted.insert(name, bref);
        Ok(true)
    }

    /// Ship the contents an entry refers to now, or note them as pending. Content missing in the
    /// source of an entry with erased events is gone on purpose and waived (the format binds refs
    /// to the entry, not to a single event).
    async fn contents_of(&mut self, chain: &str, keys: &SetKey, e: &Entry, send: bool, now: DateTime<Utc>) -> Result<usize> {
        let refs = e.body()?.refs;
        let erased = e.events.iter().any(|x| x.erased);
        let mut sent = 0;
        let mut pending = vec![];
        for r in refs {
            if send {
                if self.ship_blob(chain, keys, &r, now).await? {
                    sent += 1;
                    continue;
                }
                if erased {
                    continue;
                }
            }
            pending.push(r);
        }
        let st = self.state.chains.get_mut(chain).expect("present");
        if pending.is_empty() {
            st.pending_blobs.remove(&e.seq);
        } else {
            st.pending_blobs.insert(e.seq, (e.committed_at, pending));
        }
        Ok(sent)
    }

    async fn ship_chain(&mut self, h: &Head, now: DateTime<Utc>, force: bool, rep: &mut RoundReport) -> Result<(), ChainError> {
        let keys = self.sk()?.clone();
        if !self.reconciled.contains(&h.chain) {
            self.reconcile(h).await?;
        }
        // a chain new in this set starts from genesis if the source still holds it from there,
        // else from a base
        {
            let st = &self.state.chains[&h.chain];
            if st.shipped_seq < 0 && st.last_manifest == layout::ZERO {
                let first = self.source.read(&h.chain, -1, 1).await?.into_iter().next();
                let from_genesis = first.as_ref().is_some_and(starts_whole);
                let first = first.map(|e| e.seq);
                if !from_genesis {
                    let Some(mut bs) = self.source.base_cut(std::slice::from_ref(&h.chain)).await? else {
                        return Err(anyhow::anyhow!("the journal of {} starts at {first:?} and the source makes no base", h.chain).into());
                    };
                    let b = bs.pop().with_context(|| format!("the source made no base of {}", h.chain))?;
                    self.write_base(&b, now).await?;
                    rep.bases += 1;
                }
            }
        }
        // the source must still be the one the target holds: a restored or rewritten source is a
        // fork, which ships nothing and acknowledges nothing until an operator decides
        {
            let st = &self.state.chains[&h.chain];
            if st.shipped_seq > h.seq {
                return Err(ChainError::Fork(format!(
                    "source head {} of {} is behind the target ({}): restored source?",
                    h.seq, h.chain, st.shipped_seq
                )));
            }
            if st.shipped_seq >= 0
                && let Some(e) = self.source_entry(&h.chain, st.shipped_seq).await?
                && e.hash != st.shipped_hash
            {
                return Err(ChainError::Fork(format!(
                    "entry {}#{} in the source differs from the one on the target",
                    h.chain, st.shipped_seq
                )));
            }
        }
        let max = self.policy.flush.max_bytes;
        loop {
            let st = self.state.chains.get(&h.chain).expect("reconciled");
            if st.shipped_seq >= h.seq {
                self.state.chains.get_mut(&h.chain).expect("present").first_unshipped_at = None;
                break;
            }
            let (start, prev) = (st.shipped_seq, st.shipped_hash.clone());
            let mut pending: Vec<Entry> = vec![];
            let mut bytes = 0u64;
            let mut after = start;
            'read: loop {
                let batch = self.source.read(&h.chain, after, READ_BATCH).await?;
                if batch.is_empty() {
                    break;
                }
                for e in batch {
                    // not beyond the head this pass works to
                    if e.seq > h.seq {
                        break 'read;
                    }
                    after = e.seq;
                    bytes += e.size();
                    pending.push(e);
                    if bytes >= max {
                        break 'read;
                    }
                }
            }
            if pending.is_empty() {
                break;
            }
            self.state.chains.get_mut(&h.chain).expect("present").first_unshipped_at = Some(pending[0].committed_at);
            verify_run(&pending, start, &prev).map_err(|e| ChainError::Fork(format!("the source's chain {} is broken, nothing shipped: {e:#}", h.chain)))?;
            if self.policy.binaries.when == BinariesWhen::Immediately {
                for e in &pending {
                    rep.blobs += self.contents_of(&h.chain, &keys, e, true, now).await?;
                }
            }
            let last = pending.last().expect("one").seq;
            let closing = force || h.closed && last == h.seq;
            if !self.policy.should_flush(bytes, Some(pending[0].committed_at), now, closing) {
                break;
            }
            let send = self.policy.binaries_now(now, true);
            if self.policy.binaries.when != BinariesWhen::Immediately {
                for e in &pending {
                    rep.blobs += self.contents_of(&h.chain, &keys, e, send, now).await?;
                }
            }
            self.write_segment(&h.chain, &keys, pending, now).await?;
            rep.segments += 1;
        }
        // contents still pending (a window, or missing in the source before)
        let may = match self.policy.binaries.when {
            BinariesWhen::Immediately | BinariesWhen::WithFlush => true,
            BinariesWhen::Window => self.policy.binaries_now(now, false),
        };
        if may {
            let shipped = self.state.chains[&h.chain].shipped_seq;
            let todo: Vec<(i64, DateTime<Utc>, Vec<String>)> = self.state.chains[&h.chain]
                .pending_blobs
                .iter()
                .filter(|(s, _)| **s <= shipped)
                .map(|(s, (t, v))| (*s, *t, v.clone()))
                .collect();
            for (seq, at, shas) in todo {
                let mut left = vec![];
                for sha in shas {
                    if self.ship_blob(&h.chain, &keys, &sha, now).await? {
                        rep.blobs += 1;
                        self.state.chains.get_mut(&h.chain).expect("present").late = true;
                    } else {
                        left.push(sha);
                    }
                }
                // erased since the entry was shipped: waived like in `contents_of`
                if !left.is_empty() && self.source_entry(&h.chain, seq).await?.is_some_and(|e| e.events.iter().any(|x| x.erased)) {
                    left.clear();
                }
                let st = self.state.chains.get_mut(&h.chain).expect("present");
                if left.is_empty() {
                    st.pending_blobs.remove(&seq);
                } else {
                    st.pending_blobs.insert(seq, (at, left));
                }
            }
        }
        // contents sent late are listed in a manifest of their own, so replicas copy them
        let st = &self.state.chains[&h.chain];
        if st.late && !st.unlisted.is_empty() {
            self.write_manifest(&h.chain, None, now).await?;
        } else if st.late || st.listed_complete < st.complete_seq() && st.unlisted.is_empty() {
            // nothing left unlisted (erased waived): what the manifests list is complete
            let st = self.state.chains.get_mut(&h.chain).expect("present");
            st.late = false;
            st.listed_complete = st.complete_seq();
        }
        let st = self.state.chains.get_mut(&h.chain).expect("present");
        st.closed = h.closed && st.shipped_seq >= h.seq;
        self.state_file.save(&self.state)?;
        Ok(())
    }

    /// Start a chain in the set from its base: the contents the rows refer to, the sealed base,
    /// and the base manifest that opens the chain's manifests.
    async fn write_base(&mut self, b: &Base, now: DateTime<Utc>) -> Result<()> {
        let keys = self.sk()?.clone();
        b.check()?;
        let p = self
            .state
            .chains
            .entry(b.chain.clone())
            .or_insert_with(|| ChainState::new(keys.pseudonym(&b.chain)))
            .pseudonym
            .clone();
        anyhow::ensure!(self.state.chains[&b.chain].last_manifest == layout::ZERO, "chain {} already started in this set", b.chain);
        let mut names = BTreeMap::new();
        for r in &b.refs {
            if !self.ship_blob(&b.chain, &keys, r, now).await? {
                bail!("content {r} of the base of {} is missing in the source", b.chain);
            }
            names.insert(r.clone(), keys.blob_name(&b.chain, r));
        }
        let plain = BasePlain { base: b.clone(), names }.pack()?;
        let ct = keys.seal(&layout::base_context(&p, b.seq), &plain)?;
        let key = layout::base_key(&p, b.seq, &crypto::random_key_hex()[..8]);
        let r = self.put(&key, ct, now).await?;
        let st = self.state.chains.get(&b.chain).expect("present").clone();
        let m = Manifest {
            v: 2,
            base: Some(ObjRef {
                key,
                size: r.size,
                sha256: r.sha256,
            }),
            chain: p.clone(),
            epoch: b.epoch,
            first: b.seq + 1,
            last: b.seq,
            count: 0,
            prev_manifest: layout::ZERO.into(),
            prev_entry: b.hash.clone(),
            last_entry: b.hash.clone(),
            segment: None,
            blobs: st.unlisted.values().cloned().collect(),
            last_committed: if self.policy.round_times { layout::round_minute(b.committed_at) } else { b.committed_at },
            written_at: if self.policy.round_times { layout::round_minute(now) } else { now },
        };
        let mbytes = serde_json::to_vec(&m)?;
        let mkey = layout::manifest_key(&p, b.seq + 1, b.seq, 0);
        self.put(&mkey, mbytes.clone(), now).await?;
        let st = self.state.chains.get_mut(&b.chain).expect("present");
        st.shipped_seq = b.seq;
        st.shipped_hash = b.hash.clone();
        st.last_manifest = layout::manifest_hash(&mbytes);
        st.last_manifest_key = Some(mkey);
        st.epoch = b.epoch;
        st.unlisted.clear();
        st.late = false;
        st.late_n = 0;
        st.listed_complete = st.complete_seq();
        self.state_file.save(&self.state)?;
        Ok(())
    }

    async fn write_segment(&mut self, chain: &str, keys: &SetKey, entries: Vec<Entry>, now: DateTime<Utc>) -> Result<()> {
        let p = self.state.chains[chain].pseudonym.clone();
        let (first, last) = (entries[0].seq, entries.last().expect("one").seq);
        let first_committed = entries[0].committed_at;
        let mut names = BTreeMap::new();
        for e in &entries {
            for r in e.body()?.refs {
                names.insert(r.clone(), keys.blob_name(chain, &r));
            }
        }
        let last_entry = entries.last().expect("one").hash.clone();
        let last_committed = entries.last().expect("one").committed_at;
        let epoch = entries.last().expect("one").epoch;
        let plain = SegmentPlain {
            chain: chain.into(),
            entries,
            names,
        }
        .pack()?;
        let ct = keys.seal(&layout::seg_context(&p, first, last), &plain)?;
        // the segment's key is unique per write: a repeat after a crash never clashes
        let key = layout::seg_key(&p, first, last, &crypto::random_key_hex()[..8]);
        let r = self.put(&key, ct, now).await?;
        let seg = SegInfo {
            first,
            last,
            last_entry,
            last_committed,
            epoch,
            obj: ObjRef {
                key,
                size: r.size,
                sha256: r.sha256,
            },
        };
        self.write_manifest(chain, Some(seg), now).await?;
        let st = self.state.chains.get_mut(chain).expect("present");
        st.seg_times.insert(last, first_committed);
        while st.seg_times.len() > SEG_TIMES_MAX {
            st.seg_times.pop_first();
        }
        Ok(())
    }

    /// Write the manifest of a segment, or (`None`) one that only lists contents sent late.
    async fn write_manifest(&mut self, chain: &str, seg: Option<SegInfo>, now: DateTime<Utc>) -> Result<()> {
        let st = self.state.chains.get(chain).expect("present").clone();
        let p = st.pseudonym.clone();
        let late = seg.is_none();
        let (first, last, last_entry, last_committed, epoch, obj) = match seg {
            Some(s) => (s.first, s.last, s.last_entry, s.last_committed, s.epoch, Some(s.obj)),
            None => (st.shipped_seq + 1, st.shipped_seq, st.shipped_hash.clone(), now, st.epoch, None),
        };
        let k = if late { st.late_n + 1 } else { 0 };
        let m = Manifest {
            v: 2,
            base: None,
            chain: p.clone(),
            epoch,
            first,
            last,
            count: last - first + 1,
            prev_manifest: st.last_manifest.clone(),
            prev_entry: st.shipped_hash.clone(),
            last_entry: last_entry.clone(),
            segment: obj,
            blobs: st.unlisted.values().cloned().collect(),
            last_committed: if self.policy.round_times {
                layout::round_minute(last_committed)
            } else {
                last_committed
            },
            written_at: if self.policy.round_times { layout::round_minute(now) } else { now },
        };
        let mbytes = serde_json::to_vec(&m)?;
        let mkey = layout::manifest_key(&p, first, last, k);
        self.put(&mkey, mbytes.clone(), now).await?;
        let st = self.state.chains.get_mut(chain).expect("present");
        st.shipped_seq = last;
        st.shipped_hash = last_entry;
        st.last_manifest = layout::manifest_hash(&mbytes);
        st.last_manifest_key = Some(mkey);
        st.epoch = epoch;
        st.unlisted.clear();
        st.late = false;
        st.late_n = k;
        if !late {
            st.first_unshipped_at = None;
        }
        st.listed_complete = st.complete_seq();
        self.state_file.save(&self.state)?;
        Ok(())
    }

    async fn write_heads(&mut self, now: DateTime<Utc>, successor: Option<String>) -> Result<()> {
        let set = self.state.set.clone().context("no set open")?;
        // a lost state: continue the numbering and the chain of the head states on the target, so
        // replicas do not see a rollback
        if self.state.heads_prev.is_none() {
            let (h, _) = crate::replicate::latest_heads(&*self.store, &set, &self.trusted_heads, now).await?;
            if let Some(h) = h {
                self.state.heads_n = h.body.n;
                self.state.heads_prev = Some(sha256_hex(&h.bytes));
            }
        }
        let n = self.state.heads_n + 1;
        let body = HeadsBody {
            v: 2,
            set,
            successor,
            instance: self.instance.clone(),
            target: self.name.clone(),
            n,
            at: now,
            prev: self.state.heads_prev.clone().unwrap_or_else(|| layout::ZERO.into()),
            key_id: self.signer.key_id.clone(),
            chains: self
                .state
                .chains
                .iter()
                .map(|(name, c)| HeadChain {
                    chain: c.pseudonym.clone(),
                    epoch: c.epoch,
                    last: c.shipped_seq,
                    last_entry: c.shipped_hash.clone(),
                    manifest: c.last_manifest.clone(),
                    complete: c.listed_complete,
                    closed: c.closed,
                    source_seq: self.source_heads.get(name).map_or(c.shipped_seq, |h| h.seq),
                    oldest_incomplete: c.oldest_incomplete(),
                })
                .collect(),
        };
        let bytes = Signed::sign(&self.signer, KIND_HEADS, &body)?;
        self.put(&layout::heads_key(now, n), bytes.clone(), now).await?;
        // the descriptor and the holder files must outlive every record of the set: their
        // retention moves on with the set (renewed when half of it has passed)
        if let Some(lock) = self.policy.retain_until(now) {
            let half = chrono::Duration::days(self.policy.lock.days as i64) / 2;
            if self.state.meta_until.is_none_or(|u| u - now < half) {
                let mut keys = vec![layout::DESCRIPTOR.to_string()];
                keys.extend(self.store.list("holders/", None).await?);
                for k in keys {
                    self.store.extend_retention(&k, lock).await.with_context(|| format!("retention of {k}"))?;
                }
                self.state.meta_until = Some(lock.1);
            }
        }
        self.state.heads_n = n;
        self.state.heads_prev = Some(sha256_hex(&bytes));
        self.state.heads_at = Some(now);
        Ok(())
    }

    /// Acknowledgements the replicas wrote back into this target, checked: signed by a replica
    /// key, naming this replica and this chain, not beyond what this target holds.
    async fn replica_acks(&self) -> Result<Vec<(Replica, Vec<(String, ReplicaAck)>, Vec<String>)>> {
        let mut out = vec![];
        for r in &self.replicas {
            let mut acks = vec![];
            let mut bad = vec![];
            for (chain, st) in &self.state.chains {
                let keys = self.store.list(&layout::ack_prefix(&r.name, &st.pseudonym), None).await?;
                // newest valid acknowledgement
                for k in keys.iter().rev() {
                    let check = async {
                        let bytes = self.store.get(k).await?.context("listed but not found")?;
                        let body = Signed::open(&bytes, KIND_ACK, &self.trusted_acks)?;
                        let a: ReplicaAck = serde_json::from_slice(&body)?;
                        anyhow::ensure!(a.replica == r.name && a.chain == st.pseudonym, "names replica {} and chain {}", a.replica, a.chain);
                        anyhow::ensure!(
                            a.last <= st.shipped_seq && a.complete <= a.last,
                            "acknowledges {} beyond what {} holds ({})",
                            a.last,
                            self.name,
                            st.shipped_seq
                        );
                        Ok::<_, anyhow::Error>(a)
                    };
                    match check.await {
                        Ok(a) => {
                            acks.push((chain.clone(), a));
                            break;
                        }
                        Err(e) => bad.push(format!("acknowledgement {k}: {e:#}")),
                    }
                }
            }
            out.push((r.clone(), acks, bad));
        }
        Ok(out)
    }

    fn lag_alerts(&self, now: DateTime<Utc>, out: &mut Vec<Alert>) {
        // a chain the source holds back (being erased) is not late
        for (chain, st) in self.state.chains.iter().filter(|(c, _)| self.source_heads.contains_key(*c)) {
            if let Some(t) = st.oldest_incomplete()
                && let Some((id, lvl)) = level(age(now, t), &self.alerts)
            {
                out.push(alert(
                    id,
                    lvl,
                    &self.name,
                    Some(chain),
                    now,
                    format!("{chain}: oldest entry not complete on {} is {}s old", self.name, age(now, t).as_secs()),
                ));
            }
        }
    }

    /// Lag of a chain that failed in this round: from the first entry after what the target
    /// holds, read directly (works without keys and without a state).
    async fn lag_of_failed(&self, h: &Head, now: DateTime<Utc>, out: &mut Vec<Alert>) {
        let shipped = self.state.chains.get(&h.chain).map_or(-1, |s| s.shipped_seq);
        if shipped >= h.seq {
            return;
        }
        let t = match self.source.read(&h.chain, shipped, 1).await {
            Ok(es) => es.first().map(|e| e.committed_at),
            Err(_) => None,
        };
        let t = t.or(self.state.chains.get(&h.chain).and_then(|s| s.oldest_incomplete())).unwrap_or(h.committed_at);
        if let Some((id, lvl)) = level(age(now, t), &self.alerts) {
            out.push(alert(
                id,
                lvl,
                &self.name,
                Some(&h.chain),
                now,
                format!("{}: not shipped since {}s", h.chain, age(now, t).as_secs()),
            ));
        }
    }

    /// One pass over all chains.
    pub async fn round(&mut self, now: DateTime<Utc>) -> Result<RoundReport> {
        let mut rep = RoundReport::default();
        let mut alerts: Vec<Alert> = vec![];
        self.check_target(now).await?;
        if self.set_key.is_none() {
            rep.new_set = self.open_set(now).await?;
            if rep.new_set.is_some() {
                rep.bases = self.state.chains.values().filter(|c| c.shipped_seq >= 0).count();
            }
        }
        // entries the kernel discarded (full journal, mode "discard"): this set cannot go on;
        // a new set from a base, once the target takes writes again
        if let Some(why) = self.gap_in_set().await? {
            tracing::warn!(target = %self.name, "{why}: starting a new set");
            let tolerate: BTreeSet<String> = self.gapped.keys().cloned().collect();
            let ids = std::mem::take(&mut self.gap_ids);
            self.gap_note = Some(why.clone());
            match self.new_set_inner(now, false, &tolerate).await {
                Ok(mut r) => {
                    self.gapped.clear();
                    // only a new set that was written settles the gap; a failed one is tried again
                    if r.new_set.is_some() {
                        self.state.gaps_handled.extend(ids);
                        self.state_file.save(&self.state)?;
                    }
                    r.gap = Some(why);
                    return Ok(r);
                }
                Err(e) => {
                    // the other chains go on; the gapped ones up to before the gap
                    self.gap_note = None;
                    let msg = format!("{why}; the new set failed, tried again next round: {e:#}");
                    tracing::error!(target = %self.name, "{msg}");
                    alerts.push(alert("backup.journal_gap", "alarm", &self.name, None, now, msg.clone()));
                    rep.errors.push(msg);
                    rep.gap = Some(why);
                    if self.set_key.is_none() {
                        self.adopt_set().await?;
                    }
                }
            }
        }
        self.config_alerts(now, &mut alerts);
        self.ship_all(now, false, &mut rep, &mut alerts).await?;
        let due = rep.new_set.is_some() || self.state.heads_at.is_none_or(|t| age(now, t) >= self.heads_interval);
        let rep = self.finish_round(now, due, None, rep, alerts).await?;
        self.drop_old_keys()?;
        Ok(rep)
    }

    /// A recorded gap after what the current set holds of a chain.
    /// Also notes every chain with such a gap, so the switch does not ship it into the old set
    /// (it would only find the hole).
    async fn gap_in_set(&mut self) -> Result<Option<String>> {
        self.gapped.clear();
        self.gap_ids.clear();
        if self.set_key.is_none() {
            return Ok(None);
        }
        let mut first = None;
        for g in self.source.gaps().await? {
            if !self.target.takes(&g.chain) {
                continue;
            }
            // beyond what the set holds completely: the kernel discards everything after the
            // smallest complete_seq, so also entries whose contents are still pending
            if let Some(st) = self.state.chains.get(&g.chain)
                && g.to_seq > st.complete_seq()
                && !self.state.gaps_handled.contains(&gap_id(&g))
            {
                // the old set takes what lies before the gap
                let upto = self.gapped.entry(g.chain.clone()).or_insert(g.from_seq - 1);
                *upto = (*upto).min(g.from_seq - 1);
                self.gap_ids.push(gap_id(&g));
                first.get_or_insert_with(|| {
                    format!(
                        "the journal discarded entries {}..={} of {} ({}), the set holds it completely up to {}",
                        g.from_seq,
                        g.to_seq,
                        g.chain,
                        g.at,
                        st.complete_seq()
                    )
                });
            }
        }
        Ok(first)
    }

    /// The current set was made under another switch than the configuration has now.
    fn config_alerts(&self, now: DateTime<Utc>, out: &mut Vec<Alert>) {
        if let Some(k) = &self.set_key
            && k.encrypted != self.target.encrypt
        {
            out.push(alert(
                "backup.set_differs_from_config",
                "warn",
                &self.name,
                None,
                now,
                format!(
                    "set {} of {} is {}, the configuration says encrypt = {}: start a new set to apply it",
                    k.set,
                    self.name,
                    if k.encrypted { "encrypted" } else { "plain" },
                    self.target.encrypt
                ),
            ));
        }
    }

    /// Remove the keys of replaced sets from the instance once the current set has a head state
    /// (idempotent: also after a crash between the switch and the removal).
    fn drop_old_keys(&mut self) -> Result<()> {
        if self.state.heads_n == 0 {
            return Ok(());
        }
        for o in &self.state.old_sets {
            if self.keys.remove(&self.name, &o.set)? {
                tracing::info!(target = %self.name, set = %o.set, "key of the replaced set removed from the instance");
            }
        }
        Ok(())
    }

    /// Object Lock and put-only-new, once per start.
    async fn check_target(&mut self, now: DateTime<Utc>) -> Result<()> {
        if !self.lock_checked {
            if self.policy.lock.require && !self.store.lock_enabled().await? {
                let a = alert(
                    "backup.no_object_lock",
                    "alarm",
                    &self.name,
                    None,
                    now,
                    format!("bucket of target {} has no Object Lock; nothing is written", self.name),
                );
                self.alerter.sync(&mut self.state.alerts, &self.name, vec![a]).await;
                self.state_file.save(&self.state)?;
                bail!("target {} has no Object Lock", self.name);
            }
            // put only new: the store must refuse a second, different object under the same name
            let key = format!("probe/shipper-{}-{}.txt", self.name, now.format("%Y%m%dT%H%M%S%.6fZ"));
            self.root.put(&key, b"i3cm-shipper start probe".to_vec(), self.policy.retain_until(now)).await?;
            if self.root.put(&key, b"i3cm-shipper start probe, overwritten".to_vec(), None).await.is_ok() {
                let a = alert(
                    "backup.no_conditional_put",
                    "alarm",
                    &self.name,
                    None,
                    now,
                    format!("target {} overwrote an object despite If-None-Match; nothing is written", self.name),
                );
                self.alerter.sync(&mut self.state.alerts, &self.name, vec![a]).await;
                self.state_file.save(&self.state)?;
                bail!("target {} does not honour If-None-Match", self.name);
            }
            self.lock_checked = true;
        }
        Ok(())
    }

    /// The key of the set open now.
    pub fn current_set(&self) -> Option<&SetKey> {
        self.set_key.as_ref()
    }

    fn sk(&self) -> Result<&SetKey> {
        self.set_key.as_ref().context("no set open")
    }

    /// Heads of the chains this target takes.
    async fn source_heads(&self) -> Result<Vec<Head>> {
        let mut heads = self.source.heads().await?;
        heads.retain(|h| self.target.takes(&h.chain));
        Ok(heads)
    }

    fn scope(&self, k: &SetKey) -> Scope {
        match self.target.tenant_chain() {
            Some(c) => Scope::Tenant { chain: k.pseudonym(&c) },
            None => Scope::Instance,
        }
    }

    /// Descriptor of a set on this target, verified with the instance's keys.
    pub async fn descriptor(&self, set: &str) -> Result<Option<SetDescriptor>> {
        crate::sets::descriptor(&*self.root, set, &self.trusted_heads).await
    }

    /// Open the set of the state, or the newest set on the target whose key this instance holds
    /// (a lost state), or start the first one. Returns the id of a set it started.
    async fn open_set(&mut self, now: DateTime<Utc>) -> Result<Option<String>> {
        if self.adopt_set().await? {
            return Ok(None);
        }
        Ok(Some(self.start_set(now, None).await?))
    }

    /// Open the set of the state, or find the newest one on the target this instance holds the
    /// key of; false if there is none.
    async fn adopt_set(&mut self) -> Result<bool> {
        if let Some(set) = self.state.set.clone() {
            let k = self.keys.set_key(&self.name, &set)?.with_context(|| {
                format!("the key of set {set} of target {} is not on this instance: take it back with `set-key`, or start a new set", self.name)
            })?;
            self.use_set(k);
            return Ok(true);
        }
        for set in crate::sets::list(&*self.root).await?.into_iter().rev() {
            if let Some(k) = self.keys.set_key(&self.name, &set)?
                && let Some(d) = self.descriptor(&set).await?
                && d.target == self.name
                && d.encrypted == k.encrypted
            {
                tracing::info!(target = %self.name, set, "continuing set found on the target");
                self.state.set = Some(set);
                self.use_set(k);
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn use_set(&mut self, k: SetKey) {
        self.store = Arc::new(Sub::new(self.root.clone(), layout::set_prefix(&k.set)));
        self.set_key = Some(k);
    }

    /// Start the first set of a target: from genesis where the journal still holds every chain
    /// from there (full history), else from a base cut.
    async fn start_set(&mut self, now: DateTime<Utc>, predecessor: Option<String>) -> Result<String> {
        let heads = self.source_heads().await?;
        let chains: Vec<String> = heads.iter().map(|h| h.chain.clone()).collect();
        let mut from_genesis = true;
        for c in &chains {
            if !self.source.read(c, -1, 1).await?.first().is_some_and(starts_whole) {
                from_genesis = false;
            }
        }
        let bases = if from_genesis {
            vec![]
        } else {
            self.source
                .base_cut(&chains)
                .await?
                .context("the journal no longer starts at genesis and the source makes no base: cannot start a set")?
        };
        self.begin_set(now, predecessor, bases).await
    }

    async fn begin_set(&mut self, now: DateTime<Utc>, predecessor: Option<String>, bases: Vec<Base>) -> Result<String> {
        let set = layout::new_set_id(now);
        anyhow::ensure!(self.state.set.as_deref() != Some(set.as_str()), "a set {set} exists already");
        let k = SetKey::generate(&set, self.target.encrypt);
        self.keys.save(&self.name, &k)?;
        let sub: Arc<dyn ObjectStore> = Arc::new(Sub::new(self.root.clone(), layout::set_prefix(&set)));
        let mut holders = vec![];
        if k.encrypted {
            for r in self.target.holder_recipients()? {
                let id = crypto::holder_id(&r);
                let data = k.wrap(&r)?;
                let rc = sub.put(&layout::holder_key(&id), data, self.policy.retain_until(now)).await?;
                self.confirm_on(&*sub, &rc).await?;
                holders.push(HolderRef { id, recipient: r.to_string() });
            }
        }
        let d = SetDescriptor {
            v: 1,
            set: set.clone(),
            instance: self.instance.clone(),
            target: self.name.clone(),
            scope: self.scope(&k),
            encrypted: k.encrypted,
            holders,
            check: if k.encrypted { k.check() } else { String::new() },
            created_at: now,
            predecessor,
        };
        let r = sub.put(layout::DESCRIPTOR, Signed::sign(&self.signer, KIND_SET, &d)?, self.policy.retain_until(now)).await?;
        self.confirm_on(&*sub, &r).await?;
        // from here on the target's state is the new set's
        if let Some(old) = self.state.set.take() {
            self.state.old_sets.push(OldSet {
                set: old,
                replaced_at: now,
                retired: false,
            });
        }
        let old_sets = std::mem::take(&mut self.state.old_sets);
        let gaps_handled = std::mem::take(&mut self.state.gaps_handled);
        self.state = TargetState {
            set: Some(set.clone()),
            old_sets,
            gaps_handled,
            alerts: std::mem::take(&mut self.state.alerts),
            ..Default::default()
        };
        self.reconciled.clear();
        self.use_set(k);
        self.state_file.save(&self.state)?;
        for b in &bases {
            self.write_base(b, now).await.with_context(|| format!("base of {}", b.chain))?;
            self.reconciled.insert(b.chain.clone());
        }
        tracing::info!(target = %self.name, set, bases = bases.len(), "new set");
        Ok(set)
    }

    /// Start a new set.
    ///
    /// 1. Bring the current set up to the source (forced flush), then take the base cut, then bring
    ///    it up to the cut. Unless `force`, every chain of the cut must be in the old set up to its
    ///    base, complete with its contents and not forked; otherwise nothing is switched.
    /// 2. Write the new set (holders, descriptor, bases) and its first head state.
    /// 3. Only then the old set's last head state, naming its successor; the keys of replaced sets
    ///    leave the instance once the new set has a head state. The old set stays on the target
    ///    until it is retired.
    ///
    /// `force` also starts a new set when the old one cannot be continued (its key is lost).
    pub async fn new_set(&mut self, now: DateTime<Utc>, force: bool) -> Result<RoundReport> {
        self.new_set_inner(now, force, &BTreeSet::new()).await
    }

    /// `tolerate`: chains whose lag in the old set is expected (a recorded gap); any other
    /// chain that is incomplete or forked still stops the switch.
    async fn new_set_inner(&mut self, now: DateTime<Utc>, force: bool, tolerate: &BTreeSet<String>) -> Result<RoundReport> {
        let mut rep = RoundReport::default();
        let mut alerts = vec![];
        self.check_target(now).await?;
        if self.set_key.is_none() {
            match self.adopt_set().await {
                Ok(_) => {}
                Err(e) if force => tracing::warn!(target = %self.name, "the current set cannot be continued, starting a new one: {e:#}"),
                Err(e) => return Err(e.context("the current set cannot be continued; `new-set --force` starts a new one without bringing it up to the cut")),
            }
        }
        let old = self.state.set.clone();
        let old_open = self.set_key.is_some();
        if old_open {
            self.ship_all(now, true, &mut rep, &mut alerts).await?;
        }
        let heads = self.source_heads().await?;
        let chains: Vec<String> = heads.iter().map(|h| h.chain.clone()).collect();
        let bases = self.source.base_cut(&chains).await?.context("the source makes no base cut; a new set needs one")?;
        if old_open {
            // what came between the first pass and the cut; only this pass decides
            rep.errors.clear();
            self.ship_all(now, true, &mut rep, &mut alerts).await?;
            let mut problems = rep.errors.clone();
            for b in bases.iter().filter(|b| !tolerate.contains(&b.chain)) {
                match self.state.chains.get(&b.chain) {
                    Some(_) if self.forked.contains(&b.chain) => problems.push(format!("{} is forked", b.chain)),
                    Some(st) if st.shipped_seq < b.seq => problems.push(format!("{} is at {} in the old set, the cut at {}", b.chain, st.shipped_seq, b.seq)),
                    // after a gap, contents still waiting (a window) do not hold up the switch
                    Some(st) if st.complete_seq() < st.shipped_seq && tolerate.is_empty() => {
                        problems.push(format!("{}: contents after {} not yet in the old set", b.chain, st.complete_seq()))
                    }
                    Some(_) => {}
                    None => problems.push(format!("{} is not in the old set", b.chain)),
                }
            }
            if !problems.is_empty() && !force {
                self.state_file.save(&self.state)?;
                bail!("the old set is not complete up to the cut, nothing switched: {}", problems.join("; "));
            }
            rep.errors.clear();
        }
        let old_ctx = (self.state.clone(), self.store.clone(), self.set_key.clone());
        let made = self.begin_set(now, old.clone(), bases).await?;
        // gapped chains are skipped only in the old set
        self.gapped.clear();
        rep.new_set = Some(made.clone());
        rep.bases = self.state.chains.len();
        // chains that came after the cut
        self.ship_all(now, false, &mut rep, &mut alerts).await?;
        let mut rep = self.finish_round(now, true, None, rep, alerts).await?;
        if rep.heads && old_open {
            // the old set's last head state names its successor (the new set's descriptor names
            // its predecessor as well, so a crash here loses nothing)
            let new_state = std::mem::replace(&mut self.state, old_ctx.0);
            let new_store = std::mem::replace(&mut self.store, old_ctx.1);
            let new_key = std::mem::replace(&mut self.set_key, old_ctx.2);
            let r = self.write_heads(now, Some(made.clone())).await;
            self.state = new_state;
            self.store = new_store;
            self.set_key = new_key;
            if let Err(e) = r {
                rep.errors.push(format!("last head state of the old set: {e:#}"));
            }
        }
        self.drop_old_keys()?;
        self.state_file.save(&self.state)?;
        Ok(rep)
    }

    /// Wrap the current set's data key for another holder (a file of its own each time).
    pub async fn add_holder(&mut self, recipient: &crypto::Recipient, now: DateTime<Utc>) -> Result<String> {
        if self.set_key.is_none() {
            self.open_set(now).await?;
        }
        let k = self.sk()?.clone();
        anyhow::ensure!(k.encrypted, "set {} is plain: it has no holders", k.set);
        let id = crypto::holder_id(recipient);
        let r = self.store.put(&layout::holder_key(&id), k.wrap(recipient)?, self.policy.retain_until(now)).await?;
        self.confirm(&r).await?;
        Ok(id)
    }

    async fn ship_all(&mut self, now: DateTime<Utc>, force: bool, rep: &mut RoundReport, alerts: &mut Vec<Alert>) -> Result<()> {
        let heads = self.source_heads().await?;
        self.source_heads = heads.iter().map(|h| (h.chain.clone(), h.clone())).collect();
        self.forked.clear();
        for h in &heads {
            // a gapped chain only up to before its gap (into the old set)
            let h = match self.gapped.get(&h.chain) {
                Some(&upto) => {
                    if self.state.chains.get(&h.chain).is_some_and(|st| st.shipped_seq >= upto) {
                        continue;
                    }
                    &Head {
                        seq: upto.min(h.seq),
                        closed: false,
                        ..h.clone()
                    }
                }
                None => h,
            };
            if let Err(e) = self.ship_chain(h, now, force, rep).await {
                // the next round looks at the target again before it writes
                self.reconciled.remove(&h.chain);
                // a hole the kernel recorded as a gap since this round began is no fork: the next
                // round starts a new set for it
                if matches!(e, ChainError::Fork(_)) {
                    let st_complete = self.state.chains.get(&h.chain).map_or(-1, |s| s.complete_seq());
                    if self.source.gaps().await?.iter().any(|g| g.chain == h.chain && g.to_seq > st_complete) {
                        tracing::warn!(target = %self.name, chain = %h.chain, "gap in the journal: a new set follows in the next round");
                        continue;
                    }
                }
                let (id, lvl, msg) = match e {
                    ChainError::Fork(m) => {
                        self.forked.insert(h.chain.clone());
                        ("backup.fork", "alarm", m)
                    }
                    ChainError::Other(e) => ("backup.ship_error", "warn", format!("{e:#}")),
                };
                tracing::error!(target = %self.name, chain = %h.chain, "{msg}");
                alerts.push(alert(id, lvl, &self.name, Some(&h.chain), now, msg.clone()));
                rep.errors.push(msg);
                self.lag_of_failed(h, now, alerts).await;
            }
        }
        Ok(())
    }

    async fn finish_round(&mut self, now: DateTime<Utc>, due: bool, successor: Option<String>, mut rep: RoundReport, mut alerts: Vec<Alert>) -> Result<RoundReport> {
        let forked = self.forked.clone();
        if let Some(m) = self.gap_note.take() {
            alerts.push(alert("backup.journal_gap", "warn", &self.name, None, now, format!("{m}; a new set was started")));
        }
        if due {
            match self.write_heads(now, successor).await {
                Ok(()) => rep.heads = true,
                Err(e) => {
                    alerts.push(alert("backup.heads_error", "warn", &self.name, None, now, format!("{e:#}")));
                    rep.errors.push(format!("{e:#}"));
                }
            }
        }
        // watermarks back to the instance; none for a forked chain
        let report = TargetReport {
            name: self.name.clone(),
            mandatory: self.mandatory,
            kind: match self.target.tenant_chain() {
                Some(_) => "s3 tenant".into(),
                None => "s3".into(),
            },
            location: self.location.clone(),
            avv: self.avv.clone(),
            heartbeat_at: now,
            config_hash: self.config_hash.clone(),
        };
        let acks: Vec<Ack> = self
            .state
            .chains
            .iter()
            .filter(|(c, _)| self.source_heads.contains_key(*c))
            .map(|(c, st)| {
                // a forked chain is acknowledged as holding nothing: the instance must not clean up
                // what the target does not hold, also not from an acknowledgement before the fork
                let fork = forked.contains(c);
                Ack {
                    target: self.name.clone(),
                    chain: c.clone(),
                    shipped_seq: if fork { -1 } else { st.shipped_seq },
                    complete_seq: if fork { -1 } else { st.complete_seq() },
                    acked_at: now,
                    receipt: if fork {
                        "fork".into()
                    } else {
                        format!("{}{}", layout::set_prefix(self.state.set.as_deref().unwrap_or_default()), st.last_manifest_key.clone().unwrap_or_default())
                    },
                }
            })
            .collect();
        self.source.report(&report, &acks).await?;
        let mut replica_alerts: BTreeMap<String, Vec<Alert>> = BTreeMap::new();
        // segment times only as far back as the slowest replica still needs them
        let mut min_complete: BTreeMap<String, i64> = BTreeMap::new();
        if rep.heads && !self.replicas.is_empty() {
            match self.replica_acks().await {
                Ok(list) => {
                    for (r, racks, bad) in list {
                        let ra_alerts = replica_alerts.entry(r.name.clone()).or_default();
                        for b in bad {
                            ra_alerts.push(alert("backup.replica_ack_invalid", "alarm", &r.name, None, now, b));
                        }
                        let by_chain: BTreeMap<&String, &ReplicaAck> = racks.iter().map(|(c, a)| (c, a)).collect();
                        let newest = racks.iter().map(|(_, a)| a.at).max();
                        let mut ra = vec![];
                        for (chain, st) in &self.state.chains {
                            let complete = by_chain.get(chain).map_or(-1, |a| a.complete);
                            if let Some(a) = by_chain.get(chain) {
                                ra.push(Ack {
                                    target: r.name.clone(),
                                    chain: chain.clone(),
                                    shipped_seq: a.last,
                                    complete_seq: a.complete,
                                    acked_at: a.at,
                                    receipt: a.manifest.clone(),
                                });
                            }
                            // lag of the replica: from the oldest entry this target holds and the replica not
                            let t = if complete < st.complete_seq() {
                                match st.time_after(complete) {
                                    Some(t) => Some(t),
                                    // not remembered (adopted manifests, lost state): ask the source
                                    None => self.source.read(chain, complete, 1).await.ok().and_then(|es| es.first().map(|e| e.committed_at)).or(st
                                        .seg_times
                                        .values()
                                        .next()
                                        .copied()),
                                }
                            } else {
                                None
                            };
                            if let Some(t) = t
                                && let Some((id, lvl)) = level(age(now, t), &self.alerts)
                            {
                                ra_alerts.push(alert(
                                    id,
                                    lvl,
                                    &r.name,
                                    Some(chain),
                                    now,
                                    format!("replica {} lacks entries of {chain} since {}s", r.name, age(now, t).as_secs()),
                                ));
                            }
                        }
                        let rr = TargetReport {
                            name: r.name.clone(),
                            mandatory: r.mandatory,
                            kind: format!("replica via {}", self.name),
                            location: r.location.clone(),
                            avv: r.avv.clone(),
                            // a replica that never acknowledged has no heartbeat
                            heartbeat_at: newest.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
                            config_hash: self.config_hash.clone(),
                        };
                        self.source.report(&rr, &ra).await?;
                        for chain in self.state.chains.keys() {
                            let c = by_chain.get(chain).map_or(-1, |a| a.complete);
                            let m = min_complete.entry(chain.clone()).or_insert(c);
                            *m = (*m).min(c);
                        }
                    }
                }
                Err(e) => alerts.push(alert("backup.replica_ack_error", "warn", &self.name, None, now, format!("{e:#}"))),
            }
            for (chain, st) in self.state.chains.iter_mut() {
                if let Some(c) = min_complete.get(chain) {
                    st.seg_times.retain(|last, _| *last > *c);
                }
            }
        } else if self.replicas.is_empty() {
            for st in self.state.chains.values_mut() {
                let c = st.complete_seq();
                st.seg_times.retain(|last, _| *last > c);
            }
        }
        self.lag_alerts(now, &mut alerts);
        // a failed chain may also carry a lag alert from its state: keep one per id and chain
        let mut seen = BTreeSet::new();
        alerts.retain(|a| seen.insert(crate::alerts::key(a)));
        self.alerter.sync(&mut self.state.alerts, &self.name, alerts).await;
        if rep.heads {
            for r in self.replicas.clone() {
                let ra = replica_alerts.remove(&r.name).unwrap_or_default();
                self.alerter.sync(&mut self.state.alerts, &r.name, ra).await;
            }
        }
        self.state_file.save(&self.state)?;
        Ok(rep)
    }
}
