//! The drone: one round reads the tenant list once, then for every target and tenant the
//! transactions after the target's own position, forms entries, collects them in memory and
//! writes them, sealed with the data key of the target's set, as segments with manifests; then
//! the tenant list of the set and a signed head state. Every target has its own position per
//! tenant; one that fails does not hold up the others.

use crate::alerts::{Alerter, alert};
use crate::config::{Alerts, Config, Policy, Replica, Target};
use crate::crypto::{self, SetKey, SigningKey};
use crate::journal::{Anchor, Entry, sha256_hex};
use crate::keys::{Keys, chain_of};
use crate::layout::{self, BlobRef, HeadChain, HeadsBody, HolderRef, KIND_HEADS, KIND_SET, Manifest, ObjRef, PartRef, Scope, SetDescriptor, Signed, TenantList};
use crate::source::{Line, Source, SourceError, Tenant, parse_line};
use crate::state::{Alert, ChainState, OldSet, PendingContent, SetState, StateFile, TargetState};
use crate::store::{Lock, ObjectStore, Receipt, Sub};
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

/// At most this many segment times are kept per chain (replica lag).
const SEG_TIMES_MAX: usize = 20_000;

fn age(now: DateTime<Utc>, t: DateTime<Utc>) -> Duration {
    (now - t).to_std().unwrap_or_default()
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

/// What does not change while a target is written: its configuration and the drone's.
pub struct Env {
    pub name: String,
    pub target: Target,
    pub policy: Policy,
    pub signer: Arc<SigningKey>,
    pub instance: String,
    pub drone: String,
    pub heads_interval: Duration,
    pub alerts: Alerts,
    pub replicas: Vec<Replica>,
    pub trusted_acks: Vec<String>,
    pub max_rows: i64,
    /// An answer of `changes` stops at the next transaction once it holds this many bytes
    /// (half the buffer budget): `max_rows` counts rows, not bytes.
    pub answer_max: u64,
    pub inline_max: u64,
    pub part_size: u64,
    pub snapshot: bool,
    /// What the target reads is left here for discovery of tenant targets.
    pub tap: crate::tenant_targets::Tap,
}

impl Env {
    pub fn lock(&self, now: DateTime<Utc>) -> Lock {
        self.policy.retain_until(now)
    }

    /// Confirm a write: the object is there with the expected checksum and, where the target
    /// requires it, under retention. This is the target's acknowledgement.
    pub async fn confirm(&self, store: &dyn ObjectStore, r: &Receipt) -> Result<()> {
        let m = store.head_full(&r.key).await?.with_context(|| format!("{} not found right after writing", r.key))?;
        match m.checksum() {
            None => bail!(
                "{}: the target names no checksum for it: no sha256 mark, and it is not recognised as a record in parts (ETag without -<n>, no composite checksum)",
                r.key
            ),
            Some(c) if c != r.sha256 || m.size != r.size => bail!("{}: target holds other content than written", r.key),
            Some(_) => {}
        }
        if self.policy.lock.require && self.policy.lock.days > 0 && m.retain_until.is_none() {
            bail!("{}: target did not confirm the retention (Object Lock)", r.key);
        }
        Ok(())
    }

    pub async fn put(&self, store: &dyn ObjectStore, key: &str, data: Vec<u8>, now: DateTime<Utc>) -> Result<Receipt> {
        let r = store.put(key, data, self.lock(now)).await?;
        self.confirm(store, &r).await?;
        Ok(r)
    }

    /// Write sealed parts as one record in parts; the record is only completed when `check`
    /// passes, else the upload is aborted and nothing is visible.
    pub async fn put_parts(&self, store: &dyn ObjectStore, key: &str, parts: Vec<Vec<u8>>, now: DateTime<Utc>) -> Result<Receipt> {
        let upload = store.multipart_start(key, self.lock(now)).await?;
        let mut done = vec![];
        for (i, p) in parts.into_iter().enumerate() {
            match store.multipart_part(key, &upload, i as u32 + 1, p).await {
                Ok(u) => done.push(u),
                Err(e) => {
                    let _ = store.multipart_abort(key, &upload).await;
                    return Err(e);
                }
            }
        }
        let r = match store.multipart_complete(key, &upload, &done).await {
            Ok(r) => r,
            Err(e) => {
                let _ = store.multipart_abort(key, &upload).await;
                return Err(e);
            }
        };
        self.confirm(store, &r).await?;
        Ok(r)
    }

    fn time(&self, t: DateTime<Utc>) -> DateTime<Utc> {
        if self.policy.round_times { layout::round_minute(t) } else { t }
    }
}

/// Why a chain did not move on in this round.
#[derive(Debug)]
pub enum ChainError {
    /// The answer left out a seq (`backup.source_gap`); nothing of it was written.
    Gap(String),
    /// The source was rolled back or numbered anew (`backup.source_rewound`).
    Rewound(String),
    /// The answer ended without its end line; asked again next round.
    Incomplete,
    /// `backup.tenant_unknown`: purged or out of the scope; the tenant list decides.
    Unknown,
    Source(SourceError),
    /// The target holds what does not follow the known state.
    Fork(String),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for ChainError {
    fn from(e: anyhow::Error) -> Self {
        ChainError::Other(e)
    }
}

impl From<SourceError> for ChainError {
    fn from(e: SourceError) -> Self {
        match e {
            SourceError::TenantUnknown => ChainError::Unknown,
            SourceError::AfterInvalid => ChainError::Rewound("the position lies beyond the tenant's highest seq (backup.after_invalid)".into()),
            e => ChainError::Source(e),
        }
    }
}

/// Contents fetched in this round, by SHA-256, so a second target does not fetch them again
/// (records up to `inline_max`; at most `cap` bytes).
#[derive(Default)]
pub struct ContentCache {
    data: BTreeMap<String, Arc<Vec<u8>>>,
    bytes: u64,
    cap: u64,
}

impl ContentCache {
    pub fn new(cap: u64) -> ContentCache {
        ContentCache { cap, ..Default::default() }
    }
    fn get(&self, sha: &str) -> Option<Arc<Vec<u8>>> {
        self.data.get(sha).cloned()
    }
    fn put(&mut self, sha: &str, d: &Arc<Vec<u8>>) {
        if self.bytes + d.len() as u64 <= self.cap && !self.data.contains_key(sha) {
            self.bytes += d.len() as u64;
            self.data.insert(sha.into(), d.clone());
        }
    }
}

/// Fetch a content (or a range of it); `backup.too_many` waits as told and asks again.
async fn fetch_content(source: &dyn Source, link: &str, range: Option<(u64, u64)>, max: u64) -> Result<Vec<u8>, SourceError> {
    let mut tries = 0;
    loop {
        match source.content(link, range, max).await {
            Err(SourceError::TooMany(d)) if tries < 30 => {
                tries += 1;
                tokio::time::sleep(d.min(Duration::from_secs(60)).max(Duration::from_millis(50))).await;
            }
            x => return x,
        }
    }
}

/// Ask for an answer of `changes`; `backup.too_many` waits as told and asks again (no alert).
async fn changes_waiting(source: &dyn Source, tenant: &str, after: i64, max_rows: i64) -> Result<Box<dyn crate::source::Lines>, SourceError> {
    let mut tries = 0;
    loop {
        match source.changes(tenant, after, max_rows).await {
            Err(SourceError::TooMany(d)) if tries < 30 => {
                tries += 1;
                tokio::time::sleep(d.min(Duration::from_secs(60)).max(Duration::from_millis(50))).await;
            }
            x => return x,
        }
    }
}

/// What a row means for the contents of a chain.
#[derive(Debug, Clone, PartialEq)]
pub enum Effect {
    /// A content row that opens: its bytes are to be fetched.
    Content { object: String, sha256: String, size: u64, link: String },
    /// An object was redacted. With a replacement content the earlier ones are gone (waived) and
    /// the replacement is to be fetched; without one the kernel keeps the content as it is.
    Redacted {
        object: String,
        replacement: Option<(String, u64, Option<String>)>,
    },
    /// Objects were removed for good (the target and every id the purge took with it): their
    /// earlier contents are waived.
    Purged { objects: Vec<String> },
    /// A content row or purge log row that cannot be read: `complete` stops before it.
    Unreadable(String),
}

/// The effect of one line of `changes`, if it has one (only content rows and the purge log).
/// A row of these tables that cannot be read is [`Effect::Unreadable`], never passed over.
pub fn effect_of(line: &str) -> Option<Effect> {
    // a cheap test first that does not depend on how the line is written
    if !line.contains("content") && !line.contains("purge_log") {
        return None;
    }
    let v: Value = serde_json::from_str(line).ok()?;
    let row = &v["row"];
    let (table, op) = (v["table"].as_str()?, v["op"].as_str().unwrap_or_default());
    let bad = |what: &str| Some(Effect::Unreadable(format!("a {table} row ({op}) without {what}")));
    match (table, op) {
        ("content", "opened") => {
            let (Some(object), Some(sha256)) = (row["objectId"].as_str(), row["sha256"].as_str()) else {
                return bad("objectId or sha256");
            };
            let Some(size) = row["size"].as_u64() else { return bad("a size") };
            Some(Effect::Content {
                object: object.into(),
                sha256: sha256.into(),
                size,
                link: v["download"].as_str().unwrap_or_default().into(),
            })
        }
        ("purge_log", "redacted") => {
            let Some(target) = row["target"].as_str() else { return bad("a target") };
            let c = &row["summary"]["values"]["content"];
            let replacement = match (c["sha256"].as_str(), c["size"].as_u64()) {
                (Some(s), Some(n)) => Some((s.to_string(), n, v["download"].as_str().map(String::from))),
                (None, None) => None,
                _ => return bad("a whole replacement content"),
            };
            Some(Effect::Redacted {
                object: target.into(),
                replacement,
            })
        }
        ("purge_log", "purged") => {
            let mut objects: Vec<String> = row["summary"]["ids"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
            if let Some(t) = row["target"].as_str()
                && !objects.iter().any(|o| o == t)
            {
                objects.push(t.into());
            }
            if objects.is_empty() {
                return bad("a target");
            }
            Some(Effect::Purged { objects })
        }
        ("content", _) | ("purge_log", _) => None,
        _ => None,
    }
}

/// Register the effects of entries that are now on the target: contents to fetch, waivers,
/// replacements.
fn apply_effects(ch: &mut ChainState, key: &SetKey, tenant: &str, effects: Vec<(i64, DateTime<Utc>, Effect)>) {
    let chain = chain_of(tenant);
    let waive = |ch: &mut ChainState, object: &str, before: i64| {
        let (gone, keep): (Vec<PendingContent>, Vec<PendingContent>) = std::mem::take(&mut ch.contents).into_iter().partition(|c| c.object == object && c.seq < before);
        ch.contents = keep;
        for c in gone {
            let name = key.blob_name(&chain, &c.sha256);
            // a waiver names bytes: not while another object waits for the same ones
            if !ch.unlisted.contains_key(&name) && !ch.contents.iter().any(|o| o.sha256 == c.sha256) {
                ch.waived.insert(name);
            }
        }
    };
    for (seq, at, e) in effects {
        match e {
            Effect::Content { object, sha256, size, link } => {
                if ch.unlisted.contains_key(&key.blob_name(&chain, &sha256)) || ch.contents.iter().any(|c| c.object == object && c.sha256 == sha256) {
                    continue;
                }
                ch.waived.remove(&key.blob_name(&chain, &sha256));
                ch.contents.push(PendingContent {
                    object,
                    sha256,
                    size,
                    link,
                    seq,
                    at,
                    missing_since: None,
                    lost: false,
                    retry_at: None,
                });
            }
            Effect::Redacted { object, replacement } => {
                ch.redacted += 1;
                // a redaction of attributes or texts leaves the content as it was
                if let Some((sha256, size, link)) = replacement {
                    waive(ch, &object, seq);
                    // read from the beginning, the row of the content names the replacement already
                    ch.waived.remove(&key.blob_name(&chain, &sha256));
                    let link = link.unwrap_or_default();
                    ch.contents.push(PendingContent {
                        object,
                        sha256,
                        size,
                        link,
                        seq,
                        at,
                        missing_since: None,
                        lost: false,
                        retry_at: None,
                    });
                }
            }
            Effect::Purged { objects } => {
                ch.purged += 1;
                for object in objects {
                    waive(ch, &object, seq);
                }
            }
            Effect::Unreadable(detail) => {
                ch.unreadable.insert(seq, detail);
            }
        }
    }
}

fn effects_of(entries: &[Entry], now: DateTime<Utc>) -> Vec<(i64, DateTime<Utc>, Effect)> {
    let mut out = vec![];
    for e in entries {
        let at = e.time().unwrap_or(now);
        for l in &e.lines {
            if let Some(x) = effect_of(l) {
                out.push((e.seq, at, x));
            }
        }
    }
    out
}

/// A transaction above `policy.flush.max_bytes`, written while it is read: one entry in a
/// segment of its own, a record in parts. The plaintext is compressed as it comes, each part is
/// sealed alone (its context names the part and whether it is the last) and uploaded; one part
/// is held back until it is known whether another follows. The upload is completed only when the
/// answer is complete; otherwise it is aborted and nothing is visible on the target.
struct Streaming {
    seq: i64,
    txn: Value,
    at: String,
    store: Arc<dyn ObjectStore>,
    key: SetKey,
    seg: String,
    part_size: usize,
    lock: Lock,
    upload: Option<String>,
    enc: Option<zstd::stream::write::Encoder<'static, Vec<u8>>>,
    held: Option<Vec<u8>>,
    done: Vec<crate::store::Uploaded>,
    hasher: Option<crate::journal::EntryHasher>,
    hash: String,
    effects: Vec<Effect>,
    /// Lines that may matter for discovery of tenant targets (bounded).
    found: crate::tenant_targets::Keep,
}

impl Streaming {
    #[allow(clippy::too_many_arguments)]
    fn new(live: &Live, env: &Env, tenant: &str, seq: i64, txn: Value, at: String, prev: &str, now: DateTime<Utc>) -> Result<Streaming> {
        use std::io::Write;
        let header = crate::journal::entry_header(seq, &txn, &at, prev);
        let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
        enc.write_all(crate::journal::segment_header(&chain_of(tenant), seq, seq).as_bytes())?;
        enc.write_all(b"\n")?;
        enc.write_all(header.as_bytes())?;
        enc.write_all(b"\n")?;
        Ok(Streaming {
            seq,
            txn,
            at,
            store: live.store.clone(),
            key: live.key.clone(),
            seg: layout::seg_key(&live.key.pseudonym(&chain_of(tenant)), seq, seq, &crypto::random_key_hex()[..8]),
            part_size: env.part_size.max(1) as usize,
            lock: env.lock(now),
            upload: None,
            enc: Some(enc),
            held: None,
            done: vec![],
            hasher: Some(crate::journal::EntryHasher::new(&header)),
            hash: String::new(),
            effects: vec![],
            found: crate::tenant_targets::Keep::new(None),
        })
    }

    async fn line(&mut self, l: &str) -> Result<()> {
        use std::io::Write;
        if let Some(h) = self.hasher.as_mut() {
            h.line(l);
        }
        if let Some(e) = effect_of(l) {
            self.effects.push(e);
        }
        self.found.line(self.seq, l);
        let enc = self.enc.as_mut().context("segment already finished")?;
        enc.write_all(l.as_bytes())?;
        enc.write_all(b"\n")?;
        let mut full = vec![];
        while enc.get_ref().len() >= self.part_size {
            let rest = enc.get_mut().split_off(self.part_size);
            full.push(std::mem::replace(enc.get_mut(), rest));
        }
        for chunk in full {
            self.push(chunk).await?;
        }
        Ok(())
    }

    /// Hold `chunk`; the one held before goes as a part that is not the last.
    async fn push(&mut self, chunk: Vec<u8>) -> Result<()> {
        if let Some(prev) = self.held.replace(chunk) {
            self.upload_part(prev, false).await?;
        }
        Ok(())
    }

    async fn upload_part(&mut self, plain: Vec<u8>, last: bool) -> Result<()> {
        if self.upload.is_none() {
            self.upload = Some(self.store.multipart_start(&self.seg, self.lock).await?);
        }
        let n = self.done.len() as u32 + 1;
        let sealed = self.key.seal(&layout::part_context(&self.seg, n, last), &plain)?;
        drop(plain);
        let up = self.upload.clone().expect("started");
        let u = self.store.multipart_part(&self.seg, &up, n, sealed).await?;
        self.done.push(u);
        Ok(())
    }

    /// The transaction is complete: the last parts go; the upload stays open until `commit`.
    async fn finish(&mut self) -> Result<()> {
        let enc = self.enc.take().context("segment already finished")?;
        let mut rest = enc.finish()?;
        while rest.len() > self.part_size {
            let tail = rest.split_off(self.part_size);
            self.push(std::mem::replace(&mut rest, tail)).await?;
        }
        self.push(rest).await?;
        if let Some(last) = self.held.take() {
            self.upload_part(last, true).await?;
        }
        self.hash = self.hasher.take().context("segment already finished")?.finish();
        Ok(())
    }

    /// Complete the record (put only new) and confirm it.
    async fn commit(&mut self, env: &Env) -> Result<ObjRef> {
        let up = self.upload.take().context("no upload")?;
        let r = match self.store.multipart_complete(&self.seg, &up, &self.done).await {
            Ok(r) => r,
            Err(e) => {
                let _ = self.store.multipart_abort(&self.seg, &up).await;
                return Err(e);
            }
        };
        env.confirm(&*self.store, &r).await?;
        Ok(ObjRef {
            key: self.seg.clone(),
            size: r.size,
            sha256: None,
            parts: self.done.iter().map(|u| u.part.clone()).collect(),
        })
    }

    async fn abort(&mut self) {
        if let Some(up) = self.upload.take() {
            let _ = self.store.multipart_abort(&self.seg, &up).await;
        }
    }

    fn anchor(&self) -> Anchor {
        Anchor {
            txn: self.txn.clone(),
            at: self.at.clone(),
        }
    }
}

/// What one answer of `changes` gave, in order: entries to collect, and transactions already
/// written in parts that wait for their manifest.
enum Item {
    Small(Entry, u64),
    Big(Box<Streaming>),
}

/// Entries read but not yet written, of one chain.
#[derive(Debug, Default)]
struct Collected {
    entries: Vec<Entry>,
    /// Bytes of each entry, and in all.
    sizes: Vec<u64>,
    bytes: u64,
    /// Last seq read, its head and its entry's hash.
    read_to: i64,
    anchor: Option<Anchor>,
    hash: String,
}

impl Collected {
    fn first_at(&self) -> Option<DateTime<Utc>> {
        self.entries.first().and_then(|e| e.time())
    }
}

/// A set being written: its state, key and store, and what is collected for it.
pub struct Live {
    pub st: SetState,
    pub key: SetKey,
    pub store: Arc<dyn ObjectStore>,
    collected: BTreeMap<String, Collected>,
    /// Chains whose manifests were checked against the target since start.
    reconciled: BTreeSet<String>,
    /// A head state is due in this round (a chain closed, the tenant list changed, the set began).
    heads_due: bool,
    /// Alerts of this round, by chain.
    events: Vec<(String, &'static str, &'static str, String)>,
    /// What this round did.
    pub segments: usize,
    pub contents: usize,
    /// A chain has more to read than this round's answer held.
    behind: bool,
    /// Something was read in this round.
    read_any: bool,
    /// The newest head state on the target was looked at since start.
    heads_checked: bool,
    /// The kernel refused the token (also after reading the file again): the drone ends.
    unauthorized: Option<String>,
    /// Where reads are left for discovery of tenant targets.
    tap: crate::tenant_targets::Tap,
}

impl Live {
    fn new(st: SetState, key: SetKey, root: &Arc<dyn ObjectStore>, tap: &crate::tenant_targets::Tap) -> Live {
        Live {
            store: Arc::new(Sub::new(root.clone(), layout::set_prefix(&st.set))),
            st,
            key,
            collected: BTreeMap::new(),
            reconciled: BTreeSet::new(),
            heads_due: false,
            events: vec![],
            segments: 0,
            contents: 0,
            behind: false,
            read_any: false,
            heads_checked: false,
            unauthorized: None,
            tap: tap.clone(),
        }
    }

    pub fn collected_bytes(&self) -> u64 {
        self.collected.values().map(|c| c.bytes).sum()
    }

    fn chain(&mut self, tenant: &str) -> &mut ChainState {
        let p = self.key.pseudonym(&chain_of(tenant));
        self.st.chains.entry(tenant.into()).or_insert_with(|| ChainState::new(p))
    }

    fn event(&mut self, tenant: &str, id: &'static str, lvl: &'static str, detail: String) {
        self.events.push((tenant.into(), id, lvl, detail));
    }

    /// Adopt manifests on the target the state does not know yet (a crash after writing, a lost
    /// state), so the shipper never writes a second manifest for the same position; and take the
    /// anchor from the last entry of the last segment.
    async fn reconcile(&mut self, tenant: &str) -> Result<(), ChainError> {
        let mut st = self.chain(tenant).clone();
        let p = st.pseudonym.clone();
        let keys = self.store.list(&layout::manifest_prefix(&p), st.last_manifest_key.as_deref()).await?;
        // segments with the hash of the entry before each
        let mut segs: Vec<(i64, i64, ObjRef, String)> = vec![];
        let mut listed: BTreeSet<String> = BTreeSet::new();
        let mut waived: BTreeSet<String> = BTreeSet::new();
        let mut adopted = 0;
        for k in keys {
            let bytes = self.store.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
            let m = Manifest::parse(&bytes).with_context(|| k.clone())?;
            m.follows(&st.last_manifest, st.shipped_seq, &st.shipped_hash)
                .map_err(|e| ChainError::Fork(format!("the target holds {k}, which does not follow the known state: {e:#}")))?;
            for b in &m.blobs {
                st.unlisted.remove(&b.name);
                listed.insert(b.name.clone());
            }
            // only the waiver is listed: another object may still wait for the same bytes
            for w in &m.waived {
                st.waived.remove(w);
                waived.insert(w.clone());
            }
            if m.count > 0 {
                st.late_n = 0;
                if let Some(o) = m.segment.clone() {
                    segs.push((m.first, m.last, o, st.shipped_hash.clone()));
                }
            } else {
                st.late_n = layout::manifest_k(&k);
            }
            st.shipped_seq = m.last;
            st.shipped_hash = m.last_entry.clone();
            st.last_manifest = layout::manifest_hash(&bytes);
            st.last_manifest_key = Some(k.clone());
            adopted += 1;
        }
        // what the adopted segments mean for contents (the state that knew it was lost), read
        // line by line; the last one gives the anchor
        let chain = chain_of(tenant);
        let now = Utc::now();
        let n = segs.len();
        let tap_from = segs.first().map(|s| s.0 - 1);
        let mut found = crate::tenant_targets::tap_keep(&self.tap, tenant);
        for (i, (first, last, seg, prev)) in segs.iter().enumerate() {
            let mut effects: Vec<(i64, DateTime<Utc>, Effect)> = vec![];
            let mut cur_at = now;
            let mut anchor: Option<Anchor> = None;
            let hash = scan_segment(&*self.store, &self.key, &p, *first, *last, seg, prev, &mut |it| {
                match it {
                    crate::journal::SegItem::Begin { txn, at, .. } => {
                        cur_at = crate::journal::parse_time(at).unwrap_or(now);
                        anchor = Some(Anchor {
                            txn: txn.clone(),
                            at: at.to_string(),
                        });
                    }
                    crate::journal::SegItem::Line { seq, line } => {
                        if let Some(e) = effect_of(line) {
                            effects.push((seq, cur_at, e));
                        }
                        found.line(seq, line);
                    }
                    crate::journal::SegItem::End { .. } => {}
                }
                Ok(())
            })
            .await?;
            apply_effects(&mut st, &self.key, tenant, effects);
            if i + 1 == n {
                if *last != st.shipped_seq || hash != st.shipped_hash {
                    return Err(ChainError::Fork("the last segment does not end at its manifest".into()));
                }
                st.anchor = anchor;
                tracing::info!(set = %self.st.set, tenant, "adopted {adopted} manifests from the target");
            }
        }
        // the segments read back hold the tenant's stream: discovery evaluates them too
        if let Some(from) = tap_from {
            crate::tenant_targets::tap_push(&self.tap, tenant, from, st.shipped_seq, found);
        }
        if !listed.is_empty() {
            let key = self.key.clone();
            st.contents.retain(|c| !listed.contains(&key.blob_name(&chain, &c.sha256)));
        }
        st.waived.retain(|w| !listed.contains(w) && !waived.contains(w));
        st.listed_complete = st.listed_complete.max(if st.unlisted.is_empty() { st.complete_seq() } else { 0 });
        self.st.chains.insert(tenant.into(), st);
        self.reconciled.insert(tenant.into());
        Ok(())
    }

    /// Read what is new of one tenant: after the position, starting one seq before it so the
    /// first transaction can be compared with the anchor. Complete transactions only; an answer
    /// without its end line or with a gap adds nothing. A transaction above `flush.max_bytes`
    /// is written in parts while it is read, and gets its manifest once the answer is complete.
    async fn read(&mut self, env: &Env, source: &dyn Source, t: &Tenant, limit: Option<i64>, now: DateTime<Utc>) -> Result<bool, ChainError> {
        let tenant = t.id.as_str();
        let ch = self.st.chains.get(tenant).expect("chain exists").clone();
        let (pos, anchor, prev) = match self.collected.get(tenant) {
            Some(c) => (c.read_to, c.anchor.clone(), c.hash.clone()),
            None => (ch.shipped_seq, ch.anchor.clone(), ch.shipped_hash.clone()),
        };
        if t.seq < pos {
            return Err(ChainError::Rewound(format!("the tenant's highest seq {} lies below the position {pos}", t.seq)));
        }
        let highest = limit.map_or(t.seq, |l| l.min(t.seq));
        if pos >= highest {
            self.chain(tenant).unread_at = None;
            return Ok(false);
        }
        let mut items: Vec<Item> = vec![];
        let mut big: Option<Box<Streaming>> = None;
        let read = self.read_answers(env, source, tenant, (pos, &anchor, prev), limit, now, &mut items, &mut big).await;
        let end = match read {
            Ok(end) => end,
            Err(e) => {
                if let Some(b) = big.as_mut() {
                    b.abort().await;
                }
                for i in items.iter_mut() {
                    if let Item::Big(b) = i {
                        b.abort().await;
                    }
                }
                return Err(e);
            }
        };
        let last_read = items.last().map(|i| match i {
            Item::Small(e, _) => e.seq,
            Item::Big(b) => b.seq,
        });
        // whole transactions without a gap after the position: discovery evaluates them in passing
        if let Some(to) = last_read {
            let mut keep = crate::tenant_targets::tap_keep(&self.tap, tenant);
            for i in &items {
                match i {
                    Item::Small(e, _) => {
                        for l in &e.lines {
                            keep.line(e.seq, l);
                        }
                    }
                    Item::Big(b) => keep.merge(&b.found),
                }
                if keep.over() {
                    break;
                }
            }
            crate::tenant_targets::tap_push(&self.tap, tenant, pos, to, keep);
        }
        let more = end.is_some_and(|e| e.1) || last_read.unwrap_or(pos) < highest;
        let mut rest = items.into_iter();
        while let Some(item) = rest.next() {
            match item {
                Item::Small(e, n) => {
                    let c = self.collected.entry(tenant.into()).or_default();
                    c.bytes += n;
                    c.sizes.push(n);
                    c.read_to = e.seq;
                    c.anchor = Some(e.anchor());
                    c.hash = e.hash();
                    c.entries.push(e);
                }
                Item::Big(mut b) => {
                    if let Err(e) = self.write_big(env, tenant, &mut b, now).await {
                        b.abort().await;
                        for i in rest.by_ref() {
                            if let Item::Big(mut b) = i {
                                b.abort().await;
                            }
                        }
                        return Err(ChainError::Other(e));
                    }
                }
            }
        }
        let last_at = self
            .collected
            .get(tenant)
            .and_then(|c| c.entries.last())
            .and_then(|e| e.time())
            .or_else(|| self.chain_time(tenant));
        self.chain(tenant).unread_at = if more { last_at } else { None };
        self.read_any |= last_read.is_some();
        Ok(more && last_read.is_some())
    }

    /// Commit time of the transaction at the position of a chain, if known.
    fn chain_time(&self, tenant: &str) -> Option<DateTime<Utc>> {
        self.st.chains.get(tenant)?.anchor.as_ref().and_then(|a| crate::journal::parse_time(&a.at))
    }

    /// The answers of one read: the first from one seq before the position (anchor), a second
    /// after the position when the transaction at the position alone filled the first. Returns
    /// the end line, or `None` when the snapshot point was passed.
    #[allow(clippy::too_many_arguments, unused_assignments)]
    async fn read_answers(
        &mut self,
        env: &Env,
        source: &dyn Source,
        tenant: &str,
        (pos, anchor, mut prev): (i64, &Option<Anchor>, String),
        limit: Option<i64>,
        now: DateTime<Utc>,
        items: &mut Vec<Item>,
        big: &mut Option<Box<Streaming>>,
    ) -> Result<Option<(i64, bool)>, ChainError> {
        struct Txn {
            seq: i64,
            txn: Value,
            at: String,
            lines: Vec<String>,
            bytes: u64,
        }
        let max = env.policy.flush.max_bytes();
        let mut after = (pos - 1).max(0);
        let mut expect = after + 1;
        let mut held = 0u64;
        loop {
            let mut lines = changes_waiting(source, tenant, after, env.max_rows).await?;
            let mut cur: Option<Txn> = None;
            let mut end = None;
            let mut beyond = false;
            // the transaction before a head or the end line is complete
            macro_rules! close {
                () => {
                    if let Some(x) = cur.take() {
                        let e = Entry {
                            seq: x.seq,
                            txn: x.txn,
                            at: x.at,
                            prev: prev.clone(),
                            lines: x.lines,
                        };
                        prev = e.hash();
                        held += x.bytes + 96;
                        items.push(Item::Small(e, x.bytes + 96));
                    }
                    if let Some(mut b) = big.take() {
                        if let Err(e) = b.finish().await {
                            b.abort().await;
                            return Err(ChainError::Other(e));
                        }
                        prev = b.hash.clone();
                        items.push(Item::Big(b));
                    }
                };
            }
            while let Some(l) = lines.next_line().await? {
                match parse_line(&l)? {
                    Line::Head { seq, txn, at } => {
                        if seq != expect {
                            return Err(ChainError::Gap(format!("the answer goes from seq {} to {seq}", expect - 1)));
                        }
                        // enough held: stop between two transactions; the rest comes next round
                        if seq > pos + 1 && held + cur.as_ref().map_or(0, |x| x.bytes) >= env.answer_max {
                            close!();
                            return Ok(Some((seq - 1, true)));
                        }
                        close!();
                        expect = seq + 1;
                        if seq == pos {
                            // the transaction at the position: compared with the anchor, then dropped
                            if let Some(a) = anchor
                                && (a.txn != txn || a.at != at)
                            {
                                return Err(ChainError::Rewound(format!(
                                    "the transaction at seq {pos} is {txn} of {at}, the chain holds {} of {}",
                                    a.txn, a.at
                                )));
                            }
                            continue;
                        }
                        if limit.is_some_and(|x| seq > x) {
                            beyond = true;
                            break;
                        }
                        cur = Some(Txn {
                            seq,
                            txn,
                            at,
                            bytes: l.len() as u64 + 1,
                            lines: vec![l],
                        });
                    }
                    Line::Row { seq, .. } => {
                        if seq == pos && cur.is_none() && big.is_none() {
                            continue;
                        }
                        if let Some(b) = big.as_mut() {
                            if seq != b.seq {
                                return Err(ChainError::Gap(format!("a row of seq {seq} inside transaction {}", b.seq)));
                            }
                            b.line(&l).await?;
                            continue;
                        }
                        let x = cur.as_mut().ok_or_else(|| ChainError::Other(anyhow::anyhow!("a row before the head of its transaction")))?;
                        if seq != x.seq {
                            return Err(ChainError::Gap(format!("a row of seq {seq} inside transaction {}", x.seq)));
                        }
                        x.bytes += l.len() as u64 + 1;
                        x.lines.push(l);
                        if x.bytes > max {
                            // too large to collect: from here on it is written while it is read
                            let x = cur.take().expect("present");
                            let b = Box::new(Streaming::new(self, env, tenant, x.seq, x.txn, x.at, &prev, now)?);
                            *big = Some(b);
                            let b = big.as_mut().expect("just set");
                            for l in &x.lines {
                                // on failure the caller aborts the upload of `big`
                                b.line(l).await?;
                            }
                        }
                    }
                    Line::End { seq, more } => {
                        end = Some((seq, more));
                        break;
                    }
                }
            }
            if beyond {
                close!();
                return Ok(None);
            }
            let Some((seq, more)) = end else { return Err(ChainError::Incomplete) };
            if seq != expect - 1 {
                return Err(ChainError::Gap(format!("the end line names seq {seq}, the answer ends at {}", expect - 1)));
            }
            close!();
            if pos > 0 && expect <= pos {
                return Err(ChainError::Rewound(format!("the answer does not reach the position {pos}")));
            }
            if pos > 0 && after < pos && seq == pos && more && items.is_empty() {
                after = pos;
                continue;
            }
            return Ok(Some((seq, more)));
        }
    }

    /// A transaction written in parts while it was read: the entries collected before it go
    /// first, then its record is completed and its manifest written.
    async fn write_big(&mut self, env: &Env, tenant: &str, b: &mut Streaming, now: DateTime<Utc>) -> Result<()> {
        self.flush(env, tenant, now).await?;
        let shipped = self.chain(tenant).shipped_seq;
        anyhow::ensure!(shipped + 1 == b.seq, "the chain ends at seq {shipped}, not before the large entry {}; read again", b.seq);
        let obj = b.commit(env).await?;
        let at = crate::journal::parse_time(&b.at).unwrap_or(now);
        let effects = std::mem::take(&mut b.effects).into_iter().map(|e| (b.seq, at, e)).collect();
        self.ship_entry_run(env, tenant, effects, (b.seq, b.seq, b.hash.clone(), at, obj), now).await?;
        let ch = self.chain(tenant);
        ch.anchor = Some(b.anchor());
        // a transaction this large is never a record of a run
        ch.foreign_seq = ch.foreign_seq.max(b.seq);
        ch.seg_times.insert(b.seq, at);
        while ch.seg_times.len() > SEG_TIMES_MAX {
            ch.seg_times.pop_first();
        }
        self.segments += 1;
        Ok(())
    }

    /// Chains taken back after a lost state: each is named again once its manifests were read
    /// and checked; until then it stays out of the head states (never named at seq 0).
    async fn retry_unreconciled(&mut self) {
        for (t, ch) in std::mem::take(&mut self.st.unreconciled) {
            if self.st.chains.contains_key(&t) {
                continue;
            }
            self.st.chains.insert(t.clone(), ch.clone());
            if let Err(e) = self.reconcile(&t).await {
                self.st.chains.remove(&t);
                self.st.unreconciled.insert(t.clone(), ch);
                Shipper::chain_failed(self, &t, e);
            } else {
                self.heads_due = true;
            }
        }
    }

    /// Write the largest collected chain at once (the buffer budget is reached); `false` when
    /// nothing is collected.
    async fn flush_largest(&mut self, env: &Env, now: DateTime<Utc>) -> bool {
        let Some(t) = self.collected.iter().max_by_key(|(_, c)| c.bytes).map(|(t, _)| t.clone()) else {
            return false;
        };
        tracing::info!(target = %env.name, tenant = %t, "buffer budget reached: writing the largest chain early");
        if let Err(e) = self.flush(env, &t, now).await {
            Shipper::chain_failed(self, &t, ChainError::Other(e));
            self.collected.remove(&t);
        }
        true
    }

    /// Write the collected entries of a chain as one segment with its manifest.
    async fn flush(&mut self, env: &Env, tenant: &str, now: DateTime<Utc>) -> Result<()> {
        let Some(mut c) = self.collected.remove(tenant) else { return Ok(()) };
        if c.entries.is_empty() {
            return Ok(());
        }
        if !self.reconciled.contains(tenant) {
            // the target may hold a manifest the state does not know: a segment now would fork
            // the chain. What was collected is read again if this fails.
            self.reconcile(tenant).await.map_err(|e| match e {
                ChainError::Other(e) => e,
                e => anyhow::anyhow!("{e:?}"),
            })?;
            if self.chain(tenant).shipped_seq + 1 != c.entries[0].seq {
                return Ok(());
            }
        }
        // an entry above `max_bytes` goes in a segment of its own (in parts, as it is large)
        let max = env.policy.flush.max_bytes();
        let mut runs: Vec<Vec<Entry>> = vec![];
        let mut run: Vec<Entry> = vec![];
        for (e, n) in std::mem::take(&mut c.entries).into_iter().zip(std::mem::take(&mut c.sizes)) {
            if n > max {
                if !run.is_empty() {
                    runs.push(std::mem::take(&mut run));
                }
                runs.push(vec![e]);
            } else {
                run.push(e);
            }
        }
        if !run.is_empty() {
            runs.push(run);
        }
        for entries in runs {
            let last = entries.last().expect("one");
            let (hash, anchor) = (last.hash(), last.anchor());
            let part = Collected {
                entries,
                hash,
                ..Default::default()
            };
            self.write_run(env, tenant, part, now).await?;
            self.chain(tenant).anchor = Some(anchor);
        }
        Ok(())
    }

    /// Write one run of entries as a segment with its manifest.
    async fn write_run(&mut self, env: &Env, tenant: &str, c: Collected, now: DateTime<Utc>) -> Result<()> {
        let p = self.chain(tenant).pseudonym.clone();
        let (first, last) = (c.entries[0].seq, c.entries.last().expect("one").seq);
        let first_at = c.first_at();
        let last_entry = c.hash.clone();
        let last_committed = c.entries.last().and_then(|e| e.time()).unwrap_or(now);
        let plain = crate::journal::segment_plain(&chain_of(tenant), &c.entries);
        let packed = zstd::encode_all(&plain[..], 3)?;
        drop(plain);
        // the segment's key is unique per write: a repeat after a crash never clashes
        let key = layout::seg_key(&p, first, last, &crypto::random_key_hex()[..8]);
        let seg = if packed.len() as u64 > env.inline_max {
            // a segment above `inline_max` (one large transaction) goes as a record in parts
            let chunks: Vec<&[u8]> = packed.chunks(env.part_size as usize).collect();
            let n = chunks.len();
            let sealed = chunks
                .iter()
                .enumerate()
                .map(|(i, c)| self.key.seal(&layout::part_context(&key, i as u32 + 1, i + 1 == n), c))
                .collect::<Result<Vec<_>>>()?;
            drop(packed);
            let sizes: Vec<PartRef> = sealed
                .iter()
                .map(|c| PartRef {
                    size: c.len() as u64,
                    sha256: sha256_hex(c),
                })
                .collect();
            let r = env.put_parts(&*self.store, &key, sealed, now).await?;
            ObjRef {
                key,
                size: r.size,
                sha256: None,
                parts: sizes,
            }
        } else {
            let ct = self.key.seal(&layout::seg_context(&p, first, last), &packed)?;
            let r = env.put(&*self.store, &key, ct, now).await?;
            ObjRef {
                key,
                size: r.size,
                sha256: Some(r.sha256),
                parts: vec![],
            }
        };
        let foreign = c.entries.iter().filter(|e| !crate::runlog::only_run_records(&e.lines)).map(|e| e.seq).max();
        self.ship_entry_run(env, tenant, effects_of(&c.entries, now), (first, last, last_entry, last_committed, seg), now)
            .await?;
        let ch = self.chain(tenant);
        if let Some(f) = foreign {
            ch.foreign_seq = ch.foreign_seq.max(f);
        }
        if let Some(t) = first_at {
            ch.seg_times.insert(last, t);
            while ch.seg_times.len() > SEG_TIMES_MAX {
                ch.seg_times.pop_first();
            }
        }
        self.segments += 1;
        Ok(())
    }

    /// Register what a written segment's rows mean for contents, then write its manifest; the
    /// chain is left as it was if the manifest cannot be written.
    async fn ship_entry_run(
        &mut self,
        env: &Env,
        tenant: &str,
        effects: Vec<(i64, DateTime<Utc>, Effect)>,
        seg: (i64, i64, String, DateTime<Utc>, ObjRef),
        now: DateTime<Utc>,
    ) -> Result<()> {
        let saved = self.chain(tenant).clone();
        let key = self.key.clone();
        apply_effects(self.chain(tenant), &key, tenant, effects);
        if let Err(e) = self.write_manifest(env, tenant, Some(seg), now).await {
            self.st.chains.insert(tenant.into(), saved);
            return Err(e);
        }
        Ok(())
    }

    /// Write the manifest of a segment, or (`None`) one that only lists contents sent late or
    /// waived.
    async fn write_manifest(&mut self, env: &Env, tenant: &str, seg: Option<(i64, i64, String, DateTime<Utc>, ObjRef)>, now: DateTime<Utc>) -> Result<()> {
        let st = self.chain(tenant).clone();
        let late = seg.is_none();
        let (first, last, last_entry, last_committed, obj) = match seg {
            Some((f, l, e, t, o)) => (f, l, e, t, Some(o)),
            None => (st.shipped_seq + 1, st.shipped_seq, st.shipped_hash.clone(), now, None),
        };
        let k = if late { st.late_n + 1 } else { 0 };
        let m = Manifest {
            v: layout::VERSION,
            chain: st.pseudonym.clone(),
            first,
            last,
            count: last - first + 1,
            prev_manifest: st.last_manifest.clone(),
            prev_entry: st.shipped_hash.clone(),
            last_entry: last_entry.clone(),
            segment: obj,
            blobs: st.unlisted.values().cloned().collect(),
            waived: st.waived.iter().cloned().collect(),
            last_committed: Some(env.time(last_committed)),
            written_at: env.time(now),
        };
        let mbytes = serde_json::to_vec(&m)?;
        let mkey = layout::manifest_key(&st.pseudonym, first, last, k);
        env.put(&*self.store, &mkey, mbytes.clone(), now).await?;
        let ch = self.chain(tenant);
        ch.shipped_seq = last;
        ch.shipped_hash = last_entry;
        ch.last_manifest = layout::manifest_hash(&mbytes);
        ch.last_manifest_key = Some(mkey);
        ch.unlisted.clear();
        ch.waived.clear();
        ch.late_n = k;
        ch.listed_complete = ch.complete_seq();
        // the signed head state follows what was written (while catching up, not after each write)
        self.st.written = true;
        Ok(())
    }

    /// Write the tenant list of the set if the tenants (without what moves) changed.
    async fn write_tenants(&mut self, env: &Env, tenants: &[&Tenant], now: DateTime<Utc>) -> Result<()> {
        // the rows of the route, and for every chain of the set whose tenant was purged or left
        // the scope its last full row: the list keeps naming every chain of the set
        let mut rows: Vec<Value> = vec![];
        let mut seen: BTreeSet<&str> = BTreeSet::new();
        for t in tenants {
            seen.insert(t.id.as_str());
            match self.st.chains.get(&t.id).and_then(|c| c.row.as_ref()) {
                Some(r) if t.purged => rows.push(r.clone()),
                _ => rows.push(t.raw.clone()),
            }
        }
        for (id, c) in &self.st.chains {
            if !seen.contains(id.as_str())
                && let Some(r) = &c.row
            {
                rows.push(r.clone());
            }
        }
        let ident: Vec<Value> = rows.iter().map(crate::source::identity_of).collect();
        let hash = sha256_hex(&serde_json::to_vec(&ident)?);
        if self.st.tenants_hash.as_deref() == Some(hash.as_str()) {
            return Ok(());
        }
        let list = TenantList {
            v: layout::VERSION,
            at: now,
            tenants: rows,
        };
        let key = layout::tenants_key(now);
        let ct = self.key.seal(&layout::tenants_context(&key), &serde_json::to_vec(&list)?)?;
        let r = env.put(&*self.store, &key, ct, now).await?;
        self.st.tenants_obj = Some(ObjRef {
            key,
            size: r.size,
            sha256: Some(r.sha256),
            parts: vec![],
        });
        self.st.tenants_hash = Some(hash);
        self.heads_due = true;
        Ok(())
    }

    /// A signed head state of all chains of the set.
    async fn write_heads(&mut self, env: &Env, now: DateTime<Utc>, successor: Option<String>, trusted: &[String]) -> Result<()> {
        // the first head state of this process, or after one whose write was not confirmed: the
        // target may hold a newer one than the state knows (a crash between the head state and
        // the state file, a lost state); its number and hash continue the chain
        if self.st.heads_prev.is_none() || !self.heads_checked {
            let (h, _) = crate::replicate::latest_heads(&*self.store, &self.st.set, trusted, now).await?;
            if let Some(h) = h
                && h.body.n >= self.st.heads_n
            {
                self.st.heads_n = h.body.n;
                self.st.heads_prev = Some(sha256_hex(&h.bytes));
            }
            self.heads_checked = true;
        }
        let n = self.st.heads_n + 1;
        let snapshot = self.st.snapshot.as_ref().map(|s| s.iter().map(|(t, q)| (self.key.pseudonym(&chain_of(t)), *q)).collect());
        let body = HeadsBody {
            v: layout::VERSION,
            set: self.st.set.clone(),
            successor,
            instance: env.instance.clone(),
            drone: env.drone.clone(),
            target: env.name.clone(),
            n,
            at: now,
            prev: self.st.heads_prev.clone().unwrap_or_else(|| layout::ZERO.into()),
            key_id: env.signer.key_id.clone(),
            sealed: self.st.sealed,
            snapshot,
            tenants: self.st.tenants_obj.clone(),
            chains: self
                .st
                .chains
                .iter()
                .map(|(t, c)| {
                    let col = self.collected.get(t).and_then(|c| c.first_at());
                    HeadChain {
                        chain: c.pseudonym.clone(),
                        last: c.shipped_seq,
                        last_entry: c.shipped_hash.clone(),
                        manifest: c.last_manifest.clone(),
                        complete: c.listed_complete,
                        closed: c.closed,
                        source_seq: c.source_seq,
                        oldest_incomplete: [col, c.oldest_content(), c.unread_at].into_iter().flatten().min().map(|t| env.time(t)),
                    }
                })
                .collect(),
        };
        let bytes = Signed::sign(&env.signer, KIND_HEADS, &body)?;
        if let Err(e) = env.put(&*self.store, &layout::heads_key(now, n), bytes.clone(), now).await {
            // it may be on the target all the same: look again before the next one
            self.heads_checked = false;
            return Err(e);
        }
        self.st.heads_n = n;
        self.st.heads_prev = Some(sha256_hex(&bytes));
        self.st.heads_at = Some(now);
        self.st.written = false;
        self.st.sealed_heads = self.st.sealed;
        self.heads_due = false;
        Ok(())
    }

    /// Send the pending contents of every chain whose time has come, then list what was sent
    /// or waived in a late manifest. Stops at an unreachable kernel.
    async fn send_contents(&mut self, env: &Env, source: &dyn Source, cache: &mut ContentCache, now: DateTime<Utc>) {
        if self.st.sealed || !env.policy.binaries_now(now, true) {
            return;
        }
        let tenants: Vec<String> = self.st.chains.keys().cloned().collect();
        let mut stop = false;
        for t in tenants {
            let ch = self.st.chains.get(&t).expect("listed").clone();
            if ch.rewound.is_some() {
                continue;
            }
            if !self.reconciled.contains(&t) {
                // the target may hold a manifest the state does not know (a write that was not
                // confirmed): another one now would fork the chain
                if self.collected.contains_key(&t) || (ch.contents.is_empty() && ch.unlisted.is_empty() && ch.waived.is_empty()) {
                    continue;
                }
                if let Err(e) = self.reconcile(&t).await {
                    tracing::warn!(set = %self.st.set, tenant = %t, "contents wait until the chain is compared with the target: {e:?}");
                    continue;
                }
            }
            let p = ch.pseudonym.clone();
            let chain = chain_of(&t);
            let mut i = 0;
            while !stop && i < self.chain(&t).contents.len() {
                let c = self.chain(&t).contents[i].clone();
                if c.lost || c.retry_at.is_some_and(|r| r > now) {
                    i += 1;
                    continue;
                }
                let name = self.key.blob_name(&chain, &c.sha256);
                match self.send_content(env, source, cache, &p, &name, &c, now).await {
                    Ok(b) => {
                        let ch = self.chain(&t);
                        ch.contents.remove(i);
                        ch.unlisted.insert(b.name.clone(), b);
                        continue;
                    }
                    Err(SourceError::NotRestored(d)) | Err(SourceError::TooMany(d)) => {
                        self.chain(&t).contents[i].retry_at = Some(now + chrono::Duration::from_std(d).unwrap_or_default());
                    }
                    Err(SourceError::Lost) => {
                        self.chain(&t).contents[i].lost = true;
                    }
                    Err(SourceError::NotFound) => {
                        self.chain(&t).contents[i].missing_since.get_or_insert(now);
                    }
                    Err(SourceError::Unreachable(m)) => {
                        self.event(&t, "backup.source_unreachable", "warn", format!("content: {m}"));
                        stop = true;
                    }
                    Err(SourceError::Unauthorized(id)) => {
                        self.unauthorized = Some(id);
                        stop = true;
                    }
                    Err(SourceError::NoToken(m)) => {
                        tracing::warn!("no token yet: {m}");
                        stop = true;
                    }
                    Err(e) => {
                        self.event(&t, "backup.ship_error", "warn", format!("content of object {}: {e}", c.object));
                    }
                }
                i += 1;
            }
            let ch = self.chain(&t);
            if (!ch.unlisted.is_empty() || !ch.waived.is_empty())
                && let Err(e) = self.write_manifest(env, &t, None, now).await
            {
                // it may be on the target all the same: look there before the next one
                self.reconciled.remove(&t);
                self.event(&t, "backup.ship_error", "warn", format!("manifest of contents: {e:#}"));
            }
        }
    }

    /// One content: there already (HEAD), or fetched and written, whole up to `inline_max`, else
    /// in parts. Size and SHA-256 are checked before the record is complete on the target;
    /// content that differs from its row counts as missing.
    #[allow(clippy::too_many_arguments)]
    async fn send_content(
        &mut self,
        env: &Env,
        source: &dyn Source,
        cache: &mut ContentCache,
        p: &str,
        name: &str,
        c: &PendingContent,
        now: DateTime<Utc>,
    ) -> Result<BlobRef, SourceError> {
        let other = |e: anyhow::Error| SourceError::Other(format!("{e:#}"));
        let bkey = layout::blob_key(p, name);
        if let Some(m) = self.store.head_full(&bkey).await.map_err(other)? {
            let b = BlobRef {
                name: name.into(),
                size: m.size,
                sha256: if m.parts.is_empty() { m.sha256 } else { None },
                parts: m.parts,
            };
            // a manifest naming it without a checksum could not be read again
            b.obj(p).check().map_err(other)?;
            return Ok(b);
        }
        if c.link.is_empty() || !crate::source::valid_link(&c.link) {
            return Err(SourceError::NotFound);
        }
        if c.size <= env.inline_max {
            // shared with the cache, not copied
            let data = match cache.get(&c.sha256) {
                Some(d) => d,
                None => {
                    let d = fetch_content(source, &c.link, None, c.size).await?;
                    if d.len() as u64 != c.size || sha256_hex(&d) != c.sha256 {
                        return Err(SourceError::NotFound);
                    }
                    let d = Arc::new(d);
                    cache.put(&c.sha256, &d);
                    d
                }
            };
            let ct = self.key.seal(&layout::blob_context(p, name), &data).map_err(other)?;
            drop(data);
            let r = env.put(&*self.store, &bkey, ct, now).await.map_err(other)?;
            self.contents += 1;
            return Ok(BlobRef {
                name: name.into(),
                size: r.size,
                sha256: Some(r.sha256),
                parts: vec![],
            });
        }
        // in parts: ranged reads, a running SHA-256 over the plain bytes, each part sealed alone
        use sha2::Digest;
        let upload = self.store.multipart_start(&bkey, env.lock(now)).await.map_err(other)?;
        let store = self.store.clone();
        let abort = |e: SourceError| {
            let (store, bkey, upload) = (store.clone(), bkey.clone(), upload.clone());
            async move {
                let _ = store.multipart_abort(&bkey, &upload).await;
                e
            }
        };
        let mut sha = sha2::Sha256::new();
        let mut off = 0u64;
        let mut n = 0u32;
        let mut done = vec![];
        while off < c.size {
            let len = env.part_size.min(c.size - off);
            let chunk = match fetch_content(source, &c.link, Some((off, len)), len).await {
                Ok(x) => x,
                Err(e) => return Err(abort(e).await),
            };
            if chunk.len() as u64 != len {
                return Err(abort(SourceError::NotFound).await);
            }
            sha.update(&chunk);
            off += len;
            n += 1;
            let sealed = match self.key.seal(&layout::part_context(&bkey, n, off >= c.size), &chunk) {
                Ok(x) => x,
                Err(e) => return Err(abort(other(e)).await),
            };
            drop(chunk);
            match self.store.multipart_part(&bkey, &upload, n, sealed).await {
                Ok(u) => done.push(u),
                Err(e) => return Err(abort(other(e)).await),
            }
        }
        if hex::encode(sha.finalize()) != c.sha256 {
            return Err(abort(SourceError::NotFound).await);
        }
        let r = match self.store.multipart_complete(&bkey, &upload, &done).await {
            Ok(r) => r,
            Err(e) => return Err(abort(other(e)).await),
        };
        env.confirm(&*self.store, &r).await.map_err(other)?;
        self.contents += 1;
        Ok(BlobRef {
            name: name.into(),
            size: r.size,
            sha256: None,
            parts: done.into_iter().map(|u| u.part).collect(),
        })
    }

    /// Renew the retention of every record of a running set, in a slow pass: a record with less
    /// than half of `lock.days` left is locked again for `lock.days` from now. At most `budget`
    /// records per round; a new pass begins every quarter of `lock.days`, after a pass with
    /// failures at most a day later.
    async fn renew(&mut self, env: &Env, now: DateTime<Utc>, budget: usize) {
        let days = env.policy.lock.days as i64;
        if days == 0 {
            return;
        }
        let full = chrono::Duration::days(days);
        let pause = if self.st.renew_failed.is_some() {
            (full / 4).min(chrono::Duration::days(1))
        } else {
            full / 4
        };
        if self.st.renew_cursor.is_none() && self.st.renew_done_at.is_some_and(|t| now - t < pause) {
            self.retention_alert(full, now);
            return;
        }
        let keys = match self.store.list_page("", self.st.renew_cursor.as_deref(), budget).await {
            Ok(k) => k,
            Err(e) => {
                self.event("", "backup.retention_error", "warn", format!("listing set {}: {e:#}", self.st.set));
                return;
            }
        };
        let mode = env.policy.lock.mode;
        let mut failed: Option<(DateTime<Utc>, String)> = None;
        for k in &keys {
            self.st.renew_cursor = Some(k.clone());
            let m = match self.store.head(k).await {
                Ok(Some(m)) => m,
                Ok(None) => continue,
                Err(e) => {
                    // how long the record is locked is not known: seen again in the next pass
                    tracing::warn!(set = %self.st.set, key = %k, "retention not read: {e:#}");
                    if failed.is_none() {
                        failed = Some((now + full / 2, format!("{k}: {e:#}")));
                    }
                    continue;
                }
            };
            let until = m.retain_until.unwrap_or(now);
            if until - now >= full / 2 {
                continue;
            }
            if let Err(e) = self.store.extend_retention(k, (mode, now + full)).await {
                tracing::warn!(set = %self.st.set, key = %k, "retention not renewed: {e:#}");
                if failed.as_ref().is_none_or(|f| until < f.0) {
                    failed = Some((until, format!("{e:#}")));
                }
            }
        }
        if let Some(f) = failed {
            let min = |o: &Option<(DateTime<Utc>, String)>| o.as_ref().map_or(f.0, |o| o.0.min(f.0));
            self.st.renew_failed = Some((min(&self.st.renew_failed), f.1.clone()));
            self.st.renew_pass_failed = Some((min(&self.st.renew_pass_failed), f.1));
        }
        if keys.len() < budget {
            // the end of the pass: what failed on any of its pages counts, an older failure not
            self.st.renew_cursor = None;
            self.st.renew_done_at = Some(now);
            self.st.renew_failed = self.st.renew_pass_failed.take();
        }
        self.retention_alert(full, now);
    }

    /// The failure of the renewal stands until a pass without one, also between two passes.
    fn retention_alert(&mut self, full: chrono::Duration, now: DateTime<Utc>) {
        if let Some((until, e)) = self.st.renew_failed.clone() {
            let lvl = if until - now < full / 4 { "alarm" } else { "warn" };
            self.event(
                "",
                "backup.retention_error",
                lvl,
                format!("the retention of set {} could not be renewed (earliest end {until}): {e}", self.st.set),
            );
        }
    }

    /// Contents that do not come: lost, or missing longer than `alarm`; one alert per chain.
    fn unavailable(&self, alarm: Duration, now: DateTime<Utc>) -> Vec<(String, String)> {
        let mut out = vec![];
        for (t, ch) in &self.st.chains {
            let ids: BTreeSet<&str> = ch
                .contents
                .iter()
                .filter(|c| c.lost || c.missing_since.is_some_and(|m| age(now, m) >= alarm))
                .map(|c| c.object.as_str())
                .collect();
            if !ids.is_empty() {
                out.push((t.clone(), ids.into_iter().collect::<Vec<_>>().join(", ")));
            }
        }
        out
    }

    /// Oldest time not complete on the target, per chain (lag).
    fn lag(&self, tenant: &str, c: &ChainState) -> Option<DateTime<Utc>> {
        let col = self.collected.get(tenant).and_then(|c| c.first_at());
        [col, c.oldest_content(), c.unread_at].into_iter().flatten().min()
    }
}

/// Read a segment (whole or in parts): open, unpack, parse.
/// Read a record without holding it: whole when it is not in parts (at most `inline_max`),
/// otherwise part by part with a ranged read each; every piece is checked against the manifest
/// and opened, and its plain bytes are handed on.
pub async fn read_record(store: &dyn ObjectStore, key: &SetKey, obj: &ObjRef, ctx: &str, f: &mut (dyn FnMut(Vec<u8>) -> Result<()> + Send)) -> Result<()> {
    let name = &obj.key;
    if obj.parts.is_empty() {
        let data = store.get(name).await?.with_context(|| format!("{name} missing"))?;
        return f(open_record(key, obj, &data, ctx)?);
    }
    let n = obj.parts.len();
    let mut off = 0u64;
    for (i, p) in obj.parts.iter().enumerate() {
        let chunk = store.get_range(name, off, p.size).await?.with_context(|| format!("{name} missing"))?;
        anyhow::ensure!(chunk.len() as u64 == p.size, "{name}: shorter than its parts");
        anyhow::ensure!(sha256_hex(&chunk) == p.sha256, "{name}: part {} differs from its checksum", i + 1);
        f(key.open(&layout::part_context(name, i as u32 + 1, i + 1 == n), &chunk)?)?;
        off += p.size;
    }
    anyhow::ensure!(off == obj.size, "{name}: its parts do not add up to its size");
    Ok(())
}

/// Read a segment line by line without holding it, checked against its manifest (range) and
/// against `prev`, the hash of the entry before it. Returns the hash of its last entry.
#[allow(clippy::too_many_arguments)]
pub async fn scan_segment(
    store: &dyn ObjectStore,
    key: &SetKey,
    p: &str,
    first: i64,
    last: i64,
    seg: &ObjRef,
    prev: &str,
    f: &mut (dyn FnMut(crate::journal::SegItem<'_>) -> Result<()> + Send),
) -> Result<String> {
    let mut scan = crate::journal::SegmentScan::new(first, last, prev)?;
    read_record(store, key, seg, &layout::seg_context(p, first, last), &mut |plain| scan.push(&plain, &mut *f))
        .await
        .with_context(|| seg.key.clone())?;
    scan.finish(f).with_context(|| seg.key.clone())
}

/// Open a record: whole under `ctx`, or part by part, each under its own context.
pub fn open_record(key: &SetKey, obj: &ObjRef, data: &[u8], ctx: &str) -> Result<Vec<u8>> {
    let name = &obj.key;
    anyhow::ensure!(data.len() as u64 == obj.size, "{name}: size {} differs from {}", data.len(), obj.size);
    if obj.parts.is_empty() {
        anyhow::ensure!(obj.sha256.as_deref() == Some(sha256_hex(data).as_str()), "{name}: checksum differs");
        return key.open(ctx, data);
    }
    let mut out = vec![];
    let mut off = 0usize;
    let n = obj.parts.len();
    for (i, p) in obj.parts.iter().enumerate() {
        let end = off + p.size as usize;
        let chunk = data.get(off..end).with_context(|| format!("{name}: shorter than its parts"))?;
        anyhow::ensure!(sha256_hex(chunk) == p.sha256, "{name}: part {} differs from its checksum", i + 1);
        out.extend(key.open(&layout::part_context(&obj.key, i as u32 + 1, i + 1 == n), chunk)?);
        off = end;
    }
    Ok(out)
}

/// What `status` shows of a target's state: positions and counts, never a content's hash, link
/// or blob name (they would end up in the operator's logs).
pub fn status_view(st: &crate::state::TargetState) -> Value {
    let set = |s: &SetState| {
        let chains: serde_json::Map<String, Value> = s
            .chains
            .iter()
            .map(|(t, c)| {
                (
                    t.clone(),
                    serde_json::json!({
                        "shipped_seq": c.shipped_seq,
                        "complete_seq": c.complete_seq(),
                        "source_seq": c.source_seq,
                        "pending": c.contents.len(),
                        "pending_objects": c.contents.iter().map(|x| x.object.as_str()).collect::<BTreeSet<_>>(),
                        "unlisted": c.unlisted.len(),
                        "waived": c.waived.len(),
                        "unreadable": c.unreadable.len(),
                        "closed": c.closed,
                        "out_of_scope": c.out_of_scope,
                        "rewound": c.rewound,
                    }),
                )
            })
            .collect();
        serde_json::json!({
            "set": s.set,
            "created_at": s.created_at,
            "sealed": s.sealed,
            "snapshot": s.snapshot.is_some(),
            "heads_n": s.heads_n,
            "heads_at": s.heads_at,
            "chains": chains,
        })
    };
    serde_json::json!({
        "cur": st.cur.as_ref().map(set),
        "next": st.next.as_ref().map(set),
        "old_sets": st.old_sets.iter().map(|o| o.set.clone()).collect::<Vec<_>>(),
        "alerts": st.alerts,
        "webhook_waiting": st.outbox.len(),
    })
}

/// One target: its sets, state and alerts.
pub struct Shipper {
    pub env: Arc<Env>,
    pub root: Arc<dyn ObjectStore>,
    pub keys: Arc<Keys>,
    pub state_file: StateFile,
    pub state: TargetState,
    pub cur: Option<Live>,
    pub next: Option<Live>,
    pub alerter: Alerter,
    _lock: std::fs::File,
    lock_checked: bool,
    /// Keys trusted for the drone's own head states (its own, and those of the configuration).
    trusted_heads: Vec<String>,
    /// The target failed in this round (store not reachable, refused).
    failed: Option<String>,
    /// Alerts of this round that belong to no chain.
    events: Vec<Alert>,
    /// Highest seq and time per tenant from this round's tenant list.
    source: BTreeMap<String, Tenant>,
}

/// What one target did in one round.
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize)]
pub struct RoundReport {
    pub target: String,
    pub set: Option<String>,
    pub new_set: Option<String>,
    pub segments: usize,
    pub contents: usize,
    pub heads: bool,
    /// A tenant has more to read than one answer held, and this round wrote something: the
    /// next round may follow at once.
    pub behind: bool,
    /// Transactions were read in this round.
    pub read: bool,
    /// Contents that wait after this round, over all tenants: not asked for yet, or not handed
    /// out by the kernel. No error by itself; a number that stands still is a reason to look.
    pub pending: usize,
    pub errors: Vec<String>,
}

/// Pause of `run` after a round. Short while a target catches up (it wrote something and more
/// waits, whatever failed elsewhere). A round that read but wrote nothing and failed (the target
/// refuses writes) counts in `stalled`, and the pause doubles from `poll` up to
/// [`STALLED_PAUSE_MAX`]; otherwise `poll`.
pub fn next_pause(reps: &[RoundReport], poll: Duration, stalled: &mut u32) -> Duration {
    if reps.iter().any(|r| r.behind) {
        *stalled = 0;
        return CATCH_UP_PAUSE.min(poll);
    }
    // a retention that could not be renewed stands for up to a day and refuses no segment
    let refused = |r: &RoundReport| r.errors.iter().any(|e| !e.starts_with("backup.retention_error"));
    if reps.iter().any(|r| r.read && r.segments == 0 && refused(r)) {
        *stalled = stalled.saturating_add(1);
        let p = poll.saturating_mul(1u32 << (*stalled - 1).min(10));
        return p.min(STALLED_PAUSE_MAX.max(poll));
    }
    *stalled = 0;
    poll
}

/// Longest pause while a target refuses writes.
pub const STALLED_PAUSE_MAX: Duration = Duration::from_secs(900);

/// A tenant target found in a change stream begins a new set by its policy at most this often.
pub const TENANT_SET_EVERY: Duration = Duration::from_secs(86400);

/// Least pause between two rounds while catching up.
pub const CATCH_UP_PAUSE: Duration = Duration::from_secs(1);

/// Rounds of `run`: `clock` gives the time of each round, `sleep` waits between them, until
/// `until` (if given) has passed or `stopped` says so (checked between rounds, never inside one).
/// Ends with an error the drone cannot go on from (`401`).
pub async fn run_rounds<C, S, F>(d: &mut Drone, poll: Duration, mut clock: C, mut sleep: S, until: Option<DateTime<Utc>>, stopped: &dyn Fn() -> bool) -> Result<()>
where
    C: FnMut() -> DateTime<Utc>,
    S: FnMut(Duration) -> F,
    F: std::future::Future<Output = ()>,
{
    let mut stalled = 0u32;
    loop {
        let now = clock();
        if until.is_some_and(|u| now >= u) || stopped() {
            return Ok(());
        }
        let pause = match d.round(now).await {
            Ok(reps) => {
                for r in reps.iter().filter(|r| !r.errors.is_empty()) {
                    tracing::error!(target = %r.target, "{}", r.errors.join("; "));
                }
                next_pause(&reps, poll, &mut stalled)
            }
            Err(e) if crate::source::unauthorized_in(&e).is_some() => return Err(e),
            Err(e) => {
                tracing::error!("{e:#}");
                poll
            }
        };
        sleep(pause).await;
    }
}

impl Shipper {
    pub fn new(cfg: &Config, target: &Target, root: Arc<dyn ObjectStore>, keys: Arc<Keys>, signer: Arc<SigningKey>) -> Result<Shipper> {
        target.validate_shipping().with_context(|| format!("target {}", target.name))?;
        std::fs::create_dir_all(&cfg.state_dir)?;
        crate::state::note_target(&cfg.state_dir, &target.name)?;
        let lock = crate::state::lock_target(&cfg.state_dir, &target.name)?;
        anyhow::ensure!(
            !cfg.trusted_ack_keys.contains(&signer.public_hex()),
            "the drone's signing key is listed in trusted_ack_keys; acknowledgements need keys of their own"
        );
        let state_file = StateFile::new(&cfg.state_dir, &target.name);
        let state = state_file.load()?;
        let mut trusted_heads = cfg.trusted_heads_keys.clone();
        trusted_heads.push(signer.public_hex());
        Ok(Shipper {
            env: Arc::new(Env {
                name: target.name.clone(),
                target: target.clone(),
                policy: target.policy.clone(),
                signer,
                instance: cfg.instance.clone(),
                drone: cfg.drone_name(),
                heads_interval: cfg.heads_interval,
                alerts: cfg.alerts.clone(),
                replicas: cfg.replicas.iter().filter(|r| r.via == target.name).cloned().collect(),
                trusted_acks: cfg.trusted_ack_keys.clone(),
                max_rows: cfg.max_rows,
                answer_max: (cfg.buffer_budget / 2).max(1),
                inline_max: cfg.inline_max,
                part_size: cfg.part_size,
                snapshot: cfg.mode == crate::config::Mode::Snapshot,
                tap: Default::default(),
            }),
            root,
            keys,
            state_file,
            state,
            cur: None,
            next: None,
            alerter: Alerter::with_ca(cfg.alerts.webhook.clone(), cfg.ca_pem.as_deref()),
            _lock: lock,
            lock_checked: false,
            trusted_heads,
            failed: None,
            events: vec![],
            source: BTreeMap::new(),
        })
    }

    pub fn name(&self) -> &str {
        &self.env.name
    }

    fn save(&mut self) -> Result<()> {
        // not opened (the target refused, or was not reached): the state on the volume stays
        if let Some(cur) = &self.cur {
            self.state.cur = Some(cur.st.clone());
            self.state.next = self.next.as_ref().map(|l| l.st.clone());
        }
        self.state_file.save(&self.state)
    }

    fn note(&mut self, id: &str, level: &str, detail: String, now: DateTime<Utc>) {
        tracing::warn!(target = %self.env.name, alert = id, "{detail}");
        let a = alert(id, level, &self.env.name, None, now, detail);
        self.events.push(a);
    }

    /// Object Lock and put-only-new, once per start.
    async fn check_target(&mut self, now: DateTime<Utc>) -> Result<()> {
        if self.lock_checked {
            return Ok(());
        }
        self.check_names(now).await?;
        let env = self.env.clone();
        if env.policy.lock.require && !self.root.lock_enabled().await? {
            self.note(
                "backup.no_object_lock",
                "alarm",
                format!("bucket of target {} has no Object Lock; nothing is written", env.name),
                now,
            );
            bail!("target {} has no Object Lock", env.name);
        }
        // put only new: the store must refuse a second, different object under the same name
        let key = format!("probe/shipper-{}-{}.txt", &crypto::random_key_hex()[..8], now.format("%Y%m%dT%H%M%S%.6fZ"));
        self.root.put(&key, b"i3cm-shipper start probe".to_vec(), env.lock(now)).await?;
        if self.root.put(&key, b"i3cm-shipper start probe, overwritten".to_vec(), None).await.is_ok() {
            self.note(
                "backup.no_conditional_put",
                "alarm",
                format!("target {} overwrote an object despite If-None-Match; nothing is written", env.name),
                now,
            );
            bail!("target {} does not honour If-None-Match", env.name);
        }
        // records in parts: the completion must be conditional too
        let mk = format!("{key}.parts");
        let first = env.put_parts(&*self.root, &mk, vec![b"i3cm-shipper probe in parts".to_vec()], now).await?;
        let again = async {
            let u = self.root.multipart_start(&mk, None).await?;
            let p = self.root.multipart_part(&mk, &u, 1, b"i3cm-shipper probe in parts, overwritten".to_vec()).await?;
            match self.root.multipart_complete(&mk, &u, &[p]).await {
                Ok(r) => Ok::<bool, anyhow::Error>(r.sha256 != first.sha256),
                Err(e) => {
                    let _ = self.root.multipart_abort(&mk, &u).await;
                    let _ = e;
                    Ok(false)
                }
            }
        }
        .await?;
        if again {
            self.note(
                "backup.no_conditional_put",
                "alarm",
                format!("target {} overwrote a record in parts despite If-None-Match; nothing is written", env.name),
                now,
            );
            bail!("target {} does not honour If-None-Match on records in parts", env.name);
        }
        // uploads left open by a crash: only those older than an hour (another writer's upload
        // under the same prefix may be running)
        for (k, u, started) in self.root.multipart_list("").await? {
            if started.is_some_and(|t| now - t < chrono::Duration::hours(1)) {
                continue;
            }
            tracing::info!(target = %env.name, key = %k, "aborting an upload left open");
            let _ = self.root.multipart_abort(&k, &u).await;
        }
        self.lock_checked = true;
        Ok(())
    }

    fn scope(&self, k: &SetKey) -> Scope {
        match self.env.target.tenant_id() {
            Some(t) => Scope::Tenant { chain: k.pseudonym(&chain_of(t)) },
            None => Scope::Instance,
        }
    }

    /// Whether a set carries the names of this drone and its instance.
    fn own_names(&self, d: &layout::SetDescriptor) -> bool {
        d.drone == self.env.drone && d.instance == self.env.instance
    }

    /// Before anything is written, the probes included: the set in the state must carry the names of
    /// this drone. Without a state, or when its set is not on the target (another bucket), the
    /// newest set on the target decides.
    async fn check_names(&mut self, now: DateTime<Utc>) -> Result<()> {
        if let Some(set) = self.state.cur.as_ref().map(|s| s.set.clone())
            && let Some(d) = crate::sets::descriptor_named(&*self.root, &set).await?
        {
            // head states under another name than the descriptor's would make the set unusable
            return if self.own_names(&d) { Ok(()) } else { Err(self.foreign(&d, &set, now)) };
        }
        for set in crate::sets::list(&*self.root).await?.into_iter().rev() {
            let Some(d) = crate::sets::descriptor_named(&*self.root, &set).await? else { continue };
            if d.target != self.env.name {
                continue;
            }
            if !self.own_names(&d) {
                return Err(self.foreign(&d, &set, now));
            }
            break;
        }
        // The set of the state never began here: another bucket or prefix. Written on, it could not
        // be read (no descriptor, no holders, no beginning), so the target is treated as with a lost
        // state. The keys stay on the volume: back at the old store, the drone finds its set there.
        let Some(st) = &self.state.cur else { return Ok(()) };
        let (set, snapshot, sealed) = (st.set.clone(), st.snapshot.is_some(), st.sealed && st.sealed_heads);
        let key = layout::set_prefix(&set) + layout::DESCRIPTOR;
        if self.root.get(&key).await.with_context(|| format!("descriptor of set {set}"))?.is_some() {
            return Ok(());
        }
        if !snapshot {
            tracing::warn!(target = %self.env.name, set = %set, "the set written so far is not on the target (another bucket or prefix?); it is not written on");
            self.state.cur = None;
            self.state.next = None;
        } else if !sealed {
            // begun again it would hold another point than the one asked for
            let detail = format!(
                "the snapshot set {set} is not on target {} (another bucket or prefix?); nothing is written: take the old store back, or begin a new snapshot under another target name",
                self.env.name
            );
            self.note("backup.snapshot_incomplete", "alarm", detail.clone(), now);
            bail!(detail);
        }
        Ok(())
    }

    /// The alarm for a set under other names, and the error that ends the round.
    fn foreign(&mut self, d: &layout::SetDescriptor, set: &str, now: DateTime<Utc>) -> anyhow::Error {
        let (name, drone, instance) = (self.env.name.clone(), self.env.drone.clone(), self.env.instance.clone());
        self.note(
            "backup.target_foreign",
            "alarm",
            format!(
                "target {name} holds set {set} of drone {} of instance {}, this is drone {drone} of instance {instance}; nothing is written",
                d.drone, d.instance
            ),
            now,
        );
        anyhow::anyhow!("target {name} belongs to drone {} of instance {}", d.drone, d.instance)
    }

    /// Open the sets of the state, or find the drone's own set on the target (a lost state), or
    /// start the first one.
    async fn open(&mut self, now: DateTime<Utc>) -> Result<Option<String>> {
        if self.cur.is_some() {
            return Ok(None);
        }
        let name = self.env.name.clone();
        if let Some(st) = self.state.cur.clone() {
            let Some(k) = self.keys.set_key(&name, &st.set)? else {
                // this round fails and says so; the next one goes on as with a lost state: with the
                // set when `set-key` has brought its key back, with a new set otherwise
                self.state.cur = None;
                self.state.next = None;
                bail!(
                    "the key of set {} of target {name} is not on this instance: take it back with `set-key`, or a new set begins with the next round",
                    st.set
                );
            };
            self.cur = Some(Live::new(st, k, &self.root, &self.env.tap));
            if let Some(nx) = self.state.next.clone() {
                match self.keys.set_key(&name, &nx.set)? {
                    Some(k) => self.next = Some(Live::new(nx, k, &self.root, &self.env.tap)),
                    None => self.state.next = None,
                }
            }
            return Ok(None);
        }
        // a lost state: the descriptors on the target say whose sets they are
        let mut predecessor = None;
        for set in crate::sets::list(&*self.root).await?.into_iter().rev() {
            let d = match crate::sets::descriptor_named(&*self.root, &set).await {
                Ok(Some(d)) => d,
                Ok(None) => continue,
                // whose the target is, is not known yet: a failed read is no answer
                Err(e) if predecessor.is_none() => return Err(e),
                // known: an old set that cannot be read (archived, refused) holds nothing up
                Err(e) => {
                    tracing::warn!(target = %name, set = %set, "an older set is passed over: {e:#}");
                    continue;
                }
            };
            if d.target != name {
                continue;
            }
            if !self.own_names(&d) {
                if predecessor.is_none() {
                    return Err(self.foreign(&d, &set, now));
                }
                continue;
            }
            if d.signing_key == self.env.signer.public_hex()
                && let Some(k) = self.keys.set_key(&name, &set)?
                && d.encrypted == k.encrypted
            {
                let old = self.still_running(&d, now).await?;
                let live = self.take_up(&d, k, now).await?;
                match old {
                    // the state was lost while this set was being built: both go on
                    Some((od, ok)) => {
                        self.cur = Some(self.take_up(&od, ok, now).await?);
                        self.next = Some(live);
                    }
                    None => self.cur = Some(live),
                }
                return Ok(None);
            }
            // the drone's own set, written with a key this instance no longer has: its lost
            // predecessor; never written to again
            if predecessor.is_none() {
                predecessor = Some(set);
            }
        }
        let live = self.begin_set(now, predecessor).await?;
        let set = live.st.set.clone();
        self.cur = Some(live);
        self.save()?;
        Ok(Some(set))
    }

    /// The set `d` was to replace, when it still runs: the drone's own, with its key still on the
    /// volume (the switch removes it) and no successor in its newest head state.
    async fn still_running(&self, d: &layout::SetDescriptor, now: DateTime<Utc>) -> Result<Option<(layout::SetDescriptor, SetKey)>> {
        let Some(p) = &d.predecessor else { return Ok(None) };
        let own = self.env.signer.public_hex();
        // a failed read is no answer: taking the predecessor for gone would leave it without head
        // states, and the unfinished new set would count as the current one
        self.root
            .get(&(layout::set_prefix(p) + layout::DESCRIPTOR))
            .await
            .with_context(|| format!("descriptor of set {p}"))?;
        let Ok(Some(od)) = crate::sets::descriptor_self(&*self.root, p).await else {
            return Ok(None);
        };
        if od.target != d.target || od.drone != d.drone || od.signing_key != own {
            return Ok(None);
        }
        let Some(k) = self.keys.set_key(&self.env.name, p)? else { return Ok(None) };
        if od.encrypted != k.encrypted {
            return Ok(None);
        }
        let sub = Sub::new(self.root.clone(), layout::set_prefix(p));
        let (h, _) = crate::replicate::latest_heads(&sub, p, &[own], now).await?;
        Ok(h.filter(|h| h.body.successor.is_none()).map(|_| (od, k)))
    }

    /// Continue a set of the drone found on the target (a lost state).
    async fn take_up(&self, d: &layout::SetDescriptor, k: SetKey, now: DateTime<Utc>) -> Result<Live> {
        let set = &d.set;
        tracing::info!(target = %self.env.name, set, "continuing the drone's set found on the target");
        let mut st = SetState::new(set, d.created_at, d.generation);
        if let Some(snap) = self.first_heads_snapshot(set, &k, now).await? {
            st.snapshot = Some(snap.0);
            st.sealed = snap.1;
            st.sealed_heads = snap.1;
        }
        // every chain the newest head state names, also of tenants that were purged or left the
        // scope since: the set keeps naming them
        let recovered = self.recover_chains(set, &k, now).await?;
        let mut live = Live::new(st, k, &self.root, &self.env.tap);
        for (t, ch) in recovered {
            live.st.unreconciled.insert(t, ch);
        }
        live.retry_unreconciled().await;
        Ok(live)
    }

    /// Write a new set's holder files and descriptor; its chains begin at seq 1.
    async fn begin_set(&mut self, now: DateTime<Utc>, predecessor: Option<String>) -> Result<Live> {
        let set = layout::new_set_id(now);
        let r = self.begin_set_as(&set, now, predecessor).await;
        if r.is_err() {
            // the set never began: its key does not stay on the volume
            let _ = self.keys.remove(&self.env.name, &set);
        }
        r
    }

    async fn begin_set_as(&mut self, set: &str, now: DateTime<Utc>, predecessor: Option<String>) -> Result<Live> {
        let env = self.env.clone();
        let set = set.to_string();
        let k = SetKey::generate(&set, env.target.encrypt);
        self.keys.save(&env.name, &k)?;
        let sub: Arc<dyn ObjectStore> = Arc::new(Sub::new(self.root.clone(), layout::set_prefix(&set)));
        let mut holders = vec![];
        if k.encrypted {
            let mut seen = std::collections::BTreeSet::new();
            for r in env.target.holder_recipients()? {
                let id = crypto::holder_id(&r);
                if !seen.insert(id.clone()) {
                    continue;
                }
                env.put(&*sub, &layout::holder_key(&id), k.wrap(&r)?, now).await?;
                holders.push(HolderRef { id, recipient: r.to_string() });
            }
        }
        let generation = env.policy.set.generation;
        let d = SetDescriptor {
            v: layout::VERSION,
            set: set.clone(),
            instance: env.instance.clone(),
            drone: env.drone.clone(),
            signing_key: env.signer.public_hex(),
            target: env.name.clone(),
            scope: self.scope(&k),
            encrypted: k.encrypted,
            holders,
            check: if k.encrypted { k.check() } else { String::new() },
            created_at: now,
            predecessor,
            generation,
            beside: self.cur.is_some(),
        };
        env.put(&*sub, layout::DESCRIPTOR, Signed::sign(&env.signer, KIND_SET, &d)?, now).await?;
        tracing::info!(target = %env.name, set, "new set");
        let mut live = Live::new(SetState::new(&set, now, generation), k, &self.root, &self.env.tap);
        live.st.holders = Some(env.target.holders.iter().map(|h| h.trim().to_string()).collect());
        live.heads_due = true;
        Ok(live)
    }

    /// Wrap the current set's data key for another holder (a file of its own each time).
    pub async fn add_holder(&mut self, recipient: &crypto::Recipient, now: DateTime<Utc>) -> Result<String> {
        self.check_target(now).await?;
        self.open(now).await?;
        let live = self.cur.as_mut().context("no set open")?;
        anyhow::ensure!(live.key.encrypted, "set {} is plain: it has no holders", live.st.set);
        let id = crypto::holder_id(recipient);
        self.env.put(&*live.store, &layout::holder_key(&id), live.key.wrap(recipient)?, now).await?;
        if let Some(h) = live.st.holders.as_mut() {
            h.insert(recipient.to_string());
        }
        self.save()?;
        Ok(id)
    }

    /// Get ready for a round: check the target, open the sets.
    async fn prepare(&mut self, now: DateTime<Utc>) -> Result<Option<String>> {
        self.failed = None;
        self.events.clear();
        self.check_target(now).await?;
        let made = self.open(now).await?;
        self.drop_old_keys()?;
        self.add_holders(now).await?;
        self.new_set_due(now).await?;
        Ok(made)
    }

    /// Holders of the target the open sets do not know yet: the data key is wrapped for each
    /// (a holder removed from the target stays in the sets it was in; a new set leaves it out).
    async fn add_holders(&mut self, now: DateTime<Utc>) -> Result<()> {
        let env = self.env.clone();
        // instance targets: by hand only (`holder-add`)
        if crate::keys::tenant_target(&env.name).is_none() {
            return Ok(());
        }
        let mut added = false;
        for which in [false, true] {
            let root = self.root.clone();
            let Some(live) = (if which { self.next.as_mut() } else { self.cur.as_mut() }) else {
                continue;
            };
            if !live.key.encrypted || live.st.sealed {
                continue;
            }
            if live.st.holders.is_none() {
                // a state from before the holders were kept: the descriptor names them
                let d = crate::sets::descriptor_self(&*root, &live.st.set).await?.context("the set's descriptor cannot be read")?;
                live.st.holders = Some(d.holders.iter().map(|h| h.recipient.trim().to_string()).collect());
                added = true;
            }
            for r in &env.target.holders {
                let r = r.trim();
                if live.st.holders.as_ref().is_some_and(|h| h.contains(r)) {
                    continue;
                }
                let rec = crypto::parse_recipient(r)?;
                let id = crypto::holder_id(&rec);
                env.put(&*live.store, &layout::holder_key(&id), live.key.wrap(&rec)?, now).await?;
                tracing::info!(target = %env.name, set = %live.st.set, holder = %id, "holder added to the running set");
                live.st.holders.get_or_insert_with(Default::default).insert(r.to_string());
                added = true;
            }
        }
        if added {
            self.save()?;
        }
        Ok(())
    }

    /// Remove the keys of replaced sets from the instance (idempotent: also after a crash between
    /// the switch and the removal).
    fn drop_old_keys(&mut self) -> Result<()> {
        for o in &self.state.old_sets {
            if self.keys.remove(&self.env.name, &o.set)? {
                tracing::info!(target = %self.env.name, set = %o.set, "key of the replaced set removed from the instance");
            }
        }
        Ok(())
    }

    fn lives(&mut self) -> Vec<&mut Live> {
        self.cur.iter_mut().chain(self.next.iter_mut()).collect()
    }

    /// Read every tenant of the target into every set being written.
    /// `outside`: bytes collected by the drone's other targets; `budget`: the drone's
    /// `buffer_budget`. Above it, the largest collected chains are written at once, also in the
    /// middle of the round.
    async fn collect(&mut self, source: &dyn Source, tenants: &[Tenant], now: DateTime<Utc>, outside: u64, budget: u64) {
        let env = self.env.clone();
        let mine: Vec<&Tenant> = tenants.iter().filter(|t| env.target.takes(&t.id)).collect();
        self.source = mine.iter().map(|t| (t.id.clone(), (*t).clone())).collect();
        for which in [false, true] {
            let other = if which { self.cur.as_ref() } else { self.next.as_ref() }.map_or(0, |l| l.collected_bytes());
            let Some(live) = (if which { self.next.as_mut() } else { self.cur.as_mut() }) else {
                continue;
            };
            if !live.st.unreconciled.is_empty() {
                live.retry_unreconciled().await;
            }
            if live.st.sealed {
                continue;
            }
            // a snapshot drone fixes its point in the first round: every tenant up to its seq now
            if env.snapshot && live.st.snapshot.is_none() {
                // a snapshot of nothing would be sealed at once and look like a finished backup
                if mine.iter().all(|t| t.purged) {
                    live.event(
                        "",
                        "backup.ship_error",
                        "warn",
                        "the kernel lists no tenant for this target: no snapshot is begun; check the BackupScope of the token's account and the target's tenants".into(),
                    );
                    continue;
                }
                live.st.snapshot = Some(mine.iter().map(|t| (t.id.clone(), t.seq)).collect());
                live.heads_due = true;
            }
            let mine: Vec<&Tenant> = match &live.st.snapshot {
                Some(s) => mine.iter().copied().filter(|t| s.contains_key(&t.id)).collect(),
                None => mine.clone(),
            };
            let present: BTreeSet<&str> = mine.iter().map(|t| t.id.as_str()).collect();
            // tenants that fell out of the scope rest
            for (t, ch) in live.st.chains.iter_mut() {
                ch.out_of_scope = !present.contains(t.as_str()) && !ch.closed;
            }
            // the largest lag first
            let mut order: Vec<&Tenant> = mine.clone();
            order.sort_by_key(|t| std::cmp::Reverse(t.seq - live.st.chains.get(&t.id).map_or(0, |c| c.shipped_seq)));
            for t in order {
                match Self::collect_one(live, &env, source, t, now).await {
                    Ok(more) => live.behind |= more,
                    Err(e) => Self::chain_failed(live, &t.id, e),
                }
                while outside + other + live.collected_bytes() > budget {
                    if !live.flush_largest(&env, now).await {
                        break;
                    }
                }
            }
        }
    }

    async fn collect_one(live: &mut Live, env: &Env, source: &dyn Source, t: &Tenant, now: DateTime<Utc>) -> Result<bool, ChainError> {
        let tenant = t.id.as_str();
        let known = live.st.chains.contains_key(tenant);
        if t.purged {
            if !known {
                return Ok(false);
            }
            let ch = live.st.chains.get(tenant).expect("known");
            if ch.closed {
                return Ok(false);
            }
            if !live.reconciled.contains(tenant) {
                live.reconcile(tenant).await?;
            }
            // read entries go at once; the chain closes at its last position
            live.flush(env, tenant, now).await?;
            let ch = live.chain(tenant);
            if ch.shipped_seq < ch.source_seq {
                ch.closed_incomplete = Some((ch.shipped_seq, ch.source_seq));
            }
            ch.closed = true;
            ch.unread_at = None;
            live.heads_due = true;
            return Ok(false);
        }
        if !known {
            let ch = live.chain(tenant);
            ch.life_id = t.life_id.clone();
            ch.created_at = t.created_at.clone();
        }
        live.chain(tenant).row = Some(t.raw.clone());
        if !live.reconciled.contains(tenant)
            && let Err(e) = live.reconcile(tenant).await
        {
            // a chain begun here that the target could not confirm is named nowhere yet
            if !known {
                live.st.chains.remove(tenant);
            }
            return Err(e);
        }
        let ch = live.chain(tenant);
        if ch.closed {
            if ch.rewound.is_none() {
                ch.rewound = Some("a purged tenant came back under the same id".into());
            }
            return Ok(false);
        }
        if ch.rewound.is_some() {
            return Ok(false);
        }
        ch.source_seq = t.seq;
        if ch.life_id.is_none() {
            ch.life_id = t.life_id.clone();
        }
        if ch.created_at.is_none() {
            ch.created_at = t.created_at.clone();
        }
        if let (Some(a), Some(b)) = (&ch.life_id, &t.life_id)
            && a != b
        {
            return Err(ChainError::Rewound(format!("the tenant's life changed ({a} to {b})")));
        }
        if let (Some(a), Some(b)) = (&ch.created_at, &t.created_at)
            && a != b
        {
            return Err(ChainError::Rewound(format!("the tenant was created anew ({a} to {b})")));
        }
        let limit = live.st.snapshot.as_ref().map(|s| s.get(tenant).copied().unwrap_or(0));
        live.read(env, source, t, limit, now).await
    }

    fn chain_failed(live: &mut Live, tenant: &str, e: ChainError) {
        // the next round looks at the target again before it writes
        live.reconciled.remove(tenant);
        match e {
            ChainError::Gap(m) => {
                live.event(tenant, "backup.source_gap", "alarm", format!("nothing written: {m}"));
            }
            ChainError::Rewound(m) => {
                tracing::error!(set = %live.st.set, tenant, "source rewound: {m}");
                live.collected.remove(tenant);
                live.chain(tenant).rewound = Some(m);
                live.heads_due = true;
            }
            ChainError::Incomplete => {
                tracing::warn!(set = %live.st.set, tenant, "an answer ended without its end line; asked again next round");
            }
            ChainError::Unknown => {
                live.chain(tenant).out_of_scope = true;
            }
            ChainError::Source(SourceError::Unreachable(m)) => {
                live.event(tenant, "backup.source_unreachable", "warn", m);
            }
            ChainError::Source(SourceError::Denied(m)) => {
                live.event(tenant, "backup.source_denied", "alarm", format!("the kernel refused the changes ({m}); nothing is written"));
            }
            ChainError::Source(SourceError::Unauthorized(id)) => live.unauthorized = Some(id),
            ChainError::Source(SourceError::NoToken(m)) => tracing::warn!(tenant, "no token yet: {m}"),
            ChainError::Source(e) => live.event(tenant, "backup.ship_error", "warn", format!("{e}")),
            ChainError::Fork(m) => live.event(tenant, "backup.fork", "alarm", m),
            ChainError::Other(e) => live.event(tenant, "backup.ship_error", "warn", format!("{e:#}")),
        }
    }

    /// Write what is due: segments by the flush rule, a closing chain at once.
    async fn write_due(&mut self, now: DateTime<Utc>, force: bool) {
        let env = self.env.clone();
        for live in self.lives() {
            let due: Vec<String> = live
                .collected
                .iter()
                .filter(|(t, c)| {
                    let closing = live.st.chains.get(*t).is_some_and(|ch| ch.closed) || live.st.snapshot.is_some();
                    let oversized = c.sizes.iter().any(|n| *n > env.policy.flush.max_bytes());
                    force || oversized || env.policy.should_flush(c.bytes, c.first_at(), now, closing)
                })
                .map(|(t, _)| t.clone())
                .collect();
            for t in due {
                if let Err(e) = live.flush(&env, &t, now).await {
                    Self::chain_failed(live, &t, ChainError::Other(e));
                }
            }
        }
    }

    /// Send pending contents of every set being written.
    async fn send_contents(&mut self, source: &dyn Source, cache: &mut ContentCache, now: DateTime<Utc>) {
        let env = self.env.clone();
        for live in self.lives() {
            live.send_contents(&env, source, cache, now).await;
        }
    }

    /// Tenant list, head state, alerts, state.
    async fn finish(&mut self, now: DateTime<Utc>, source_known: bool) -> RoundReport {
        let env = self.env.clone();
        let mut rep = RoundReport {
            target: env.name.clone(),
            ..Default::default()
        };
        let trusted = self.trusted_heads.clone();
        let tenants: Vec<Tenant> = self.source.values().cloned().collect();
        let mut alerts: Vec<Alert> = std::mem::take(&mut self.events);
        if self.failed.is_none()
            && source_known
            && let Err(e) = self.switch_if_ready(now).await
        {
            alerts.push(alert("backup.ship_error", "warn", &env.name, None, now, format!("switch to the new set: {e:#}")));
        }
        // a head state of the running set after the new one began says that it still runs; it may
        // be missing after a crash
        if let (Some(c), Some(n)) = (self.cur.as_mut(), &self.next)
            && now >= n.st.created_at
            && c.st.heads_at.is_none_or(|t| t < n.st.created_at)
        {
            c.heads_due = true;
        }
        if self.failed.is_none() {
            for live in self.cur.iter_mut().chain(self.next.iter_mut()) {
                let mut listed = true;
                if source_known && !live.st.sealed {
                    let refs: Vec<&Tenant> = tenants.iter().filter(|t| live.st.snapshot.as_ref().is_none_or(|s| s.contains_key(&t.id))).collect();
                    if let Err(e) = live.write_tenants(&env, &refs, now).await {
                        live.events.push((String::new(), "backup.ship_error", "warn", format!("tenant list: {e:#}")));
                        listed = false;
                    }
                }
                if !live.st.sealed
                    && let Some(snap) = &live.st.snapshot
                    && live.collected.is_empty()
                    && snap.iter().all(|(t, q)| match live.st.chains.get(t) {
                        Some(c) => (c.shipped_seq >= *q || c.resting()) && c.contents.is_empty() && c.unlisted.is_empty() && c.waived.is_empty(),
                        // purged before it was read: nothing of it can come
                        None => *q == 0 || tenants.iter().any(|x| &x.id == t && x.purged),
                    })
                {
                    live.st.sealed = true;
                    live.st.sealed_heads = false;
                    live.heads_due = true;
                    let n = snap.len();
                    if live.st.short_of_snapshot().is_empty() {
                        live.event(
                            "",
                            "backup.snapshot_complete",
                            "info",
                            format!("set {} holds every tenant ({n}) up to the snapshot point; sealed", live.st.set),
                        );
                    }
                }
                if !live.st.sealed {
                    live.renew(&env, now, 1000).await;
                }
                // while catching up, a head state at most every `min(heads_interval, 30 s)`; one
                // as soon as a round ends caught up
                let catching = env.heads_interval.min(Duration::from_secs(30));
                let due = live.heads_due
                    || (live.st.sealed && !live.st.sealed_heads)
                    || (live.st.written && (!live.behind || live.st.heads_at.is_none_or(|t| age(now, t) >= catching)))
                    || live.st.heads_at.is_none_or(|t| age(now, t) >= env.heads_interval);
                // a head state with a snapshot point needs the list that names its tenants
                let nameless = !listed && live.st.snapshot.is_some();
                if due && !nameless && !(live.st.sealed && live.st.sealed_heads) {
                    match live.write_heads(&env, now, None, &trusted).await {
                        Ok(()) => rep.heads = true,
                        Err(e) => {
                            live.events.push((String::new(), "backup.heads_error", "warn", format!("{e:#}")));
                            rep.errors.push(format!("{e:#}"));
                        }
                    }
                }
            }
        }
        for live in self.cur.iter_mut().chain(self.next.iter_mut()) {
            rep.segments += live.segments;
            rep.contents += live.contents;
            // behind counts only with something written: a target that refuses writes is not caught up by reading faster
            rep.behind |= live.behind && live.segments > 0;
            rep.read |= live.read_any;
            rep.pending += live.st.chains.values().map(|c| c.contents.len()).sum::<usize>();
            live.read_any = false;
            live.segments = 0;
            live.contents = 0;
            live.behind = false;
            for (t, id, lvl, detail) in live.events.drain(..) {
                let chain = (!t.is_empty()).then(|| chain_of(&t));
                if lvl != "info" {
                    rep.errors.push(format!("{id}: {detail}"));
                }
                alerts.push(alert(id, lvl, &env.name, chain.as_deref(), now, detail));
            }
            // stands as long as the set does: it will never hold them
            let short = live.st.short_of_snapshot();
            if live.st.sealed && !short.is_empty() {
                let detail = format!(
                    "set {} is sealed, but {} of {} tenants do not reach the snapshot point: {}",
                    live.st.set,
                    short.len(),
                    live.st.snapshot.as_ref().map_or(0, BTreeMap::len),
                    short.iter().take(10).copied().collect::<Vec<_>>().join(", ")
                );
                rep.errors.push(format!("backup.snapshot_incomplete: {detail}"));
                alerts.push(alert("backup.snapshot_incomplete", "alarm", &env.name, None, now, detail));
            }
            // begun and sealed by an earlier version while the kernel listed no tenant
            if live.st.sealed && live.st.snapshot.as_ref().is_some_and(BTreeMap::is_empty) {
                let detail = format!("set {} is sealed but holds no tenant; begin a new snapshot with an unused prefix", live.st.set);
                rep.errors.push(format!("backup.snapshot_incomplete: {detail}"));
                alerts.push(alert("backup.snapshot_incomplete", "alarm", &env.name, None, now, detail));
            }
            for (t, ids) in live.unavailable(env.alerts.alarm, now) {
                let chain = chain_of(&t);
                alerts.push(alert(
                    "backup.content_unavailable",
                    "alarm",
                    &env.name,
                    Some(&chain),
                    now,
                    format!("contents missing in the source without a redaction or purge: objects {ids}"),
                ));
            }
            for (t, ch) in &live.st.chains {
                let chain = chain_of(t);
                if let Some((seq, d)) = ch.unreadable.first_key_value() {
                    let detail = format!("{} rows cannot be read, the first at seq {seq}: {d}; complete stays below it", ch.unreadable.len());
                    rep.errors.push(format!("backup.ship_error: {detail}"));
                    alerts.push(alert("backup.ship_error", "alarm", &env.name, Some(&chain), now, detail));
                }
                if let Some(m) = &ch.rewound {
                    alerts.push(alert(
                        "backup.source_rewound",
                        "alarm",
                        &env.name,
                        Some(&chain),
                        now,
                        format!("nothing more is written to this chain: {m}"),
                    ));
                } else if ch.out_of_scope {
                    alerts.push(alert(
                        "backup.tenant_out_of_scope",
                        "warn",
                        &env.name,
                        Some(&chain),
                        now,
                        "the tenant is no longer in the drone's scope; its chain rests",
                    ));
                } else if let Some((a, b)) = ch.closed_incomplete {
                    alerts.push(alert(
                        "backup.tenant_closed_incomplete",
                        "warn",
                        &env.name,
                        Some(&chain),
                        now,
                        format!("the purged tenant's chain ends at {a}, the source had reached {b}"),
                    ));
                }
            }
        }
        if source_known {
            alerts.extend(self.lag_alerts(now));
        }
        if let Some(f) = &self.failed {
            rep.errors.push(f.clone());
        }
        // one per id and chain
        let mut seen = BTreeSet::new();
        alerts.retain(|a| seen.insert(crate::alerts::key(a)));
        self.alerter.sync(&mut self.state.alerts, &env.name, alerts, &mut self.state.outbox, now).await;
        rep.set = self.cur.as_ref().map(|l| l.st.set.clone());
        if let Err(e) = self.save() {
            rep.errors.push(format!("state: {e:#}"));
        }
        rep
    }

    fn lag_alerts(&self, now: DateTime<Utc>) -> Vec<Alert> {
        let mut out = vec![];
        let Some(live) = self.cur.as_ref() else { return out };
        for (t, ch) in &live.st.chains {
            if ch.resting() || ch.out_of_scope {
                continue;
            }
            let mut oldest = live.lag(t, ch);
            // read nothing in this round although the source has more: since the source's time
            if oldest.is_none()
                && ch.shipped_seq < ch.source_seq
                && !live.collected.contains_key(t)
                && let Some(src) = self.source.get(t)
            {
                oldest = src.last_seq_at;
            }
            if let Some(o) = oldest
                && let Some((id, lvl)) = level(age(now, o), &self.env.alerts)
            {
                let chain = chain_of(t);
                out.push(alert(
                    id,
                    lvl,
                    &self.env.name,
                    Some(&chain),
                    now,
                    format!("{chain}: oldest transaction not complete on {} is {}s old", self.env.name, age(now, o).as_secs()),
                ));
            }
        }
        out
    }

    /// Raise the lag alerts of what was read before writing (so a late start shows up even when
    /// the round catches up at once).
    async fn sync_lag(&mut self, now: DateTime<Utc>) {
        let lag = self.lag_alerts(now);
        if lag.is_empty() {
            return;
        }
        let mut keep: Vec<Alert> = self.state.alerts.values().filter(|a| a.target == self.env.name).cloned().collect();
        keep.extend(lag);
        let mut seen = BTreeSet::new();
        keep.retain(|a| seen.insert(crate::alerts::key(a)));
        let name = self.env.name.clone();
        self.alerter.sync(&mut self.state.alerts, &name, keep, &mut self.state.outbox, now).await;
    }

    /// The source cannot be read in this round: only head states (the dead man's switch), and
    /// the alert.
    async fn idle(&mut self, now: DateTime<Utc>, alert_: Option<Alert>) -> RoundReport {
        if let Some(a) = alert_ {
            self.events.push(a);
        }
        self.finish(now, false).await
    }

    /// Start a new set beside the current one; it is built from seq 0 and takes over once it
    /// has reached the current one. `force`: also when the current set is not complete, and
    /// switch as soon as the new set has a head state (also a set being built already, which
    /// could not take over by itself).
    pub async fn plan_new_set(&mut self, force: bool, now: DateTime<Utc>) -> Result<()> {
        if let Some(n) = self.next.as_mut() {
            anyhow::ensure!(force, "a new set is being built already; use --force to let it take over as it is");
            n.st.force_switch = true;
            return self.save();
        }
        anyhow::ensure!(!self.env.snapshot, "a snapshot drone writes one set only");
        anyhow::ensure!(self.cur.is_some(), "no set open");
        if self.incomplete() && !force {
            bail!("the current set of target {} is not complete; use --force to replace it anyway", self.env.name);
        }
        self.start_next(force, now).await
    }

    /// The chains of the newest valid head state of a set, with the tenant row the set's tenant
    /// list holds for each (a lost state).
    async fn recover_chains(&self, set: &str, k: &SetKey, now: DateTime<Utc>) -> Result<Vec<(String, ChainState)>> {
        let store = Sub::new(self.root.clone(), layout::set_prefix(set));
        let trusted = vec![self.env.signer.public_hex()];
        let (Some(h), _) = crate::replicate::latest_heads(&store, set, &trusted, now).await? else {
            return Ok(vec![]);
        };
        let Some(t) = &h.body.tenants else { return Ok(vec![]) };
        let data = store.get(&t.key).await?.context("tenant list missing")?;
        let plain = open_record(k, t, &data, &layout::tenants_context(&t.key))?;
        let list: TenantList = serde_json::from_slice(&plain)?;
        let mut out = vec![];
        for row in list.tenants {
            let Some(id) = row["id"].as_str().map(String::from) else { continue };
            let p = k.pseudonym(&chain_of(&id));
            let Some(hc) = h.body.chains.iter().find(|c| c.chain == p) else { continue };
            let mut ch = ChainState::new(p);
            ch.closed = hc.closed;
            ch.source_seq = hc.source_seq;
            ch.life_id = row["lifeId"].as_str().map(String::from);
            ch.created_at = row["createdAt"].as_str().map(String::from);
            ch.row = Some(row);
            out.push((id, ch));
        }
        Ok(out)
    }

    /// The snapshot point (by tenant) and the seal of a set of this drone, from its head states
    /// on the target (`mode = "snapshot"` after a lost state).
    async fn first_heads_snapshot(&self, set: &str, k: &SetKey, now: DateTime<Utc>) -> Result<Option<(BTreeMap<String, i64>, bool)>> {
        if !self.env.snapshot {
            return Ok(None);
        }
        let store = Sub::new(self.root.clone(), layout::set_prefix(set));
        let trusted = vec![self.env.signer.public_hex()];
        let keys = store.list("heads/", None).await?;
        if keys.is_empty() {
            return Ok(None);
        }
        // the point stands from the first round that read the tenant list, and every head state
        // after it carries it; those before (the kernel away, no tenant in the scope yet) do not
        let (latest, invalid) = crate::replicate::latest_heads(&store, set, &trusted, now).await?;
        let latest = latest
            .with_context(|| format!("set {set}: no valid head state to take the snapshot point from: {}", invalid.join("; ")))?
            .body;
        let Some(snap) = &latest.snapshot else { return Ok(None) };
        // pseudonyms back to tenants: the tenant lists name them; the newest first, then those of
        // the head states from the first on (a tenant may have left the scope since)
        let mut out = BTreeMap::new();
        let mut read = BTreeSet::new();
        let mut lists: Vec<ObjRef> = latest.tenants.iter().cloned().collect();
        let mut older = keys.iter();
        while out.len() < snap.len() {
            let Some(t) = lists.pop() else {
                let Some(key) = older.next() else { break };
                let bytes = store.get(key).await?.with_context(|| format!("{key} listed but not found"))?;
                let body: HeadsBody = Signed::open(&bytes, KIND_HEADS, &trusted)
                    .and_then(|b| Ok(serde_json::from_slice(&b)?))
                    .with_context(|| key.clone())?;
                lists.extend(body.tenants);
                continue;
            };
            if !read.insert(t.key.clone()) {
                continue;
            }
            let data = store.get(&t.key).await?.context("tenant list missing")?;
            let plain = open_record(k, &t, &data, &layout::tenants_context(&t.key))?;
            let list: TenantList = serde_json::from_slice(&plain)?;
            for row in list.tenants {
                if let Some(id) = row["id"].as_str()
                    && let Some(q) = snap.get(&k.pseudonym(&chain_of(id)))
                {
                    out.insert(id.to_string(), *q);
                }
            }
        }
        // a smaller point would be sealed as if it held every tenant
        anyhow::ensure!(
            out.len() == snap.len(),
            "set {set}: its tenant lists name {} of the {} tenants of the snapshot; begin a new snapshot with an unused prefix",
            out.len(),
            snap.len()
        );
        let sealed = latest.sealed;
        Ok(Some((out, sealed)))
    }

    /// Whether the current set lacks something the source had: entries not read or not written,
    /// contents not sent.
    fn incomplete(&self) -> bool {
        let Some(cur) = &self.cur else { return false };
        cur.st
            .chains
            .values()
            .any(|c| !c.resting() && !c.out_of_scope && (c.complete_seq() < c.source_seq || !c.contents.is_empty()))
            || !cur.collected.is_empty()
    }

    /// A new set is due by the target's policy: a higher generation, the age of the set, a
    /// rewound source.
    async fn new_set_due(&mut self, now: DateTime<Utc>) -> Result<()> {
        if self.next.is_some() || self.env.snapshot {
            return Ok(());
        }
        let Some(cur) = &self.cur else { return Ok(()) };
        // a tenant target begins at most one new set a day by its policy: its objects are the
        // tenant's, and every new set reads the tenant from 0
        if crate::keys::tenant_target(&self.env.name).is_some() && age(now, cur.st.created_at) < TENANT_SET_EVERY {
            return Ok(());
        }
        let p = &self.env.policy.set;
        let why = if p.generation > cur.st.generation {
            Some(format!("generation {} (set has {})", p.generation, cur.st.generation))
        } else if p.max_age.is_some_and(|a| age(now, cur.st.created_at) >= a) {
            Some("the set reached max_age".to_string())
        } else if p.on_rewind == crate::config::OnRewind::NewSet && cur.st.chains.values().any(|c| c.rewound.is_some()) {
            Some("a chain was rewound (on_rewind = new-set)".to_string())
        } else {
            None
        };
        if let Some(why) = why {
            tracing::info!(target = %self.env.name, "new set: {why}");
            self.start_next(false, now).await?;
        }
        Ok(())
    }

    async fn start_next(&mut self, force: bool, now: DateTime<Utc>) -> Result<()> {
        let pred = self.cur.as_ref().map(|l| l.st.set.clone());
        let mut live = self.begin_set(now, pred).await?;
        live.st.force_switch = force;
        self.next = Some(live);
        // a head state of the current set at the time the new one began: it still runs
        if let Some(c) = self.cur.as_mut() {
            c.heads_due = true;
        }
        self.save()
    }

    /// The new set takes over once it holds every chain of the current one as far (and
    /// complete), or at once after its first head state with `--force`: the last head state of
    /// the old set names its successor, then the old key leaves the instance.
    async fn switch_if_ready(&mut self, now: DateTime<Utc>) -> Result<bool> {
        let (Some(cur), Some(next)) = (&self.cur, &self.next) else { return Ok(false) };
        if next.st.heads_at.is_none() {
            return Ok(false);
        }
        let caught_up = cur.st.chains.iter().filter(|(_, c)| !c.resting() && !c.out_of_scope).all(|(t, c)| {
            next.st.chains.get(t).is_some_and(|n| {
                n.shipped_seq >= c.shipped_seq
                        && n.contents.is_empty()
                        && n.rewound.is_none()
                        // a row the running set could not read either is no reason to wait
                        && n.unreadable.keys().all(|s| c.unreadable.contains_key(s))
            }) && !next.collected.contains_key(t)
        });
        // every chain out of the scope compares nothing: a broken scope is no reason to switch
        let blind = !cur.st.chains.is_empty() && cur.st.chains.values().all(|c| c.out_of_scope);
        if (!caught_up || blind) && !next.st.force_switch {
            return Ok(false);
        }
        let env = self.env.clone();
        let trusted = self.trusted_heads.clone();
        let succ = next.st.set.clone();
        let cur = self.cur.as_mut().expect("present");
        cur.write_heads(&env, now, Some(succ.clone()), &trusted).await?;
        let old = self.cur.take().expect("present");
        let mut new = self.next.take().expect("present");
        new.st.force_switch = false;
        new.heads_due = true;
        tracing::info!(target = %env.name, old = %old.st.set, new = %succ, "the new set took over");
        self.state.old_sets.push(OldSet {
            set: old.st.set.clone(),
            replaced_at: now,
            retired: false,
        });
        self.cur = Some(new);
        self.save()?;
        self.drop_old_keys()?;
        Ok(true)
    }

    /// A tenant target of a change stream that names another store than its sets were written to
    /// (the tenant changed address or bucket, and the operator's entry followed): its sets are
    /// not there; a new set begins in the new store, the old one stays where it is and its key
    /// leaves the volume. Only in the drone, only for tenant targets: for an instance target
    /// `check_names` looks whether its set is in the store.
    pub fn follow_store(&mut self) {
        if crate::keys::tenant_target(&self.env.name).is_none() {
            return;
        }
        let t = &self.env.target;
        let store_id = format!(
            "{}|{}|{}",
            t.s3.endpoint.trim_end_matches('/').to_ascii_lowercase(),
            t.s3.bucket,
            t.s3.prefix.trim_matches('/')
        );
        if self.state.store.as_deref().is_some_and(|s| s != store_id) {
            tracing::warn!(target = %self.env.name, "the target names another store than its sets were written to; a new set begins there");
            for set in self.state.cur.iter().chain(self.state.next.iter()).map(|x| x.set.clone()).collect::<Vec<_>>() {
                let _ = self.keys.remove(&self.env.name, &set);
            }
            self.state = crate::state::TargetState::default();
        }
        self.state.store = Some(store_id);
    }

    /// The target is no longer wanted (its object was deleted): what was read goes, and a last
    /// head state; nothing is written after it. The set stays on the target.
    pub async fn finish_last(&mut self, now: DateTime<Utc>) {
        if self.cur.is_none() {
            return;
        }
        self.write_due(now, true).await;
        let env = self.env.clone();
        let trusted = self.trusted_heads.clone();
        if let Some(cur) = self.cur.as_mut()
            && let Err(e) = cur.write_heads(&env, now, None, &trusted).await
        {
            tracing::warn!(target = %env.name, "the last head state could not be written: {e:#}");
        } else {
            tracing::info!(target = %env.name, "last head state written; the target is no longer written to");
        }
        if let Err(e) = self.save() {
            tracing::warn!(target = %env.name, "state: {e:#}");
        }
    }

    /// The tenants of this round's tenant list the target takes: highest seq, its time, name.
    pub fn source_tenants(&self) -> &BTreeMap<String, Tenant> {
        &self.source
    }

    /// The target failed in this round (store not reachable or refused).
    pub fn failure(&self) -> Option<&str> {
        self.failed.as_deref()
    }

    pub fn current_set(&self) -> Option<&SetKey> {
        self.cur.as_ref().map(|l| &l.key)
    }

    pub fn old_sets(&self) -> &[OldSet] {
        &self.state.old_sets
    }
}

/// The drone: one source, its targets.
pub struct Drone {
    pub source: Arc<dyn Source>,
    pub shippers: Vec<Shipper>,
    pub alerts: Alerts,
    pub buffer_budget: u64,
    pub downloads: usize,
    pub part_size: u64,
    /// Since when the kernel cannot be reached.
    pub unreachable_since: Option<DateTime<Utc>>,
    /// Why the last round did not get the tenant list. The alert for it may come later (an
    /// unreachable kernel) or never (no token yet).
    pub unread: Option<String>,
    /// The tenant list of the last round, when it could be read.
    pub last_tenants: Option<Vec<Tenant>>,
}

impl Drone {
    pub fn new(cfg: &Config, source: Arc<dyn Source>, stores: &dyn Fn(&str) -> Result<Arc<dyn ObjectStore>>) -> Result<Drone> {
        let keys = Arc::new(Keys::open(&cfg.keys_dir)?);
        let signer = Arc::new(SigningKey::read(&cfg.signing_key_file)?);
        let mut shippers = cfg
            .shipping_targets()
            .map(|t| Shipper::new(cfg, t, stores(&t.name)?, keys.clone(), signer.clone()))
            .collect::<Result<Vec<_>>>()?;
        for s in &mut shippers {
            s.follow_store();
        }
        Ok(Drone {
            source,
            shippers,
            alerts: cfg.alerts.clone(),
            buffer_budget: cfg.buffer_budget,
            downloads: cfg.downloads,
            part_size: cfg.part_size,
            unreachable_since: None,
            unread: None,
            last_tenants: None,
        })
    }

    pub fn shipper(&mut self, name: &str) -> Option<&mut Shipper> {
        self.shippers.iter_mut().find(|s| s.env.name == name)
    }

    /// One round. Errors only for what ends the drone: the kernel refuses its token.
    pub async fn round(&mut self, now: DateTime<Utc>) -> Result<Vec<RoundReport>> {
        // the list of an earlier round is no measure of the streams any more
        self.last_tenants = None;
        self.unread = None;
        // a sealed snapshot neither writes nor asks the kernel anything
        if !self.shippers.is_empty() && self.shippers.iter().all(|s| s.cur.as_ref().is_some_and(|l| l.st.sealed)) {
            let mut out = vec![];
            for s in &mut self.shippers {
                out.push(s.idle(now, None).await);
            }
            return Ok(out);
        }
        let tenants = match self.source.tenants().await {
            Ok(t) => {
                self.unreachable_since = None;
                self.last_tenants = Some(t.clone());
                t
            }
            Err(e @ SourceError::Unauthorized(_)) => return Err(anyhow::Error::new(e)),
            Err(e) => {
                let a = match &e {
                    SourceError::Denied(m) => Some(("backup.source_denied", "alarm", format!("the kernel refused the tenant list ({m}); nothing is written"))),
                    SourceError::Unreachable(m) => {
                        let since = *self.unreachable_since.get_or_insert(now);
                        let d = age(now, since);
                        let lvl = if d >= self.alerts.alarm {
                            Some("alarm")
                        } else if d >= self.alerts.warn {
                            Some("warn")
                        } else {
                            None
                        };
                        lvl.map(|l| ("backup.source_unreachable", l, format!("the kernel is not reachable since {}s: {m}", d.as_secs())))
                    }
                    SourceError::NoToken(m) => {
                        tracing::warn!("no token yet: {m}");
                        None
                    }
                    e => Some(("backup.ship_error", "warn", format!("tenant list: {e}"))),
                };
                self.unread = Some(e.to_string());
                let denied = matches!(e, SourceError::Denied(_));
                let mut out = vec![];
                for s in &mut self.shippers {
                    let a = a.as_ref().map(|(id, l, d)| alert(id, l, &s.env.name, None, now, d.clone()));
                    if denied {
                        // nothing is written, not even a head state
                        s.failed = Some("source denied".into());
                    } else if let Err(e) = s.prepare(now).await {
                        s.failed = Some(format!("{e:#}"));
                    }
                    out.push(s.idle(now, a).await);
                }
                return Ok(out);
            }
        };
        let mut made = BTreeMap::new();
        for s in &mut self.shippers {
            match s.prepare(now).await {
                Ok(m) => {
                    if let Some(m) = m {
                        made.insert(s.env.name.clone(), m);
                    }
                }
                Err(e) => {
                    let msg = format!("{e:#}");
                    tracing::error!(target = %s.env.name, "{msg}");
                    s.events.push(alert("backup.ship_error", "warn", &s.env.name, None, now, msg.clone()));
                    s.failed = Some(msg);
                }
            }
        }
        for i in 0..self.shippers.len() {
            if self.shippers[i].failed.is_some() {
                continue;
            }
            let outside: u64 = self
                .shippers
                .iter()
                .enumerate()
                .filter(|(j, _)| *j != i)
                .flat_map(|(_, s)| s.cur.iter().chain(s.next.iter()))
                .map(|l| l.collected_bytes())
                .sum();
            let s = &mut self.shippers[i];
            s.collect(&*self.source, &tenants, now, outside, self.buffer_budget).await;
            s.sync_lag(now).await;
        }
        self.keep_budget(now).await;
        // contents fetched once for several targets: at most what the downloads may hold
        let mut cache = ContentCache::new(self.downloads as u64 * self.part_size);
        for s in self.shippers.iter_mut().filter(|s| s.failed.is_none()) {
            s.write_due(now, false).await;
            s.send_contents(&*self.source, &mut cache, now).await;
        }
        drop(cache);
        let mut unauthorized = None;
        for l in self.shippers.iter_mut().flat_map(|s| s.cur.iter_mut().chain(s.next.iter_mut())) {
            if let Some(id) = l.unauthorized.take() {
                unauthorized = Some(id);
            }
        }
        let mut out = vec![];
        for s in &mut self.shippers {
            if s.failed.is_some() {
                s.source = tenants.iter().filter(|t| s.env.target.takes(&t.id)).map(|t| (t.id.clone(), t.clone())).collect();
            }
            let mut r = s.finish(now, true).await;
            r.new_set = made.remove(&s.env.name);
            out.push(r);
        }
        if let Some(id) = unauthorized {
            // what was written is saved; the drone waits for a new token or ends
            return Err(anyhow::Error::new(SourceError::Unauthorized(id)));
        }
        Ok(out)
    }

    /// What the targets read since the last call, for discovery of tenant targets.
    pub fn take_reads(&mut self) -> Vec<crate::tenant_targets::TapRead> {
        let mut out = vec![];
        for s in &self.shippers {
            out.append(&mut s.env.tap.lock().unwrap_or_else(|e| e.into_inner()).reads);
        }
        out
    }

    /// The ids of the objects discovery knows, per tenant: the reads keep deletions of these.
    /// `None`: there is no discovery, the reads keep nothing for it.
    pub fn set_known(&mut self, known: Option<&BTreeMap<String, std::collections::BTreeSet<String>>>) {
        for s in &self.shippers {
            let mut t = s.env.tap.lock().unwrap_or_else(|e| e.into_inner());
            t.on = known.is_some();
            t.known = known.cloned().unwrap_or_default();
            if !t.on {
                t.reads.clear();
            }
        }
    }

    /// Take the shippers of these targets out of the drone.
    pub fn take_shippers(&mut self, names: &std::collections::BTreeSet<String>) -> Vec<Shipper> {
        let (out, keep): (Vec<Shipper>, Vec<Shipper>) = std::mem::take(&mut self.shippers).into_iter().partition(|s| names.contains(s.name()));
        self.shippers = keep;
        out
    }

    /// `new-set`: begin a new set on a target (see [`Shipper::plan_new_set`]).
    pub async fn plan_new_set(&mut self, target: &str, force: bool, now: DateTime<Utc>) -> Result<()> {
        let s = self.shipper(target).with_context(|| format!("no target {target} the drone writes to"))?;
        s.prepare(now).await?;
        s.plan_new_set(force, now).await
    }

    /// Bytes collected and not yet written, over all targets and sets.
    pub fn collected_bytes(&self) -> u64 {
        self.shippers.iter().flat_map(|s| s.cur.iter().chain(s.next.iter())).map(|l| l.collected_bytes()).sum()
    }

    /// Above the global budget the largest collected chains are written at once.
    async fn keep_budget(&mut self, now: DateTime<Utc>) {
        while self.collected_bytes() > self.buffer_budget {
            let mut best: Option<(u64, usize, bool, String)> = None;
            for (i, s) in self.shippers.iter().enumerate() {
                for (nx, l) in s.cur.iter().map(|l| (false, l)).chain(s.next.iter().map(|l| (true, l))) {
                    for (t, c) in &l.collected {
                        if best.as_ref().is_none_or(|b| c.bytes > b.0) {
                            best = Some((c.bytes, i, nx, t.clone()));
                        }
                    }
                }
            }
            let Some((_, i, nx, t)) = best else { break };
            let s = &mut self.shippers[i];
            let env = s.env.clone();
            let live = if nx { s.next.as_mut() } else { s.cur.as_mut() }.expect("found");
            tracing::info!(target = %env.name, tenant = %t, "buffer budget reached: writing the largest chain early");
            if let Err(e) = live.flush(&env, &t, now).await {
                Shipper::chain_failed(live, &t, ChainError::Other(e));
                live.collected.remove(&t);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Lines as the kernel writes them (from its documentation and its tests).
    #[test]
    fn run_pauses_unless_a_round_made_progress() {
        let poll = Duration::from_secs(10);
        let r = |behind: bool, read: bool, errors: usize| RoundReport {
            behind,
            read,
            errors: vec!["x".into(); errors],
            ..Default::default()
        };
        let mut n = 0;
        assert_eq!(next_pause(&[r(false, false, 0)], poll, &mut n), poll);
        assert_eq!(next_pause(&[r(true, true, 0)], poll, &mut n), CATCH_UP_PAUSE);
        assert_eq!(
            next_pause(&[r(true, true, 1), r(false, false, 0)], poll, &mut n),
            CATCH_UP_PAUSE,
            "errors of one chain do not stop the others"
        );
        assert_eq!(next_pause(&[], poll, &mut n), poll);
        // read, nothing written, an error: the pause doubles, and ends with the first write
        let stalled: Vec<Duration> = (0..8).map(|_| next_pause(&[r(false, true, 1)], poll, &mut n)).collect();
        assert_eq!(stalled[..4], [poll, poll * 2, poll * 4, poll * 8]);
        assert_eq!(*stalled.last().unwrap(), STALLED_PAUSE_MAX);
        assert_eq!(next_pause(&[r(true, true, 0)], poll, &mut n), CATCH_UP_PAUSE);
        assert_eq!(next_pause(&[r(false, true, 1)], poll, &mut n), poll);
    }

    #[test]
    fn effects_of_kernel_rows() {
        let content = r#"{"seq":7,"table":"content","op":"opened","row":{"objectId":"0b8f","sha256":"ab12","mediaType":"text/plain","size":19,"filename":"a.txt","validFrom":1042,"validTo":null},"download":"/v1/objects/0b8f/content?at=1042&tenant=7e5a"}"#;
        assert_eq!(
            effect_of(content),
            Some(Effect::Content {
                object: "0b8f".into(),
                sha256: "ab12".into(),
                size: 19,
                link: "/v1/objects/0b8f/content?at=1042&tenant=7e5a".into()
            })
        );
        let closed = r#"{"seq":7,"table":"content","op":"closed","row":{"objectId":"0b8f","validFrom":1017}}"#;
        assert_eq!(effect_of(closed), None);
        let purged = r#"{"seq":9,"table":"purge_log","op":"purged","row":{"id":3,"at":"2026-12-07T12:00:00+00:00","kind":"object","target":"0b8f","who":"op","summary":{"tenant":"acme","ids":["0b8f","11aa"],"rows":{}},"txn":1077}}"#;
        assert_eq!(
            effect_of(purged),
            Some(Effect::Purged {
                objects: vec!["0b8f".into(), "11aa".into()]
            })
        );
        // a redaction names its replacement content without a link
        let redacted = r#"{"seq":9,"table":"purge_log","op":"redacted","row":{"id":4,"at":"2026-12-07T12:00:00+00:00","kind":"redact","target":"0b8f","who":"op","summary":{"values":{"t_f_file":{"title":"xxx"},"content":{"sha256":"cd34","size":7,"mediaType":"text/plain","filename":"a.txt"}},"texts":{},"reason":"court order","frozen":[]},"txn":1078}}"#;
        assert_eq!(
            effect_of(redacted),
            Some(Effect::Redacted {
                object: "0b8f".into(),
                replacement: Some(("cd34".into(), 7, None))
            })
        );
        let values_only = r#"{"seq":9,"table":"purge_log","op":"redacted","row":{"kind":"redact","target":"0b8f","summary":{"values":{"t_f_file":{"title":"xxx"}}},"txn":1078}}"#;
        assert_eq!(
            effect_of(values_only),
            Some(Effect::Redacted {
                object: "0b8f".into(),
                replacement: None
            })
        );
        let state = r#"{"seq":7,"table":"module_version","op":"state","row":{"name":"f","version":"1.2.0","txn":1042}}"#;
        assert_eq!(effect_of(state), None);
    }
}
