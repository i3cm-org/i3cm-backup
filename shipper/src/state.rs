//! What the shipper remembers per target, on the volume. It is a cache: lost, it is rebuilt from
//! the target (manifests, segments, head states) as long as the set's data key is still there.
//!
//! Files are named after a hash of the target's name (`state/t-<h>.json`,
//! `state/links-<h>.ndjson`); `state/targets.json` maps the hashes back to names.

use crate::journal::Anchor;
use crate::layout::{BlobRef, ObjRef};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

pub fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let dir = path.parent().context("path without parent")?;
    std::fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(".{}.tmp", path.file_name().and_then(|f| f.to_str()).unwrap_or("x")));
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// A content a shipped entry refers to that is not on the target yet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PendingContent {
    pub object: String,
    pub sha256: String,
    pub size: u64,
    pub link: String,
    /// The entry that refers to it, and its commit time.
    pub seq: i64,
    pub at: DateTime<Utc>,
    /// Since when the source does not have it (gone, or other bytes).
    #[serde(default)]
    pub missing_since: Option<DateTime<Utc>>,
    /// The kernel said `content.lost`: it will not come.
    #[serde(default)]
    pub lost: bool,
    /// Not before this time again (`content.not_restored`).
    #[serde(default)]
    pub retry_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChainState {
    pub pseudonym: String,
    /// Last seq written to the target in a segment (0: none).
    pub shipped_seq: i64,
    /// Hash of that entry (`ZERO` before the first).
    pub shipped_hash: String,
    /// Head of the transaction at `shipped_seq`.
    #[serde(default)]
    pub anchor: Option<Anchor>,
    /// Hash of the last manifest's bytes, and its key.
    pub last_manifest: String,
    #[serde(default)]
    pub last_manifest_key: Option<String>,
    /// Number of manifests of contents sent late at the current position (part of their key).
    #[serde(default)]
    pub late_n: u32,
    /// Complete seq as far as the manifests list the contents.
    #[serde(default)]
    pub listed_complete: i64,
    /// Contents still to send, in the order of their entries.
    #[serde(default)]
    pub contents: Vec<PendingContent>,
    /// Contents written since the last manifest (listed in the next one), by name.
    #[serde(default)]
    pub unlisted: BTreeMap<String, BlobRef>,
    /// Contents waived since the last manifest, by name.
    #[serde(default)]
    pub waived: BTreeSet<String>,
    /// Commit time of the first entry of each segment, by the segment's last seq (lag of replicas).
    #[serde(default)]
    pub seg_times: BTreeMap<i64, DateTime<Utc>>,
    /// `lifeId` and `createdAt` of the tenant when the chain began.
    #[serde(default)]
    pub life_id: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    /// Highest seq the tenants route named.
    #[serde(default)]
    pub source_seq: i64,
    /// Commit time of the oldest transaction not yet read, where known (lag).
    #[serde(default)]
    pub unread_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub closed: bool,
    /// The chain ended below the highest seq seen: (position, highest seq).
    #[serde(default)]
    pub closed_incomplete: Option<(i64, i64)>,
    /// Why nothing more is written to this chain (a source rolled back or numbered anew).
    #[serde(default)]
    pub rewound: Option<String>,
    #[serde(default)]
    pub out_of_scope: bool,
    /// The highest seq written to the target of a transaction that changed anything but records
    /// of runs (`backup:Run`): what a record of a run counts as progress (0: none yet).
    #[serde(default)]
    pub foreign_seq: i64,
    /// Entries "redacted" and "purged" in this set.
    #[serde(default)]
    pub redacted: u64,
    #[serde(default)]
    pub purged: u64,
    /// The tenant's row as the tenants route last gave it before the tenant was purged or left
    /// the scope: the set's tenant list keeps naming the chain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub row: Option<serde_json::Value>,
    /// Content rows that could not be read, by seq: `complete` stays below the first.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unreadable: BTreeMap<i64, String>,
}

impl ChainState {
    pub fn new(pseudonym: String) -> ChainState {
        ChainState {
            pseudonym,
            shipped_seq: 0,
            shipped_hash: crate::journal::ZERO.into(),
            anchor: None,
            last_manifest: crate::layout::ZERO.into(),
            last_manifest_key: None,
            late_n: 0,
            listed_complete: 0,
            contents: vec![],
            unlisted: BTreeMap::new(),
            waived: BTreeSet::new(),
            seg_times: BTreeMap::new(),
            life_id: None,
            created_at: None,
            source_seq: 0,
            unread_at: None,
            closed: false,
            closed_incomplete: None,
            rewound: None,
            out_of_scope: false,
            foreign_seq: 0,
            redacted: 0,
            purged: 0,
            row: None,
            unreadable: BTreeMap::new(),
        }
    }

    /// Last seq up to which entries and all their contents are on the target.
    pub fn complete_seq(&self) -> i64 {
        let first = self.contents.iter().map(|c| c.seq).chain(self.unreadable.keys().copied()).min();
        match first {
            Some(s) => (s - 1).min(self.shipped_seq),
            None => self.shipped_seq,
        }
    }

    /// Commit time of the oldest content not yet on the target.
    pub fn oldest_content(&self) -> Option<DateTime<Utc>> {
        self.contents.iter().map(|c| c.at).min()
    }

    /// Commit time of the oldest entry after `complete` that a segment shipped, if remembered.
    pub fn time_after(&self, complete: i64) -> Option<DateTime<Utc>> {
        self.seg_times.range(complete + 1..).next().map(|(_, t)| *t)
    }

    /// A chain that takes no more entries in this set.
    pub fn resting(&self) -> bool {
        self.closed || self.rewound.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alert {
    pub id: String,
    pub level: String,
    pub target: String,
    pub chain: Option<String>,
    pub since: DateTime<Utc>,
    pub detail: String,
}

/// A set this target wrote before the current one.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OldSet {
    pub set: String,
    pub replaced_at: DateTime<Utc>,
    #[serde(default)]
    pub retired: bool,
}

/// What the shipper remembers of one set it writes.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SetState {
    pub set: String,
    pub created_at: DateTime<Utc>,
    /// `policy.set.generation` the set was started under.
    #[serde(default)]
    pub generation: u64,
    /// By tenant id.
    pub chains: BTreeMap<String, ChainState>,
    #[serde(default)]
    pub heads_n: u64,
    #[serde(default)]
    pub heads_prev: Option<String>,
    #[serde(default)]
    pub heads_at: Option<DateTime<Utc>>,
    /// Hash of the tenant rows (without what moves) of the newest tenant list, and its record.
    #[serde(default)]
    pub tenants_hash: Option<String>,
    #[serde(default)]
    pub tenants_obj: Option<ObjRef>,
    /// Snapshot point per tenant (`mode = "snapshot"`).
    #[serde(default)]
    pub snapshot: Option<BTreeMap<String, i64>>,
    #[serde(default)]
    pub sealed: bool,
    /// Chains taken back from the target after a lost state whose manifests could not be read
    /// yet: named in no head state until they are (tried again every round).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub unreconciled: BTreeMap<String, ChainState>,
    /// The head state that says `sealed` is on the target.
    #[serde(default)]
    pub sealed_heads: bool,
    /// Entries were written since the last head state.
    #[serde(default)]
    pub written: bool,
    /// Switch to this set as soon as it has a head state (`new-set --force`).
    #[serde(default)]
    pub force_switch: bool,
    /// Renewal of the retention: where the pass is, and when the last one ended.
    #[serde(default)]
    pub renew_cursor: Option<String>,
    #[serde(default)]
    pub renew_done_at: Option<DateTime<Utc>>,
    /// The earliest retention end among the records whose renewal failed, while it fails.
    #[serde(default)]
    pub renew_failed: Option<(DateTime<Utc>, String)>,
}

impl SetState {
    pub fn new(set: &str, created_at: DateTime<Utc>, generation: u64) -> SetState {
        SetState {
            set: set.into(),
            created_at,
            generation,
            chains: BTreeMap::new(),
            heads_n: 0,
            heads_prev: None,
            heads_at: None,
            tenants_hash: None,
            tenants_obj: None,
            snapshot: None,
            sealed: false,
            sealed_heads: false,
            written: false,
            unreconciled: BTreeMap::new(),
            force_switch: false,
            renew_cursor: None,
            renew_done_at: None,
            renew_failed: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TargetState {
    /// The set written to now.
    #[serde(default)]
    pub cur: Option<SetState>,
    /// A new set being built beside it (overlap), until it reaches the current one.
    #[serde(default)]
    pub next: Option<SetState>,
    #[serde(default)]
    pub old_sets: Vec<OldSet>,
    /// Active alerts by key (`<target>/<id>/<chain>`).
    #[serde(default)]
    pub alerts: BTreeMap<String, Alert>,
    /// Webhook events not yet delivered.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub outbox: Vec<crate::alerts::Queued>,
}

impl TargetState {
    pub fn set(&self) -> Option<&str> {
        self.cur.as_ref().map(|s| s.set.as_str())
    }
}

pub struct StateFile {
    path: PathBuf,
    links: PathBuf,
}

impl StateFile {
    pub fn new(dir: &Path, target: &str) -> StateFile {
        let h = crate::keys::target_hash(target);
        StateFile {
            path: dir.join(format!("t-{h}.json")),
            links: dir.join(format!("links-{h}.ndjson")),
        }
    }
    pub fn load(&self) -> Result<TargetState> {
        match std::fs::read(&self.path) {
            // an empty file (power loss before the data reached the disk): rebuild from the target
            Ok(d) if d.is_empty() => Ok(TargetState::default()),
            Ok(d) => serde_json::from_slice(&d).with_context(|| format!("{} is damaged; remove it to rebuild from the target", self.path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(TargetState::default()),
            Err(e) => Err(e.into()),
        }
    }
    pub fn save(&self, s: &TargetState) -> Result<()> {
        write_atomic(&self.path, &serde_json::to_vec_pretty(s)?)
    }
    pub fn remove(&self) -> Result<()> {
        for p in [&self.path, &self.links] {
            match std::fs::remove_file(p) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }

    /// The last link seen per tenant and object (a redaction's replacement content is fetched
    /// over it).
    pub fn load_links(&self) -> Result<BTreeMap<(String, String), String>> {
        let text = match std::fs::read_to_string(&self.links) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
            Err(e) => return Err(e.into()),
        };
        let mut out = BTreeMap::new();
        for l in text.lines().filter(|l| !l.is_empty()) {
            #[derive(Deserialize)]
            struct L {
                tenant: String,
                object: String,
                link: String,
            }
            // a line cut off by a crash is skipped
            if let Ok(x) = serde_json::from_str::<L>(l) {
                out.insert((x.tenant, x.object), x.link);
            }
        }
        Ok(out)
    }

    pub fn save_links(&self, links: &BTreeMap<(String, String), String>) -> Result<()> {
        let mut out = vec![];
        for ((tenant, object), link) in links {
            out.extend(serde_json::to_vec(&serde_json::json!({"tenant": tenant, "object": object, "link": link}))?);
            out.push(b'\n');
        }
        write_atomic(&self.links, &out)
    }
}

/// `state/targets.json`: which name a hash stands for.
pub fn note_target(dir: &Path, name: &str) -> Result<()> {
    let p = dir.join("targets.json");
    let mut m: BTreeMap<String, String> = std::fs::read(&p).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default();
    if m.insert(crate::keys::target_hash(name), name.into()).as_deref() != Some(name) {
        write_atomic(&p, &serde_json::to_vec_pretty(&m)?)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pc(seq: i64) -> PendingContent {
        PendingContent {
            object: "o".into(),
            sha256: "s".into(),
            size: 1,
            link: "/v1/objects/o/content".into(),
            seq,
            at: Utc::now(),
            missing_since: None,
            lost: false,
            retry_at: None,
        }
    }

    #[test]
    fn complete_follows_pending_contents() {
        let mut c = ChainState::new("p".into());
        c.shipped_seq = 10;
        assert_eq!(c.complete_seq(), 10);
        c.contents.push(pc(7));
        assert_eq!(c.complete_seq(), 6);
        c.contents.push(pc(12));
        assert_eq!(c.complete_seq(), 6);
        c.contents.retain(|x| x.seq != 7);
        assert_eq!(c.complete_seq(), 10);
    }

    #[test]
    fn links_survive_and_cut_lines_are_skipped() {
        let d = tempfile::tempdir().unwrap();
        let f = StateFile::new(d.path(), "inhouse");
        let mut l = BTreeMap::new();
        l.insert(("t".to_string(), "o".to_string()), "/v1/objects/o/content?at=1".to_string());
        f.save_links(&l).unwrap();
        assert_eq!(f.load_links().unwrap(), l);
        let p = d.path().join(format!("links-{}.ndjson", crate::keys::target_hash("inhouse")));
        let mut text = std::fs::read_to_string(&p).unwrap();
        text.push_str("{\"tenant\":\"x\",\"obj");
        std::fs::write(&p, text).unwrap();
        assert_eq!(f.load_links().unwrap().len(), 1);
    }
}
