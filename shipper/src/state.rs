//! What the shipper remembers per target. It is a cache: lost, it is rebuilt from the target's
//! manifests (`Shipper::reconcile`).

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChainState {
    pub pseudonym: String,
    pub epoch: i64,
    /// Last seq written to the target in a segment (-1: none).
    pub shipped_seq: i64,
    /// Hash of that entry (`GENESIS_PREV` before the first).
    pub shipped_hash: String,
    /// Hash of the last manifest's bytes, and its key.
    pub last_manifest: String,
    #[serde(default)]
    pub last_manifest_key: Option<String>,
    /// Complete seq as far as the manifests list the contents (what head states report, so a
    /// replica that copied up to the head state holds everything up to it).
    #[serde(default = "minus_one")]
    pub listed_complete: i64,
    /// Contents of shipped entries were sent since the last manifest.
    #[serde(default)]
    pub late: bool,
    /// Number of manifests of contents sent late at the current position (part of their key).
    #[serde(default)]
    pub late_n: u32,
    /// Commit time of the first entry of each segment, by the segment's last seq (to judge the lag
    /// of replicas from their acknowledgements); pruned to what some target still lacks.
    #[serde(default)]
    pub seg_times: BTreeMap<i64, DateTime<Utc>>,
    /// Contents still to send, by seq of the entry that refers to them, with its commit time.
    #[serde(default)]
    pub pending_blobs: BTreeMap<i64, (DateTime<Utc>, Vec<String>)>,
    /// Contents written since the last manifest (listed in the next one), by name.
    #[serde(default)]
    pub unlisted: BTreeMap<String, crate::layout::BlobRef>,
    /// Commit time of the first entry not yet shipped, if known.
    #[serde(default)]
    pub first_unshipped_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub closed: bool,
}

fn minus_one() -> i64 {
    -1
}

impl ChainState {
    /// Commit time of the oldest entry after `complete` that a segment shipped, if remembered.
    pub fn time_after(&self, complete: i64) -> Option<DateTime<Utc>> {
        self.seg_times.range(complete + 1..).next().map(|(_, t)| *t)
    }

    pub fn new(pseudonym: String) -> ChainState {
        ChainState {
            pseudonym,
            epoch: 1,
            shipped_seq: -1,
            shipped_hash: crate::journal::GENESIS_PREV.into(),
            last_manifest: crate::layout::ZERO.into(),
            last_manifest_key: None,
            listed_complete: -1,
            late: false,
            late_n: 0,
            seg_times: BTreeMap::new(),
            pending_blobs: BTreeMap::new(),
            unlisted: BTreeMap::new(),
            first_unshipped_at: None,
            closed: false,
        }
    }

    /// Last seq up to which entries and all their contents are on the target.
    pub fn complete_seq(&self) -> i64 {
        match self.pending_blobs.keys().next() {
            Some(&s) => (s - 1).min(self.shipped_seq),
            None => self.shipped_seq,
        }
    }

    /// Commit time of the oldest entry that is not complete on the target.
    pub fn oldest_incomplete(&self) -> Option<DateTime<Utc>> {
        let a = self.pending_blobs.values().next().map(|v| v.0);
        match (a, self.first_unshipped_at) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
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

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TargetState {
    /// The set written to now; `chains`, `heads_*` belong to it.
    #[serde(default)]
    pub set: Option<String>,
    #[serde(default)]
    pub old_sets: Vec<OldSet>,
    /// Gaps (`<chain>:<from_seq>`) a new set was started for: each one only once.
    #[serde(default)]
    pub gaps_handled: std::collections::BTreeSet<String>,
    pub chains: BTreeMap<String, ChainState>,
    #[serde(default)]
    pub heads_n: u64,
    #[serde(default)]
    pub heads_prev: Option<String>,
    #[serde(default)]
    pub heads_at: Option<DateTime<Utc>>,
    /// Retention of the set's descriptor and holder files (renewed with the head states).
    #[serde(default)]
    pub meta_until: Option<DateTime<Utc>>,
    /// Active alerts by key (`<target>/<id>/<chain>`).
    #[serde(default)]
    pub alerts: BTreeMap<String, Alert>,
}

pub struct StateFile {
    path: PathBuf,
}

impl StateFile {
    pub fn new(dir: &Path, target: &str) -> StateFile {
        StateFile {
            path: dir.join(format!("target-{target}.json")),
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
        crate::source::write_atomic(&self.path, &serde_json::to_vec_pretty(s)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complete_follows_pending_contents() {
        let mut c = ChainState::new("p".into());
        c.shipped_seq = 10;
        assert_eq!(c.complete_seq(), 10);
        c.pending_blobs.insert(7, (Utc::now(), vec!["x".into()]));
        assert_eq!(c.complete_seq(), 6);
        c.pending_blobs.insert(12, (Utc::now(), vec!["y".into()]));
        assert_eq!(c.complete_seq(), 6);
        c.pending_blobs.remove(&7);
        assert_eq!(c.complete_seq(), 10);
    }
}
