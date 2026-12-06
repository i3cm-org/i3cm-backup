//! Keys on the instance.
//!
//! `keys_dir/<target>/<set>.key` holds the data key of a set the shipper writes, readable only by
//! its owner; nothing else on the instance opens a set. The key of a set that a new one replaced
//! is removed from the instance at the switch: from then on only the set's holders can open it.
//! A new instance host that must continue a set takes its key back from the target
//! with a holder's identity (`set-key`).

use crate::crypto::SetKey;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub const INSTANCE_CHAIN: &str = "instance";

pub fn valid_chain(chain: &str) -> bool {
    !chain.is_empty() && chain.len() <= 80 && chain.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
}

/// An epoch number: 1 to 6 digits. Longer runs are no epoch: the last group of a UUID has 12
/// characters, so `…-e<11 digits>` of a tenant id is never read as an epoch.
pub fn is_epoch(n: &str) -> bool {
    (1..=6).contains(&n.len()) && n.bytes().all(|c| c.is_ascii_digit())
}

/// Whether `chain` is the chain `name` or one of its later epochs (`<name>-e<n>`, a new chain
/// per epoch after a restore or after switching the backup on again).
pub fn same_lineage(chain: &str, name: &str) -> bool {
    chain == name || chain.strip_prefix(name).and_then(|r| r.strip_prefix("-e")).is_some_and(is_epoch)
}

#[derive(Serialize, Deserialize)]
struct KeyFile {
    set: String,
    encrypted: bool,
    key: String,
}

pub struct Keys {
    dir: PathBuf,
}

impl Keys {
    pub fn open(dir: &Path) -> Result<Keys> {
        std::fs::create_dir_all(dir).with_context(|| format!("cannot create {}", dir.display()))?;
        Ok(Keys { dir: dir.into() })
    }

    fn path(&self, target: &str, set: &str) -> Result<PathBuf> {
        if !valid_chain(target) || !crate::layout::valid_set_id(set) {
            bail!("invalid target {target:?} or set {set:?}");
        }
        Ok(self.dir.join(target).join(format!("{set}.key")))
    }

    /// The data key of a set, `None` if the instance does not hold it.
    pub fn set_key(&self, target: &str, set: &str) -> Result<Option<SetKey>> {
        let p = self.path(target, set)?;
        match std::fs::read(&p) {
            Ok(d) => {
                let f: KeyFile = serde_json::from_slice(&d).with_context(|| format!("{} is damaged", p.display()))?;
                anyhow::ensure!(f.set == set, "{} holds the key of set {}", p.display(), f.set);
                Ok(Some(SetKey::from_hex(set, &f.key, f.encrypted)?))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    /// Keep the key of a set; refuses to replace one that is there.
    pub fn save(&self, target: &str, k: &SetKey) -> Result<()> {
        let p = self.path(target, &k.set)?;
        let f = KeyFile {
            set: k.set.clone(),
            encrypted: k.encrypted,
            key: k.hex(),
        };
        crate::crypto::write_secret(&p, &serde_json::to_vec(&f)?)
    }

    /// Remove the key of a set from the instance (after the switch to a new set).
    pub fn remove(&self, target: &str, set: &str) -> Result<bool> {
        let p = self.path(target, set)?;
        match std::fs::remove_file(&p) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epochs_belong_to_their_chain() {
        let t = "t-7e5a0000-0000-4000-8000-000000000001";
        assert!(same_lineage(t, t));
        assert!(same_lineage(&format!("{t}-e2"), t));
        assert!(!same_lineage(&format!("{t}-ex"), t));
        assert!(!same_lineage("t-7e5a0000-0000-4000-8000-0000000000011", t));
        assert!(!same_lineage(&format!("{t}-e"), t));
        // a UUID whose last group is `e` and eleven digits is a chain of its own, no epoch
        let u = "t-7e5a0000-0000-4000-8000";
        assert!(!same_lineage("t-7e5a0000-0000-4000-8000-e12345678901", u));
    }

    #[test]
    fn keep_and_drop() {
        let d = tempfile::tempdir().unwrap();
        let k = Keys::open(&d.path().join("k")).unwrap();
        let set = crate::layout::new_set_id(chrono::Utc::now());
        let sk = SetKey::generate(&set, true);
        assert!(k.set_key("inhouse", &set).unwrap().is_none());
        k.save("inhouse", &sk).unwrap();
        assert!(k.save("inhouse", &sk).is_err(), "never replaced");
        let back = k.set_key("inhouse", &set).unwrap().unwrap();
        assert_eq!(back.hex(), sk.hex());
        assert!(back.encrypted);
        assert!(k.set_key("../x", &set).is_err());
        assert!(k.remove("inhouse", &set).unwrap());
        assert!(k.set_key("inhouse", &set).unwrap().is_none());
    }
}
