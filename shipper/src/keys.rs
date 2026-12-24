//! Keys on the instance, and the names the shipper accepts.
//!
//! `keys_dir/<h>/<set>.key` holds the data key of a set the shipper writes, readable only by its
//! owner; `<h>` is derived from the target's name ([`target_hash`]), so no name of a target ever
//! becomes part of a path. The key of a set that a new one replaced is removed from the instance
//! at the switch: from then on only the set's holders can open it. A new instance host that must
//! continue a set takes its key back from the target with a holder's identity (`set-key`).

use crate::crypto::SetKey;
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

/// A target's own name: `[a-z0-9-]`, 1 to 40 characters.
pub fn valid_name(name: &str) -> bool {
    (1..=40).contains(&name.len()) && name.bytes().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
}

/// A target's full name: its own name ([`valid_name`]), or for a tenant target found in a
/// tenant's change stream `<tenant id>/<name>` with the tenant id in its canonical form. A name
/// never becomes part of a path ([`target_hash`]).
pub fn valid_target(name: &str) -> bool {
    match name.split_once('/') {
        Some((t, n)) => canonical_uuid(t).as_deref() == Some(t) && valid_name(n),
        None => valid_name(name),
    }
}

/// The tenant and own name of a tenant target found in a change stream (`<tenant id>/<name>`).
pub fn tenant_target(name: &str) -> Option<(&str, &str)> {
    name.split_once('/').filter(|_| valid_target(name))
}

/// A tenant id as the kernel gives it (a UUID): hex digits and `-`, at most 64 characters.
pub fn valid_tenant(id: &str) -> bool {
    (1..=64).contains(&id.len()) && id.bytes().all(|c| c.is_ascii_hexdigit() || c == b'-')
}

/// A UUID in its canonical form (lower case, with hyphens), from the hyphenated or the plain
/// form of 32 hex digits; `None` for anything else. Only this form becomes part of a path.
pub fn canonical_uuid(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let hex: String = if b.len() == 36 && [8, 13, 18, 23].iter().all(|&i| b[i] == b'-') {
        s.replace('-', "")
    } else {
        s.to_string()
    };
    if hex.len() != 32 || !hex.bytes().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let h = hex.to_ascii_lowercase();
    Some(format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]))
}

/// A random UUID (version 4).
pub fn new_uuid() -> String {
    use rand::RngCore;
    let mut b = [0u8; 16];
    rand::thread_rng().fill_bytes(&mut b);
    b[6] = (b[6] & 0x0f) | 0x40;
    b[8] = (b[8] & 0x3f) | 0x80;
    let h = hex::encode(b);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
}

/// Files of a target on the volume are named after this: the first 32 hex characters of the
/// SHA-256 of its full name.
pub fn target_hash(name: &str) -> String {
    crate::journal::sha256_hex(name.as_bytes())[..32].to_string()
}

/// The chain of a tenant.
pub fn chain_of(tenant: &str) -> String {
    format!("t-{tenant}")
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
        if !valid_target(target) || !crate::layout::valid_set_id(set) {
            bail!("invalid target {target:?} or set {set:?}");
        }
        Ok(self.dir.join(target_hash(target)).join(format!("{set}.key")))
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
    fn names() {
        assert!(valid_target("inhouse") && valid_target("offsite-2"));
        assert!(!valid_target("In-house") && !valid_target("a_b") && !valid_target("") && !valid_target(&"a".repeat(41)));
        assert!(!valid_target("../x") && !valid_target("a/b"));
        let t = "7e5a0000-0000-4000-8000-000000000001";
        assert!(valid_target(&format!("{t}/inhouse")));
        assert_eq!(tenant_target(&format!("{t}/inhouse")), Some((t, "inhouse")));
        assert!(!valid_target(&format!("{t}/In")) && !valid_target(&format!("{t}/a/b")) && !valid_target(&format!("{}/a", t.to_uppercase())));
        assert!(!valid_target(&format!("{t}/")) && !valid_target("/a") && tenant_target("inhouse").is_none());
        assert!(valid_tenant("7e5a0000-0000-4000-8000-000000000001"));
        assert!(!valid_tenant("../x") && !valid_tenant("a/b") && !valid_tenant(""));
        assert_eq!(target_hash("inhouse").len(), 32);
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
        assert!(d.path().join("k").join(target_hash("inhouse")).exists(), "the directory is named after the hash");
        assert!(k.remove("inhouse", &set).unwrap());
        assert!(k.set_key("inhouse", &set).unwrap().is_none());
    }
}
