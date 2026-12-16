//! Encryption per set, names on the target, signatures.
//!
//! * A set has one symmetric data key (32 random bytes). Every record
//!   (segment, base, content) is sealed with XChaCha20-Poly1305 under a key derived from it, with
//!   a fresh random nonce per record and the record's context (`seg:<chain>:<first>-<last>`,
//!   `blob:<chain>:<name>`, `base:<chain>:<seq>`) and the set id as associated data, so a record
//!   can be passed off neither under another name nor in another set.
//! * The data key is wrapped for each holder with age (X25519) and lies next to the set; any one
//!   holder opens the whole set, and losing one holder loses nothing.
//! * A set can be plain (switch per target): records are framed with their context but not
//!   encrypted; the set's descriptor says so, and a reader refuses the other kind.
//! * Names on the target are `HMAC-SHA256(names key of the set, chain:sha256)`, chain names are
//!   pseudonyms `HMAC-SHA256(pseudonym key of the set, chain)`, both keys derived from the data
//!   key: a new set has new names.
//! * The instance signs head states and set descriptors with ed25519.

use age::secrecy::ExposeSecret;
use anyhow::{Context, Result, bail, ensure};
use ed25519_dalek::{Signer, Verifier};
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::io::{Read, Write};
use std::path::Path;

pub type Recipient = age::x25519::Recipient;
pub type Identity = age::x25519::Identity;

pub fn hmac_hex(key: &[u8], data: &[u8]) -> String {
    let mut m = Hmac::<Sha256>::new_from_slice(key).expect("any key length");
    m.update(data);
    hex::encode(m.finalize().into_bytes())
}

const MAGIC_SEALED: &[u8; 8] = b"i3cmS1\0\0";
const MAGIC_PLAIN: &[u8; 8] = b"i3cmP1\0\0";

/// The data key of one set, and what is derived from it.
#[derive(Clone)]
pub struct SetKey {
    pub set: String,
    dk: [u8; 32],
    /// Records of this set are encrypted (false: the target's switch for plain sets).
    pub encrypted: bool,
}

impl std::fmt::Debug for SetKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "SetKey({}, encrypted: {})", self.set, self.encrypted)
    }
}

impl SetKey {
    /// A fresh data key; a plain set's key is derived from its id, so any reader can name its
    /// records like the writer (nothing in a plain set is secret).
    pub fn generate(set: &str, encrypted: bool) -> SetKey {
        if !encrypted {
            return Self::plain_reader(set);
        }
        use rand::RngCore;
        let mut dk = [0u8; 32];
        rand::rngs::OsRng.fill_bytes(&mut dk);
        SetKey { set: set.into(), dk, encrypted }
    }

    pub fn from_hex(set: &str, hex_key: &str, encrypted: bool) -> Result<SetKey> {
        let dk: [u8; 32] = hex::decode(hex_key.trim())
            .context("data key is not hex")?
            .try_into()
            .map_err(|_| anyhow::anyhow!("data key must be 32 bytes"))?;
        Ok(SetKey { set: set.into(), dk, encrypted })
    }

    /// The key of a plain set (from its id): a reader needs nothing else.
    pub fn plain_reader(set: &str) -> SetKey {
        use sha2::Digest;
        SetKey {
            set: set.into(),
            dk: Sha256::digest(format!("i3cm-shipper:plain-set:{set}").as_bytes()).into(),
            encrypted: false,
        }
    }

    pub fn hex(&self) -> String {
        hex::encode(self.dk)
    }

    fn derive(&self, label: &str) -> [u8; 32] {
        let mut m = Hmac::<Sha256>::new_from_slice(&self.dk).expect("any key length");
        m.update(format!("i3cm-shipper:{label}:{}", self.set).as_bytes());
        m.finalize().into_bytes().into()
    }

    /// Published in the set's descriptor: a holder can tell the key it unwrapped is the set's.
    pub fn check(&self) -> String {
        hex::encode(self.derive("check"))
    }

    /// Name of a content of a chain on the target: bound to the chain, so equal contents of two
    /// tenants in one set cannot be matched by name.
    pub fn blob_name(&self, chain: &str, sha256: &str) -> String {
        hmac_hex(&self.derive("names"), format!("{chain}:{sha256}").as_bytes())
    }

    /// Pseudonym of a chain on the target.
    pub fn pseudonym(&self, chain: &str) -> String {
        hmac_hex(&self.derive("pseudonyms"), format!("chain:{chain}").as_bytes())[..32].to_string()
    }

    fn aad(&self, context: &str) -> Vec<u8> {
        format!("i3cm-shipper:set:{}:{context}", self.set).into_bytes()
    }

    /// Seal one record: encrypted, or framed with its context in a plain set.
    pub fn seal(&self, context: &str, plaintext: &[u8]) -> Result<Vec<u8>> {
        if !self.encrypted {
            let ctx = self.aad(context);
            let mut out = Vec::with_capacity(plaintext.len() + ctx.len() + 12);
            out.extend_from_slice(MAGIC_PLAIN);
            out.extend_from_slice(&(ctx.len() as u32).to_be_bytes());
            out.extend_from_slice(&ctx);
            out.extend_from_slice(plaintext);
            return Ok(out);
        }
        use chacha20poly1305::aead::{Aead, KeyInit, Payload};
        use rand::RngCore;
        let cipher = chacha20poly1305::XChaCha20Poly1305::new(&self.derive("records").into());
        let mut nonce = [0u8; 24];
        rand::rngs::OsRng.fill_bytes(&mut nonce);
        let ct = cipher
            .encrypt(
                &nonce.into(),
                Payload {
                    msg: plaintext,
                    aad: &self.aad(context),
                },
            )
            .map_err(|_| anyhow::anyhow!("cannot seal {context}"))?;
        let mut out = Vec::with_capacity(ct.len() + 32);
        out.extend_from_slice(MAGIC_SEALED);
        out.extend_from_slice(&nonce);
        out.extend_from_slice(&ct);
        Ok(out)
    }

    /// Open one record of this set under `context`; refuses a plain record in an encrypted set
    /// and the other way round.
    pub fn open(&self, context: &str, data: &[u8]) -> Result<Vec<u8>> {
        ensure!(data.len() >= 8, "{context}: too short");
        let (magic, rest) = data.split_at(8);
        if magic == MAGIC_PLAIN {
            ensure!(!self.encrypted, "{context}: plain record in an encrypted set");
            ensure!(rest.len() >= 4, "{context}: too short");
            let n = u32::from_be_bytes(rest[..4].try_into().expect("4")) as usize;
            ensure!(rest.len() >= 4 + n, "{context}: too short");
            let ctx = &rest[4..4 + n];
            if ctx != self.aad(context).as_slice() {
                bail!("{context}: the record belongs to {}", String::from_utf8_lossy(ctx));
            }
            return Ok(rest[4 + n..].to_vec());
        }
        ensure!(magic == MAGIC_SEALED, "{context}: not a record of the shipper");
        ensure!(self.encrypted, "{context}: encrypted record in a plain set");
        ensure!(rest.len() >= 24 + 16, "{context}: too short");
        use chacha20poly1305::aead::{Aead, KeyInit, Payload};
        let cipher = chacha20poly1305::XChaCha20Poly1305::new(&self.derive("records").into());
        let nonce: [u8; 24] = rest[..24].try_into().expect("24");
        cipher
            .decrypt(
                &nonce.into(),
                Payload {
                    msg: &rest[24..],
                    aad: &self.aad(context),
                },
            )
            .map_err(|_| anyhow::anyhow!("{context}: does not open with the set's key (damaged, other key, or other name)"))
    }

    /// The data key wrapped for one holder (age, X25519).
    pub fn wrap(&self, holder: &Recipient) -> Result<Vec<u8>> {
        encrypt(holder, &format!("dk:{}", self.set), format!("{}\n", self.hex()).as_bytes())
    }

    /// Unwrap the data key with a holder's identities and check it against the descriptor.
    pub fn unwrap(set: &str, wrapped: &[u8], ids: &[Identity], check: &str, encrypted: bool) -> Result<SetKey> {
        let plain = String::from_utf8(decrypt(ids, &format!("dk:{set}"), wrapped)?)?;
        let k = SetKey::from_hex(set, &plain, encrypted)?;
        ensure!(k.check() == check, "the unwrapped key is not the key of set {set}");
        Ok(k)
    }
}

/// Id of a holder: from its public key, so it can be listed without saying who it is.
pub fn holder_id(r: &Recipient) -> String {
    crate::journal::sha256_hex(r.to_string().as_bytes())[..16].to_string()
}

pub fn encrypt(recipient: &Recipient, context: &str, plaintext: &[u8]) -> Result<Vec<u8>> {
    let recipients: Vec<&dyn age::Recipient> = vec![recipient];
    let enc = age::Encryptor::with_recipients(recipients.into_iter()).context("age encryptor")?;
    let mut out = Vec::with_capacity(plaintext.len() + 256);
    let mut w = enc.wrap_output(&mut out)?;
    let ctx = context.as_bytes();
    w.write_all(&(ctx.len() as u32).to_be_bytes())?;
    w.write_all(ctx)?;
    w.write_all(plaintext)?;
    w.finish()?;
    Ok(out)
}

pub fn decrypt(identities: &[Identity], context: &str, ciphertext: &[u8]) -> Result<Vec<u8>> {
    let d = age::Decryptor::new(ciphertext).context("not an age file")?;
    let ids = identities.iter().map(|i| i as &dyn age::Identity);
    let mut r = d.decrypt(ids).with_context(|| format!("no key opens {context}"))?;
    let mut all = vec![];
    r.read_to_end(&mut all).with_context(|| format!("{context}: damaged ciphertext"))?;
    ensure!(all.len() >= 4, "{context}: too short");
    let n = u32::from_be_bytes(all[..4].try_into().expect("4")) as usize;
    ensure!(all.len() >= 4 + n, "{context}: too short");
    if &all[4..4 + n] != context.as_bytes() {
        bail!("{context}: the record belongs to {}", String::from_utf8_lossy(&all[4..4 + n]));
    }
    Ok(all.split_off(4 + n))
}

pub fn parse_recipient(s: &str) -> Result<Recipient> {
    s.trim().parse::<Recipient>().map_err(|e| anyhow::anyhow!("not an age X25519 recipient: {e}"))
}

/// Identities from a file: one `AGE-SECRET-KEY-…` per line, `#` comments.
pub fn read_identities(path: &Path) -> Result<Vec<Identity>> {
    let text = std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    parse_identities(&text)
}

pub fn parse_identities(text: &str) -> Result<Vec<Identity>> {
    text.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty() && !l.starts_with('#'))
        .map(|l| l.parse::<Identity>().map_err(|e| anyhow::anyhow!("not an age identity: {e}")))
        .collect()
}

pub fn identity_string(id: &Identity) -> String {
    id.to_string().expose_secret().to_string()
}

/// 32 random bytes, hex.
pub fn random_key_hex() -> String {
    use rand::RngCore;
    let mut k = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut k);
    hex::encode(k)
}

pub fn read_hex_key(path: &Path) -> Result<Vec<u8>> {
    let s = std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
    let k = hex::decode(s.trim()).with_context(|| format!("{}: not hex", path.display()))?;
    ensure!(k.len() == 32, "{}: key must be 32 bytes", path.display());
    Ok(k)
}

/// Write a secret file readable only by its owner.
pub fn write_secret(path: &Path, data: &[u8]) -> Result<()> {
    write_secret_inner(path, data)?;
    if let Some(d) = path.parent().and_then(|p| std::fs::File::open(p).ok()) {
        let _ = d.sync_all();
    }
    Ok(())
}

/// Copies a crash left beside a key file (`.<name>.<hex>.tmp`): removed before the name is written.
fn remove_stray_copies(path: &Path) {
    let (Some(dir), Some(name)) = (path.parent(), path.file_name().and_then(|n| n.to_str())) else {
        return;
    };
    let prefix = format!(".{name}.");
    if let Ok(entries) = std::fs::read_dir(dir) {
        for e in entries.flatten() {
            let n = e.file_name();
            let n = n.to_string_lossy();
            if n.starts_with(&prefix) && n.ends_with(".tmp") {
                let _ = std::fs::remove_file(e.path());
            }
        }
    }
}

fn write_secret_inner(path: &Path, data: &[u8]) -> Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    if let Some(p) = path.parent() {
        std::fs::create_dir_all(p)?;
    }
    anyhow::ensure!(!path.exists(), "cannot create {}: it exists", path.display());
    remove_stray_copies(path);
    // written in full beside it, then linked under its name (which fails if the name was taken
    // meanwhile): a crash never leaves half a key under the name
    let tmp = path.with_file_name(format!(
        ".{}.{}.tmp",
        path.file_name().and_then(|n| n.to_str()).unwrap_or("secret"),
        hex::encode(rand::random::<[u8; 6]>())
    ));
    let res = (|| {
        let mut f = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)
            .with_context(|| format!("cannot create {}", tmp.display()))?;
        f.write_all(data)?;
        f.sync_all()?;
        match std::fs::hard_link(&tmp, path) {
            Ok(()) => {}
            // a file system without hard links: a rename after the check above
            Err(e) if matches!(e.kind(), std::io::ErrorKind::Unsupported | std::io::ErrorKind::PermissionDenied) || e.raw_os_error() == Some(95) => {
                anyhow::ensure!(!path.exists(), "cannot create {}: it exists", path.display());
                std::fs::rename(&tmp, path).with_context(|| format!("cannot create {}", path.display()))?;
            }
            Err(e) => return Err(anyhow::Error::new(e).context(format!("cannot create {}", path.display()))),
        }
        if let Some(d) = path.parent().and_then(|p| std::fs::File::open(p).ok()) {
            let _ = d.sync_all();
        }
        Ok(())
    })();
    let _ = std::fs::remove_file(&tmp);
    res
}

pub struct SigningKey {
    pub key: ed25519_dalek::SigningKey,
    pub key_id: String,
}

impl SigningKey {
    pub fn generate() -> SigningKey {
        Self::from_seed(ed25519_dalek::SigningKey::generate(&mut rand::rngs::OsRng).to_bytes())
    }
    pub fn from_seed(seed: [u8; 32]) -> SigningKey {
        let key = ed25519_dalek::SigningKey::from_bytes(&seed);
        let key_id = key_id(&key.verifying_key());
        SigningKey { key, key_id }
    }
    pub fn read(path: &Path) -> Result<SigningKey> {
        let k = read_hex_key(path)?;
        Ok(Self::from_seed(k.try_into().expect("32")))
    }
    pub fn public_hex(&self) -> String {
        hex::encode(self.key.verifying_key().to_bytes())
    }
    pub fn sign_hex(&self, msg: &[u8]) -> String {
        hex::encode(self.key.sign(msg).to_bytes())
    }
}

pub fn key_id(k: &ed25519_dalek::VerifyingKey) -> String {
    crate::journal::sha256_hex(&k.to_bytes())[..16].to_string()
}

pub fn verifying_key(public_hex: &str) -> Result<ed25519_dalek::VerifyingKey> {
    let b: [u8; 32] = hex::decode(public_hex.trim())?.try_into().map_err(|_| anyhow::anyhow!("public key must be 32 bytes"))?;
    Ok(ed25519_dalek::VerifyingKey::from_bytes(&b)?)
}

pub fn verify_sig(key: &ed25519_dalek::VerifyingKey, msg: &[u8], sig_hex: &str) -> Result<()> {
    let b: [u8; 64] = hex::decode(sig_hex)?.try_into().map_err(|_| anyhow::anyhow!("signature must be 64 bytes"))?;
    key.verify(msg, &ed25519_dalek::Signature::from_bytes(&b)).context("signature does not verify")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_context() {
        let id = Identity::generate();
        let ct = encrypt(&id.to_public(), "seg:abc:1-2", b"hello").unwrap();
        assert_eq!(decrypt(std::slice::from_ref(&id), "seg:abc:1-2", &ct).unwrap(), b"hello");
        assert!(decrypt(std::slice::from_ref(&id), "seg:abc:3-4", &ct).unwrap_err().to_string().contains("belongs to"));
        let other = Identity::generate();
        assert!(decrypt(&[other], "seg:abc:1-2", &ct).is_err());
    }

    #[test]
    fn records_differ_for_same_plaintext() {
        let id = Identity::generate();
        let a = encrypt(&id.to_public(), "x", b"same").unwrap();
        let b = encrypt(&id.to_public(), "x", b"same").unwrap();
        assert_ne!(a, b, "a fresh file key per record");
    }

    #[test]
    fn truncated_ciphertext_fails() {
        let id = Identity::generate();
        let ct = encrypt(&id.to_public(), "x", &vec![7u8; 200_000]).unwrap();
        assert!(decrypt(&[id], "x", &ct[..ct.len() - 100]).is_err());
    }

    #[test]
    fn names_depend_on_the_set() {
        let s = "ab".repeat(32);
        let a = SetKey::generate("s1", true);
        let b = SetKey::generate("s2", true);
        assert_ne!(a.blob_name("t-1", &s), b.blob_name("t-1", &s));
        assert_eq!(a.blob_name("t-1", &s), a.blob_name("t-1", &s));
        assert_ne!(a.blob_name("t-1", &s), a.blob_name("t-2", &s), "no matching across tenants");
        assert_eq!(a.pseudonym("t-1").len(), 32);
        assert_ne!(a.pseudonym("t-1"), b.pseudonym("t-1"));
    }

    #[test]
    fn sealed_records() {
        let k = SetKey::generate("s1", true);
        let ct = k.seal("seg:p:0-1", b"hello").unwrap();
        assert_eq!(k.open("seg:p:0-1", &ct).unwrap(), b"hello");
        assert!(k.open("seg:p:2-3", &ct).is_err(), "other name");
        assert!(!String::from_utf8_lossy(&ct).contains("hello"));
        let mut bad = ct.clone();
        let n = bad.len();
        bad[n - 1] ^= 1;
        assert!(k.open("seg:p:0-1", &bad).is_err(), "tampered");
        // same key bytes, other set: the set id is bound
        let other = SetKey::from_hex("s2", &k.hex(), true).unwrap();
        assert!(other.open("seg:p:0-1", &ct).is_err(), "other set");
        assert_ne!(k.seal("x", b"same").unwrap(), k.seal("x", b"same").unwrap(), "fresh nonce");
        // plain set: framed, readable without a key, and no mixing of kinds
        let p = SetKey::generate("s3", false);
        let pt = p.seal("seg:p:0-1", b"hello").unwrap();
        assert_eq!(
            p.pseudonym("t-a"),
            SetKey::plain_reader("s3").pseudonym("t-a"),
            "a reader names a plain set like the writer"
        );
        assert_eq!(SetKey::plain_reader("s3").open("seg:p:0-1", &pt).unwrap(), b"hello");
        assert!(SetKey::plain_reader("s3").open("seg:p:9-9", &pt).is_err());
        assert!(
            k.open("seg:p:0-1", &SetKey::from_hex("s1", &k.hex(), false).unwrap().seal("seg:p:0-1", b"x").unwrap())
                .is_err(),
            "plain record in an encrypted set"
        );
        assert!(SetKey::plain_reader("s1").open("seg:p:0-1", &ct).is_err(), "encrypted record read as plain");
    }

    #[test]
    fn holders_wrap_the_data_key() {
        let k = SetKey::generate("s1", true);
        let (h1, h2) = (Identity::generate(), Identity::generate());
        let w1 = k.wrap(&h1.to_public()).unwrap();
        let w2 = k.wrap(&h2.to_public()).unwrap();
        let k1 = SetKey::unwrap("s1", &w1, std::slice::from_ref(&h1), &k.check(), true).unwrap();
        let k2 = SetKey::unwrap("s1", &w2, std::slice::from_ref(&h2), &k.check(), true).unwrap();
        let ct = k.seal("x", b"data").unwrap();
        assert_eq!(k1.open("x", &ct).unwrap(), b"data");
        assert_eq!(k2.open("x", &ct).unwrap(), b"data");
        assert!(SetKey::unwrap("s1", &w1, &[h2], &k.check(), true).is_err(), "other holder");
        assert!(SetKey::unwrap("s1", &w1, &[h1], &SetKey::generate("s1", true).check(), true).is_err(), "check");
    }

    #[test]
    fn signatures() {
        let k = SigningKey::generate();
        let sig = k.sign_hex(b"msg");
        let vk = verifying_key(&k.public_hex()).unwrap();
        verify_sig(&vk, b"msg", &sig).unwrap();
        assert!(verify_sig(&vk, b"msh", &sig).is_err());
    }
}
