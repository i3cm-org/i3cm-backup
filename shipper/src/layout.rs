//! What lies on a target, and how it can be checked without keys.
//!
//! A target holds one or more sets, each below `sets/<set>/`; a new set
//! starts with a base of every chain and replaces the one before, which is retired after its
//! retention. Inside a set (keys relative to `sets/<set>/`):
//!
//! ```text
//! set.json                                          signed descriptor (kind `set`): scope, plain or encrypted, holders
//! holders/<holder id>-<rand>.age                    the set's data key, wrapped for one holder (age)
//! c/<chain pseudonym>/base/<seq>-<rand>.age         base of a chain: its rows at seq, sealed
//! c/<chain pseudonym>/s/<first>-<last>-<rand>.age   segment: entries first..=last, sealed
//! c/<chain pseudonym>/m/<first>-<last>-<k>.json     manifest, plaintext (k > 0: contents sent late)
//! c/<chain pseudonym>/b/<name>.age                  content, name = HMAC(names key of the set, chain:sha256)
//! heads/<time>-<n>.json                             signed head state of all chains of the set (kind `heads`)
//! acks/<replica>/<chain pseudonym>/<last>-<c>-<n>.json signed acknowledgement of a replica (kind `ack`)
//! ```
//!
//! Manifests form a chain of their own (`prev_manifest` = SHA-256 of the previous manifest's
//! bytes) and name the SHA-256 of the segment's ciphertext and of every content's ciphertext
//! they list. The signed head state names the newest manifest hash per chain. A target, a replica
//! or a restore can therefore check order, completeness and bit rot without any key, up to a
//! signed head state; the entries' own hash chain is checked after decryption.

use crate::journal::{Entry, sha256_hex};
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub const ZERO: &str = crate::journal::GENESIS_PREV;
pub const KIND_HEADS: &str = "heads";
pub const KIND_ACK: &str = "ack";
pub const KIND_SET: &str = "set";
pub const SETS: &str = "sets/";
pub const DESCRIPTOR: &str = "set.json";

/// `<UTC time>-<8 hex>`: sets sort by the time they were made.
pub fn new_set_id(now: DateTime<Utc>) -> String {
    format!("{}-{}", now.format("%Y%m%dT%H%M%SZ"), &crate::crypto::random_key_hex()[..8])
}
pub fn valid_set_id(s: &str) -> bool {
    s.len() == 25 && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
}
pub fn set_prefix(set: &str) -> String {
    format!("{SETS}{set}/")
}
/// A random part keeps a planted or repeated file from standing in for a holder; readers try
/// every file.
pub fn holder_key(holder_id: &str) -> String {
    format!("holders/{holder_id}-{}.age", &crate::crypto::random_key_hex()[..8])
}
pub fn base_key(p: &str, seq: i64, rand: &str) -> String {
    format!("c/{p}/base/{seq:020}-{rand}.age")
}
pub fn base_context(p: &str, seq: i64) -> String {
    format!("base:{p}:{seq}")
}

pub fn seg_key(p: &str, first: i64, last: i64, rand: &str) -> String {
    format!("c/{p}/s/{first:020}-{last:020}-{rand}.age")
}
/// `k` is 0 for the manifest of a segment and counts the manifests of contents sent late at the
/// same position (`first = last + 1`), so they never share a key and sort in writing order.
pub fn manifest_key(p: &str, first: i64, last: i64, k: u32) -> String {
    format!("c/{p}/m/{first:020}-{last:020}-{k:08}.json")
}
/// `k` of a manifest key.
pub fn manifest_k(key: &str) -> u32 {
    key.rsplit('-').next().and_then(|x| x.strip_suffix(".json")).and_then(|x| x.parse().ok()).unwrap_or(0)
}
pub fn manifest_prefix(p: &str) -> String {
    format!("c/{p}/m/")
}
pub fn blob_key(p: &str, name: &str) -> String {
    format!("c/{p}/b/{name}.age")
}
pub fn heads_key(at: DateTime<Utc>, n: u64) -> String {
    format!("heads/{}-{n:010}.json", at.format("%Y%m%dT%H%M%S%.6fZ"))
}
pub fn ack_prefix(replica: &str, p: &str) -> String {
    format!("acks/{replica}/{p}/")
}
pub fn ack_key(replica: &str, p: &str, last: i64, complete: i64, heads_n: u64) -> String {
    format!("acks/{replica}/{p}/{last:020}-{:020}-{heads_n:010}.json", complete + 1)
}
pub fn seg_context(p: &str, first: i64, last: i64) -> String {
    format!("seg:{p}:{first}-{last}")
}
pub fn blob_context(p: &str, name: &str) -> String {
    format!("blob:{p}:{name}")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjRef {
    pub key: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlobRef {
    pub name: String,
    pub size: u64,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub v: u32,
    /// Only in the first manifest of a chain that starts from a base: the sealed base (its rows
    /// at `last`, whose entry hash is `last_entry`); `first = last + 1`, count 0.
    #[serde(default)]
    pub base: Option<ObjRef>,
    pub chain: String,
    pub epoch: i64,
    pub first: i64,
    pub last: i64,
    pub count: i64,
    pub prev_manifest: String,
    pub prev_entry: String,
    pub last_entry: String,
    /// `None` for a manifest that only lists contents sent late (`first = last + 1`, count 0).
    pub segment: Option<ObjRef>,
    /// Contents written to the target since the previous manifest.
    pub blobs: Vec<BlobRef>,
    /// `committed_at` of the last entry; to the minute on targets out of house.
    pub last_committed: DateTime<Utc>,
    pub written_at: DateTime<Utc>,
}

impl Manifest {
    pub fn parse(bytes: &[u8]) -> Result<Manifest> {
        let m: Manifest = serde_json::from_slice(bytes).context("manifest is not valid JSON")?;
        ensure!(m.v == 2, "unknown manifest version {}", m.v);
        ensure!(m.first >= 0 && m.last >= -1, "manifest {}..{}: negative position", m.first, m.last);
        let n = m.last.checked_sub(m.first).and_then(|d| d.checked_add(1));
        ensure!(n.is_some_and(|n| n >= 0 && n == m.count), "manifest {}..{} counts {}", m.first, m.last, m.count);
        ensure!(m.segment.is_some() == (m.count > 0), "manifest {}..{}: segment and count disagree", m.first, m.last);
        if m.base.is_some() {
            ensure!(m.segment.is_none() && m.prev_manifest == ZERO, "manifest {}..{}: a base starts a chain", m.first, m.last);
            ensure!(m.prev_entry == m.last_entry, "manifest {}..{}: base names two entry hashes", m.first, m.last);
        }
        Ok(m)
    }

    /// Check that `self` follows the manifest with bytes hash `prev_hash`, last seq `prev_last`
    /// and last entry hash `prev_entry`.
    /// A base manifest follows only the start of a chain (`ZERO`), at any position.
    pub fn follows(&self, prev_hash: &str, prev_last: i64, prev_entry: &str) -> Result<()> {
        let at = format!("manifest {}-{} of {}", self.first, self.last, self.chain);
        ensure!(self.prev_manifest == prev_hash, "{at}: does not follow the previous manifest");
        if self.base.is_some() {
            ensure!(prev_hash == ZERO, "{at}: a base in the middle of a chain");
            return Ok(());
        }
        ensure!(Some(self.first) == prev_last.checked_add(1), "{at}: gap after {prev_last}");
        ensure!(self.prev_entry == prev_entry, "{at}: previous entry hash differs");
        Ok(())
    }
}

/// Plaintext of a segment (before zstd and encryption).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SegmentPlain {
    pub chain: String,
    pub entries: Vec<Entry>,
    /// Names on the target of the contents the entries refer to, by SHA-256.
    pub names: BTreeMap<String, String>,
}

impl SegmentPlain {
    pub fn pack(&self) -> Result<Vec<u8>> {
        Ok(zstd::encode_all(&serde_json::to_vec(self)?[..], 3)?)
    }
    pub fn unpack(data: &[u8]) -> Result<SegmentPlain> {
        let raw = zstd::decode_all(data).context("segment is not zstd")?;
        serde_json::from_slice(&raw).context("segment is not valid JSON")
    }
}

/// Plaintext of a base (before zstd and sealing).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BasePlain {
    pub base: crate::journal::Base,
    /// Names on the target of the contents the rows refer to, by SHA-256.
    pub names: BTreeMap<String, String>,
}

impl BasePlain {
    pub fn pack(&self) -> Result<Vec<u8>> {
        Ok(zstd::encode_all(&serde_json::to_vec(self)?[..], 3)?)
    }
    pub fn unpack(data: &[u8]) -> Result<BasePlain> {
        let raw = zstd::decode_all(data).context("base is not zstd")?;
        serde_json::from_slice(&raw).context("base is not valid JSON")
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum Scope {
    /// The operator's backup: every chain of the instance.
    Instance,
    /// A tenant's own backup: only this chain (pseudonym in the descriptor).
    Tenant { chain: String },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HolderRef {
    pub id: String,
    pub recipient: String,
}

/// What a set is, signed by the instance (kind `set`) and written first.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetDescriptor {
    pub v: u32,
    pub set: String,
    pub instance: String,
    pub target: String,
    pub scope: Scope,
    pub encrypted: bool,
    /// Holders at the start; more can be added (`holders/`), none removed from this set.
    pub holders: Vec<HolderRef>,
    /// `SetKey::check` of the data key (empty for a plain set).
    pub check: String,
    pub created_at: DateTime<Utc>,
    pub predecessor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadChain {
    pub chain: String,
    pub epoch: i64,
    pub last: i64,
    pub last_entry: String,
    pub manifest: String,
    pub complete: i64,
    #[serde(default)]
    pub closed: bool,
    /// Head of the chain in the source when the state was signed, and the commit time of the
    /// oldest entry not yet complete on the target: a replica can judge progress, not only life.
    #[serde(default)]
    pub source_seq: i64,
    #[serde(default)]
    pub oldest_incomplete: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HeadsBody {
    pub v: u32,
    /// The set the head state belongs to (signed, so it cannot be replayed into another set).
    pub set: String,
    /// Set by the last head state of a set that a new one replaced.
    #[serde(default)]
    pub successor: Option<String>,
    pub instance: String,
    pub target: String,
    pub n: u64,
    pub at: DateTime<Utc>,
    pub prev: String,
    pub key_id: String,
    pub chains: Vec<HeadChain>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Signed {
    /// `heads` (signed by the instance) or `ack` (signed by a replica); the role is part of the
    /// signed message, and each role has its own trusted keys.
    pub kind: String,
    #[serde(with = "crate::journal::b64")]
    pub body: Vec<u8>,
    pub key_id: String,
    pub sig: String,
}

fn message(kind: &str, body: &[u8]) -> Vec<u8> {
    let mut m = format!("i3cm-shipper:{kind}:").into_bytes();
    m.extend_from_slice(body);
    m
}

impl Signed {
    pub fn sign(key: &crate::crypto::SigningKey, kind: &str, body: &impl Serialize) -> Result<Vec<u8>> {
        let body = serde_json::to_vec(body)?;
        let s = Signed {
            kind: kind.into(),
            sig: key.sign_hex(&message(kind, &body)),
            key_id: key.key_id.clone(),
            body,
        };
        Ok(serde_json::to_vec(&s)?)
    }

    /// Parse and verify against the public keys (hex) trusted for `kind`; returns the body bytes.
    pub fn open(bytes: &[u8], kind: &str, trusted: &[String]) -> Result<Vec<u8>> {
        let s: Signed = serde_json::from_slice(bytes).context("not a signed object")?;
        ensure!(s.kind == kind, "signed object is of kind {:?}, expected {kind:?}", s.kind);
        for t in trusted {
            let vk = crate::crypto::verifying_key(t)?;
            if crate::crypto::key_id(&vk) == s.key_id {
                crate::crypto::verify_sig(&vk, &message(kind, &s.body), &s.sig)?;
                return Ok(s.body);
            }
        }
        anyhow::bail!("signed by key {}, which is not trusted for {kind}", s.key_id)
    }
}

/// Acknowledgement of a replica, written into the target it copies from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplicaAck {
    pub v: u32,
    pub replica: String,
    pub chain: String,
    pub last: i64,
    pub manifest: String,
    pub complete: i64,
    pub at: DateTime<Utc>,
}

pub fn manifest_hash(bytes: &[u8]) -> String {
    sha256_hex(bytes)
}

pub fn round_minute(t: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp(t.timestamp() - t.timestamp().rem_euclid(60), 0).expect("valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_keys_sort_in_writing_order() {
        let mut ks = vec![
            manifest_key("p", 11, 20, 0),
            manifest_key("p", 11, 10, 2),
            manifest_key("p", 0, 10, 0),
            manifest_key("p", 11, 10, 1),
            manifest_key("p", 21, 20, 1),
        ];
        ks.sort();
        assert_eq!(
            ks,
            vec![
                manifest_key("p", 0, 10, 0),
                manifest_key("p", 11, 10, 1),
                manifest_key("p", 11, 10, 2),
                manifest_key("p", 11, 20, 0),
                manifest_key("p", 21, 20, 1)
            ]
        );
        assert_eq!(manifest_k(&manifest_key("p", 11, 10, 7)), 7);
    }

    #[test]
    fn hostile_manifest_numbers() {
        let m = serde_json::json!({"v":2,"chain":"p","epoch":1,"first":0,"last":i64::MAX,"count":0,"prev_manifest":"","prev_entry":"","last_entry":"","segment":null,"blobs":[],"last_committed":"2026-01-01T00:00:00Z","written_at":"2026-01-01T00:00:00Z"});
        assert!(Manifest::parse(&serde_json::to_vec(&m).unwrap()).is_err());
    }

    #[test]
    fn base_manifest_starts_a_chain_only() {
        let base = Manifest {
            v: 2,
            base: Some(ObjRef { key: "k".into(), size: 1, sha256: "s".into() }),
            chain: "p".into(),
            epoch: 1,
            first: 11,
            last: 10,
            count: 0,
            prev_manifest: ZERO.into(),
            prev_entry: "h10".into(),
            last_entry: "h10".into(),
            segment: None,
            blobs: vec![],
            last_committed: Utc::now(),
            written_at: Utc::now(),
        };
        let b = serde_json::to_vec(&base).unwrap();
        let m = Manifest::parse(&b).unwrap();
        m.follows(ZERO, -1, crate::journal::GENESIS_PREV).unwrap();
        assert!(m.follows("other", 10, "h10").is_err());
        let mut bad = base.clone();
        bad.prev_manifest = "x".into();
        assert!(Manifest::parse(&serde_json::to_vec(&bad).unwrap()).is_err());
        assert!(valid_set_id(&new_set_id(Utc::now())));
    }

    #[test]
    fn signature_roles() {
        let k = crate::crypto::SigningKey::generate();
        let b = Signed::sign(&k, KIND_ACK, &serde_json::json!({"x": 1})).unwrap();
        assert!(Signed::open(&b, KIND_ACK, &[k.public_hex()]).is_ok());
        assert!(Signed::open(&b, KIND_HEADS, &[k.public_hex()]).is_err());
        let mut s: Signed = serde_json::from_slice(&b).unwrap();
        s.kind = KIND_HEADS.into();
        assert!(Signed::open(&serde_json::to_vec(&s).unwrap(), KIND_HEADS, &[k.public_hex()]).is_err(), "role is signed");
    }
}
