//! Journal entries as the kernel writes them and their verification.
//!
//! The chain runs over the stored bytes of each entry's `body`: `hash = sha256(body)`, and the
//! body names the previous entry's hash in `prev`. Each event's digest is
//! `d = sha256(nonce || payload)`; an erased event keeps its digest and loses its payload.

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// `prev` of the first entry of a chain.
pub const GENESIS_PREV: &str = "0000000000000000000000000000000000000000000000000000000000000000";

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

pub mod b64 {
    use base64::Engine;
    use base64::engine::general_purpose::STANDARD;
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(v))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        STANDARD.decode(s).map_err(serde::de::Error::custom)
    }

    pub mod opt {
        use super::*;
        pub fn serialize<S: Serializer>(v: &Option<Vec<u8>>, s: S) -> Result<S::Ok, S::Error> {
            match v {
                Some(b) => s.serialize_str(&STANDARD.encode(b)),
                None => s.serialize_none(),
            }
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Vec<u8>>, D::Error> {
            let s = Option::<String>::deserialize(d)?;
            s.map(|s| STANDARD.decode(s).map_err(serde::de::Error::custom)).transpose()
        }
    }
}

/// One event of an entry (`journal_event`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Event {
    #[serde(with = "b64")]
    pub nonce: Vec<u8>,
    #[serde(with = "b64::opt", default)]
    pub payload: Option<Vec<u8>>,
    #[serde(default)]
    pub erased: bool,
}

impl Event {
    pub fn digest(&self) -> Option<String> {
        let p = self.payload.as_ref()?;
        let mut h = Sha256::new();
        h.update(&self.nonce);
        h.update(p);
        Some(hex::encode(h.finalize()))
    }
}

/// One entry of a chain (`journal` with its events), also the record of the exchange format
/// (`chains/<chain>/<seq>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub chain: String,
    pub seq: i64,
    pub epoch: i64,
    pub prev: String,
    pub committed_at: DateTime<Utc>,
    #[serde(with = "b64")]
    pub body: Vec<u8>,
    pub hash: String,
    pub events: Vec<Event>,
}

/// The parsed body. Unknown fields are kept out; only what the shipper needs is read.
#[derive(Debug, Clone, Deserialize)]
pub struct Body {
    pub v: u32,
    pub chain: String,
    pub epoch: i64,
    pub seq: i64,
    pub prev: String,
    pub committed_at: DateTime<Utc>,
    #[serde(default)]
    pub events: Vec<String>,
    #[serde(default)]
    pub refs: Vec<String>,
}

impl Entry {
    pub fn body(&self) -> Result<Body> {
        serde_json::from_slice(&self.body).with_context(|| format!("entry {}#{}: body is not valid JSON", self.chain, self.seq))
    }

    /// Bytes this entry occupies (body and payloads), used for the flush rule.
    pub fn size(&self) -> u64 {
        (self.body.len() + self.events.iter().map(|e| e.nonce.len() + e.payload.as_ref().map_or(0, |p| p.len())).sum::<usize>()) as u64
    }

    /// Check the entry on its own and against the hash of its predecessor.
    pub fn verify(&self, prev_hash: &str) -> Result<Body> {
        let id = format!("{}#{}", self.chain, self.seq);
        ensure!(sha256_hex(&self.body) == self.hash, "entry {id}: hash does not match its body");
        let b = self.body()?;
        ensure!(b.v == 1, "entry {id}: unknown format version {}", b.v);
        ensure!(
            b.chain == self.chain && b.seq == self.seq && b.epoch == self.epoch,
            "entry {id}: body names another position"
        );
        ensure!(b.prev == self.prev, "entry {id}: prev differs between row and body");
        ensure!(b.committed_at == self.committed_at, "entry {id}: committed_at differs between row and body");
        ensure!(self.prev == prev_hash, "entry {id}: prev does not match the hash of the previous entry");
        ensure!(
            b.events.len() == self.events.len(),
            "entry {id}: {} digests but {} events",
            b.events.len(),
            self.events.len()
        );
        for (i, (d, e)) in b.events.iter().zip(&self.events).enumerate() {
            match e.digest() {
                Some(got) => ensure!(&got == d, "entry {id}: event {i} does not match its digest"),
                None => ensure!(e.erased, "entry {id}: event {i} has no payload and is not marked erased"),
            }
        }
        for r in &b.refs {
            ensure!(r.len() == 64 && r.bytes().all(|c| c.is_ascii_hexdigit()), "entry {id}: ref {r} is not a sha256");
        }
        Ok(b)
    }
}

/// One row of a base: the table and the row as JSON text, exactly as the kernel wrote it (the
/// shipper does not read it).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BaseRow {
    pub table: String,
    pub row: String,
}

/// The base of a chain: its rows at a consistent cut after entry `seq`, without what
/// was purged, and the contents they refer to. A set starts each chain from its base; entries
/// after `seq` follow. Also the record of the exchange format (`base/<chain>.json`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Base {
    pub chain: String,
    pub seq: i64,
    pub epoch: i64,
    /// Hash of entry `seq` (the `prev` of entry `seq + 1`).
    pub hash: String,
    pub committed_at: DateTime<Utc>,
    pub rows: Vec<BaseRow>,
    pub refs: Vec<String>,
    /// The kernel's state digest of these rows, computed by the exporter over the
    /// rows themselves; carried through unread, so a restore can compare against it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl Base {
    pub fn check(&self) -> Result<()> {
        ensure!(self.seq >= 0, "base of {}: seq {}", self.chain, self.seq);
        ensure!(self.hash.len() == 64 && self.hash.bytes().all(|c| c.is_ascii_hexdigit()), "base of {}: hash", self.chain);
        for r in &self.refs {
            ensure!(r.len() == 64 && r.bytes().all(|c| c.is_ascii_hexdigit()), "base of {}: ref {r} is not a sha256", self.chain);
        }
        Ok(())
    }
}

/// Verify consecutive entries of one chain starting after `prev` (hash) and `after` (seq).
/// Returns the hash of the last entry.
pub fn verify_run(entries: &[Entry], after: i64, prev: &str) -> Result<String> {
    let mut seq = after;
    let mut hash = prev.to_string();
    let mut last_at: Option<DateTime<Utc>> = None;
    for e in entries {
        if e.seq != seq + 1 {
            bail!("chain {}: gap after seq {seq} (next is {})", e.chain, e.seq);
        }
        e.verify(&hash)?;
        if let Some(t) = last_at {
            ensure!(e.committed_at > t, "chain {}: committed_at not increasing at seq {}", e.chain, e.seq);
        }
        last_at = Some(e.committed_at);
        seq = e.seq;
        hash = e.hash.clone();
    }
    Ok(hash)
}

/// Build an entry the way `journal_close()` does (used by the stand-in and in tests).
pub fn build_entry(chain: &str, seq: i64, epoch: i64, prev: &str, committed_at: DateTime<Utc>, payloads: &[Vec<u8>], refs: &[String]) -> Entry {
    use chrono::SubsecRound;
    use rand::RngCore;
    let committed_at = committed_at.trunc_subsecs(6);
    let mut events = vec![];
    let mut digests = vec![];
    for p in payloads {
        let mut nonce = vec![0u8; 16];
        rand::thread_rng().fill_bytes(&mut nonce);
        let e = Event {
            nonce,
            payload: Some(p.clone()),
            erased: false,
        };
        digests.push(e.digest().expect("payload"));
        events.push(e);
    }
    let body = serde_json::json!({
        "v": 1, "chain": chain, "epoch": epoch, "seq": seq, "prev": prev,
        "committed_at": committed_at.to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
        "core": "0.12.0", "events": digests, "refs": refs,
    });
    let body = serde_json::to_vec(&body).expect("json");
    Entry {
        chain: chain.into(),
        seq,
        epoch,
        prev: prev.into(),
        committed_at,
        hash: sha256_hex(&body),
        body,
        events,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(n: i64) -> Vec<Entry> {
        let mut prev = GENESIS_PREV.to_string();
        let t0 = Utc::now();
        (0..n)
            .map(|i| {
                let e = build_entry(
                    "t-a",
                    i,
                    1,
                    &prev,
                    t0 + chrono::Duration::microseconds(i),
                    &[format!("{{\"op\":\"put\",\"i\":{i}}}").into_bytes()],
                    &[],
                );
                prev = e.hash.clone();
                e
            })
            .collect()
    }

    #[test]
    fn chain_verifies() {
        let es = run(5);
        assert_eq!(verify_run(&es, -1, GENESIS_PREV).unwrap(), es[4].hash);
    }

    #[test]
    fn gap_is_found() {
        let mut es = run(5);
        es.remove(2);
        assert!(verify_run(&es, -1, GENESIS_PREV).unwrap_err().to_string().contains("gap"));
    }

    #[test]
    fn changed_payload_is_found() {
        let mut es = run(3);
        es[1].events[0].payload = Some(b"{\"op\":\"put\",\"i\":99}".to_vec());
        assert!(verify_run(&es, -1, GENESIS_PREV).unwrap_err().to_string().contains("digest"));
    }

    #[test]
    fn erased_payload_keeps_chain() {
        let mut es = run(3);
        es[1].events[0].payload = None;
        es[1].events[0].erased = true;
        verify_run(&es, -1, GENESIS_PREV).unwrap();
        es[1].events[0].erased = false;
        assert!(verify_run(&es, -1, GENESIS_PREV).is_err());
    }

    #[test]
    fn changed_body_is_found() {
        let mut es = run(3);
        es[2].body[5] ^= 1;
        assert!(verify_run(&es, -1, GENESIS_PREV).is_err());
    }

    #[test]
    fn exchange_record_roundtrips() {
        let es = run(2);
        let s = serde_json::to_string(&es[1]).unwrap();
        let back: Entry = serde_json::from_str(&s).unwrap();
        assert_eq!(back, es[1]);
    }
}
