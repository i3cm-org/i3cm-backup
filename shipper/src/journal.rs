//! Entries of a chain, formed by the shipper: one entry per transaction of a tenant.
//!
//! An entry's body is a header line followed by the lines of the transaction exactly as the
//! kernel delivered them (its head line first, then its rows), each ended by `\n`:
//!
//! ```text
//! {"v":3,"seq":7,"txn":1042,"at":"2026-12-07T10:00:00.123456+00:00","prev":"<hash of entry 6>"}
//! {"seq":7,"txn":{...}}
//! {"seq":7,"table":"object","op":"object","row":{...}}
//! ```
//!
//! `hash = sha256(body)`; the first entry of a chain names [`ZERO`] as `prev`. A segment is a
//! header line `{"v":3,"chain":..,"first":..,"last":..}` followed by the bodies of its entries.

use anyhow::{Context, Result, bail, ensure};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

/// `prev` of the first entry of a chain, and the start of every other hash chain.
pub const ZERO: &str = "0000000000000000000000000000000000000000000000000000000000000000";
pub(crate) const ENTRY_PREFIX: &str = "{\"v\":3,\"seq\":";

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
}

/// Commit time of a transaction as the kernel writes it (RFC 3339).
pub fn parse_time(at: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(at).ok().map(|t| t.with_timezone(&Utc))
}

/// Id and time of the transaction at the position of a chain: compared with the head of the
/// transaction read again at that position, to recognise a source that was rolled back or
/// numbered anew.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Anchor {
    pub txn: Value,
    pub at: String,
}

/// One entry: a transaction of a tenant with the hash of the entry before.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    pub seq: i64,
    pub txn: Value,
    pub at: String,
    pub prev: String,
    /// The lines of the transaction as delivered, without their line ends.
    pub lines: Vec<String>,
}

pub fn entry_header(seq: i64, txn: &Value, at: &str, prev: &str) -> String {
    format!("{ENTRY_PREFIX}{seq},\"txn\":{},\"at\":{},\"prev\":\"{prev}\"}}", txn, Value::String(at.to_string()))
}

/// The hash of an entry, line by line (for entries too large to hold).
pub struct EntryHasher(Sha256);

impl EntryHasher {
    pub fn new(header: &str) -> EntryHasher {
        let mut h = Sha256::new();
        h.update(header.as_bytes());
        h.update(b"\n");
        EntryHasher(h)
    }
    pub fn line(&mut self, l: &str) {
        self.0.update(l.as_bytes());
        self.0.update(b"\n");
    }
    pub fn finish(self) -> String {
        hex::encode(self.0.finalize())
    }
}

impl Entry {
    pub fn header(&self) -> String {
        entry_header(self.seq, &self.txn, &self.at, &self.prev)
    }

    pub fn hash(&self) -> String {
        let mut h = EntryHasher::new(&self.header());
        for l in &self.lines {
            h.line(l);
        }
        h.finish()
    }

    /// Bytes of the body (used for the flush rule and the buffer budget).
    pub fn size(&self) -> u64 {
        self.lines.iter().map(|l| l.len() as u64 + 1).sum::<u64>() + 96
    }

    pub fn time(&self) -> Option<DateTime<Utc>> {
        parse_time(&self.at)
    }

    pub fn anchor(&self) -> Anchor {
        Anchor {
            txn: self.txn.clone(),
            at: self.at.clone(),
        }
    }

    pub fn write_body(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(self.header().as_bytes());
        out.push(b'\n');
        for l in &self.lines {
            out.extend_from_slice(l.as_bytes());
            out.push(b'\n');
        }
    }

    /// The entry on its own: its first line is the head of its transaction, every line belongs
    /// to its `seq`, and id and time agree with the head.
    pub fn check(&self) -> Result<()> {
        let id = format!("entry {}", self.seq);
        let head: Value = serde_json::from_str(self.lines.first().with_context(|| format!("{id}: no lines"))?).with_context(|| format!("{id}: head is not JSON"))?;
        ensure!(head["seq"].as_i64() == Some(self.seq), "{id}: head names seq {}", head["seq"]);
        ensure!(head["txn"]["id"] == self.txn, "{id}: head names another transaction");
        ensure!(head["txn"]["at"].as_str() == Some(self.at.as_str()), "{id}: head names another time");
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentHeader {
    pub v: u32,
    pub chain: String,
    pub first: i64,
    pub last: i64,
}

pub fn segment_header(chain: &str, first: i64, last: i64) -> String {
    serde_json::to_string(&SegmentHeader {
        v: 3,
        chain: chain.into(),
        first,
        last,
    })
    .expect("json")
}

/// Plaintext of a segment (before zstd and sealing).
pub fn segment_plain(chain: &str, entries: &[Entry]) -> Vec<u8> {
    let mut out = segment_header(chain, entries.first().map_or(0, |e| e.seq), entries.last().map_or(0, |e| e.seq)).into_bytes();
    out.push(b'\n');
    for e in entries {
        e.write_body(&mut out);
    }
    out
}

/// Read a segment's plaintext: its header and its entries.
pub fn parse_segment(plain: &[u8]) -> Result<(SegmentHeader, Vec<Entry>)> {
    let text = std::str::from_utf8(plain).context("segment is not UTF-8")?;
    let mut lines = text.split('\n');
    let h: SegmentHeader = serde_json::from_str(lines.next().unwrap_or_default()).context("segment header")?;
    ensure!(h.v == 3, "unknown segment version {}", h.v);
    let mut out: Vec<Entry> = vec![];
    for l in lines {
        if l.is_empty() {
            continue;
        }
        if l.starts_with(ENTRY_PREFIX) {
            let v: Value = serde_json::from_str(l).context("entry header")?;
            out.push(Entry {
                seq: v["seq"].as_i64().context("entry header without seq")?,
                txn: v["txn"].clone(),
                at: v["at"].as_str().context("entry header without at")?.to_string(),
                prev: v["prev"].as_str().context("entry header without prev")?.to_string(),
                lines: vec![],
            });
        } else {
            match out.last_mut() {
                Some(e) => e.lines.push(l.to_string()),
                None => bail!("segment line before the first entry"),
            }
        }
    }
    Ok((h, out))
}

/// One item of a segment read as it comes.
pub enum SegItem<'a> {
    /// An entry begins.
    Begin { seq: i64, txn: &'a Value, at: &'a str },
    /// A line of the transaction, as the kernel delivered it.
    Line { seq: i64, line: &'a str },
    /// The entry is complete; its hash.
    End { seq: i64, hash: &'a str },
}

struct Open {
    seq: i64,
    txn: Value,
    at: String,
    hasher: EntryHasher,
    head_checked: bool,
}

/// A segment read as its compressed plaintext comes, without holding it: decompressed, split
/// into lines, and checked like [`parse_segment`] and [`verify_run`] together (header, gapless
/// seq from `first` to `last`, each `prev` the hash of the entry before, each head agreeing with
/// its entry).
pub struct SegmentScan {
    first: i64,
    last: i64,
    expect: i64,
    prev: String,
    header_seen: bool,
    cur: Option<Open>,
    dec: zstd::stream::raw::Decoder<'static>,
    /// Decompressed bytes not yet ended by a line end (at most one line).
    pending: Vec<u8>,
    out: Vec<u8>,
    /// The most bytes held at once (decoded and pending; tests of the memory bound).
    pub max_held: usize,
}

/// Decompressed bytes produced per step: a part of any size is decoded in steps of this many.
const SCAN_STEP: usize = 128 << 10;

type Sink<'s> = dyn FnMut(SegItem<'_>) -> Result<()> + Send + 's;

impl SegmentScan {
    /// A segment from `first` to `last` whose first entry follows the entry with hash `prev`.
    pub fn new(first: i64, last: i64, prev: &str) -> Result<SegmentScan> {
        Ok(SegmentScan {
            first,
            last,
            expect: first,
            prev: prev.to_string(),
            header_seen: false,
            cur: None,
            dec: zstd::stream::raw::Decoder::new()?,
            pending: vec![],
            out: vec![0; SCAN_STEP],
            max_held: 0,
        })
    }

    /// Compressed bytes, in order. They are decoded in steps of at most [`SCAN_STEP`] bytes,
    /// each split into lines at once: however well a part compresses, no more than a step and
    /// one line are held.
    pub fn push(&mut self, packed: &[u8], f: &mut Sink<'_>) -> Result<()> {
        use zstd::stream::raw::{InBuffer, Operation, OutBuffer};
        let mut input = InBuffer::around(packed);
        loop {
            let mut out = std::mem::take(&mut self.out);
            let n = {
                let mut ob = OutBuffer::around(&mut out[..]);
                self.dec.run(&mut input, &mut ob).context("segment is not zstd")?;
                ob.pos()
            };
            let res = self.take_lines(&out[..n], f);
            self.out = out;
            res?;
            // all input taken and the decoder had room left: nothing more comes from this piece
            if input.pos == packed.len() && n < SCAN_STEP {
                return Ok(());
            }
        }
    }

    fn take_lines(&mut self, decoded: &[u8], f: &mut Sink<'_>) -> Result<()> {
        self.max_held = self.max_held.max(decoded.len() + self.pending.len());
        let mut start = 0;
        for (i, b) in decoded.iter().enumerate() {
            if *b == b'\n' {
                if self.pending.is_empty() {
                    self.line(&decoded[start..i], f)?;
                } else {
                    let mut l = std::mem::take(&mut self.pending);
                    l.extend_from_slice(&decoded[start..i]);
                    self.line(&l, f)?;
                }
                start = i + 1;
            }
        }
        self.pending.extend_from_slice(&decoded[start..]);
        Ok(())
    }

    fn end_entry(&mut self, f: &mut Sink<'_>) -> Result<()> {
        if let Some(o) = self.cur.take() {
            ensure!(o.head_checked, "entry {}: no lines", o.seq);
            let hash = o.hasher.finish();
            f(SegItem::End { seq: o.seq, hash: &hash })?;
            self.prev = hash;
        }
        Ok(())
    }

    fn line(&mut self, raw: &[u8], f: &mut Sink<'_>) -> Result<()> {
        let l = std::str::from_utf8(raw).context("segment is not UTF-8")?;
        if !self.header_seen {
            let h: SegmentHeader = serde_json::from_str(l).context("segment header")?;
            ensure!(h.v == 3, "unknown segment version {}", h.v);
            ensure!(
                h.first == self.first && h.last == self.last,
                "segment header names {}..{}, the manifest {}..{}",
                h.first,
                h.last,
                self.first,
                self.last
            );
            self.header_seen = true;
            return Ok(());
        }
        if l.is_empty() {
            return Ok(());
        }
        if l.starts_with(ENTRY_PREFIX) {
            self.end_entry(f)?;
            let v: Value = serde_json::from_str(l).context("entry header")?;
            let seq = v["seq"].as_i64().context("entry header without seq")?;
            if seq != self.expect {
                bail!("gap after seq {} (next is {seq})", self.expect - 1);
            }
            ensure!(seq <= self.last, "entry {seq} beyond the segment's last {}", self.last);
            let prev = v["prev"].as_str().context("entry header without prev")?;
            ensure!(prev == self.prev, "entry {seq}: prev does not match the hash of the previous entry");
            let at = v["at"].as_str().context("entry header without at")?.to_string();
            let txn = v["txn"].clone();
            self.expect = seq + 1;
            let o = Open {
                seq,
                hasher: EntryHasher::new(&entry_header(seq, &txn, &at, prev)),
                txn,
                at,
                head_checked: false,
            };
            f(SegItem::Begin { seq, txn: &o.txn, at: &o.at })?;
            self.cur = Some(o);
            return Ok(());
        }
        let o = self.cur.as_mut().context("segment line before the first entry")?;
        if !o.head_checked {
            let id = format!("entry {}", o.seq);
            let head: Value = serde_json::from_str(l).with_context(|| format!("{id}: head is not JSON"))?;
            ensure!(head["seq"].as_i64() == Some(o.seq), "{id}: head names seq {}", head["seq"]);
            ensure!(head["txn"]["id"] == o.txn, "{id}: head names another transaction");
            ensure!(head["txn"]["at"].as_str() == Some(o.at.as_str()), "{id}: head names another time");
            o.head_checked = true;
        }
        o.hasher.line(l);
        f(SegItem::Line { seq: o.seq, line: l })
    }

    /// The end of the record: returns the hash of the last entry.
    pub fn finish(mut self, f: &mut Sink<'_>) -> Result<String> {
        self.push(&[], f)?;
        let rest = std::mem::take(&mut self.pending);
        if !rest.is_empty() {
            self.line(&rest, f)?;
        }
        ensure!(self.header_seen, "segment without header");
        self.end_entry(f)?;
        ensure!(self.expect == self.last + 1, "segment ends at {}, its manifest names {}", self.expect - 1, self.last);
        Ok(self.prev)
    }
}

/// Verify consecutive entries of one chain starting after `after` (seq) and `prev` (hash).
/// Returns the hash of the last entry.
pub fn verify_run(entries: &[Entry], after: i64, prev: &str) -> Result<String> {
    let mut seq = after;
    let mut hash = prev.to_string();
    for e in entries {
        if e.seq != seq + 1 {
            bail!("gap after seq {seq} (next is {})", e.seq);
        }
        ensure!(e.prev == hash, "entry {}: prev does not match the hash of the previous entry", e.seq);
        e.check()?;
        seq = e.seq;
        hash = e.hash();
    }
    Ok(hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(n: i64) -> Vec<Entry> {
        let mut prev = ZERO.to_string();
        (1..=n)
            .map(|i| {
                let at = format!("2026-12-07T10:00:{i:02}.000001+00:00");
                let e = Entry {
                    seq: i,
                    txn: Value::from(1000 + i),
                    at: at.clone(),
                    prev: prev.clone(),
                    lines: vec![
                        format!("{{\"seq\":{i},\"txn\":{{\"at\":\"{at}\",\"id\":{}}}}}", 1000 + i),
                        format!("{{\"seq\":{i},\"table\":\"object\",\"op\":\"object\",\"row\":{{\"id\":\"x\"}}}}"),
                    ],
                };
                prev = e.hash();
                e
            })
            .collect()
    }

    #[test]
    fn chain_verifies_and_segment_roundtrips() {
        let es = run(5);
        assert_eq!(verify_run(&es, 0, ZERO).unwrap(), es[4].hash());
        let plain = segment_plain("t-a", &es);
        let (h, back) = parse_segment(&plain).unwrap();
        assert_eq!((h.first, h.last, h.chain.as_str()), (1, 5, "t-a"));
        assert_eq!(back, es);
    }

    #[test]
    fn gap_and_changes_are_found() {
        let mut es = run(5);
        es.remove(2);
        assert!(verify_run(&es, 0, ZERO).unwrap_err().to_string().contains("gap"));
        let mut es = run(3);
        es[1].lines[1].push(' ');
        assert!(verify_run(&es, 0, ZERO).is_err(), "a changed line changes the hash");
        let mut es = run(3);
        es[0].at = "2026-12-07T11:00:00+00:00".into();
        assert!(verify_run(&es, 0, ZERO).is_err(), "head and header disagree");
    }

    #[test]
    fn segment_scanned_in_pieces_is_the_same() {
        let es = run(5);
        let packed = zstd::encode_all(&segment_plain("t-a", &es)[..], 3).unwrap();
        for step in [1usize, 7, 100, packed.len()] {
            let mut sc = SegmentScan::new(1, 5, ZERO).unwrap();
            let mut lines = vec![];
            let mut ends = vec![];
            let mut sink = |it: SegItem<'_>| {
                match it {
                    SegItem::Line { line, .. } => lines.push(line.to_string()),
                    SegItem::End { hash, .. } => ends.push(hash.to_string()),
                    SegItem::Begin { .. } => {}
                }
                Ok(())
            };
            for c in packed.chunks(step) {
                sc.push(c, &mut sink).unwrap();
            }
            let last = sc.finish(&mut sink).unwrap();
            assert_eq!(last, es[4].hash());
            assert_eq!(ends, es.iter().map(|e| e.hash()).collect::<Vec<_>>());
            assert_eq!(lines, es.iter().flat_map(|e| e.lines.clone()).collect::<Vec<_>>());
        }
        // a segment that compresses very well is never held whole
        let big: Vec<Entry> = {
            let mut prev = ZERO.to_string();
            (1..=3)
                .map(|i| {
                    let at = format!("2026-12-07T10:00:{i:02}.000001+00:00");
                    let mut lines = vec![format!("{{\"seq\":{i},\"txn\":{{\"at\":\"{at}\",\"id\":{}}}}}", 1000 + i)];
                    let pad = "a".repeat(1000);
                    lines.extend((0..4000).map(|_| format!("{{\"seq\":{i},\"table\":\"t\",\"op\":\"opened\",\"row\":{{\"x\":\"{pad}\"}}}}")));
                    let e = Entry {
                        seq: i,
                        txn: Value::from(1000 + i),
                        at,
                        prev: prev.clone(),
                        lines,
                    };
                    prev = e.hash();
                    e
                })
                .collect()
        };
        let plain = segment_plain("t-a", &big);
        let packed = zstd::encode_all(&plain[..], 3).unwrap();
        assert!(plain.len() > 100 * packed.len(), "{} from {}", plain.len(), packed.len());
        let mut sc = SegmentScan::new(1, 3, ZERO).unwrap();
        let mut n = 0usize;
        sc.push(&packed, &mut |it| {
            if let SegItem::Line { .. } = it {
                n += 1;
            }
            Ok(())
        })
        .unwrap();
        assert!(sc.max_held <= (128 << 10) + 2048, "held {} bytes at once", sc.max_held);
        assert_eq!(sc.finish(&mut |_| Ok(())).unwrap(), big[2].hash());
        assert!(n > 10_000);

        // another predecessor, or a segment cut short, is refused
        let mut sc = SegmentScan::new(1, 5, &"f".repeat(64)).unwrap();
        assert!(sc.push(&packed, &mut |_| Ok(())).is_err());
        let short = zstd::encode_all(&segment_plain("t-a", &es[..4])[..], 3).unwrap();
        let mut sc = SegmentScan::new(1, 5, ZERO).unwrap();
        assert!(sc.push(&short, &mut |_| Ok(())).is_err() || sc.finish(&mut |_| Ok(())).is_err());
    }

    #[test]
    fn hashing_line_by_line_is_the_same() {
        let e = &run(2)[1];
        let mut h = EntryHasher::new(&e.header());
        for l in &e.lines {
            h.line(l);
        }
        assert_eq!(h.finish(), e.hash());
        let mut body = vec![];
        e.write_body(&mut body);
        assert_eq!(sha256_hex(&body), e.hash());
    }
}
