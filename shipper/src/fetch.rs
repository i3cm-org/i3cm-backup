//! Fetch for a restore: one set of a target into a directory in the exchange format
//! (`manifest.json`, `verify.json`, `base/`, `chains/`, `blobs/`), which `i3cm-server restore
//! --from` reads.
//!
//! Order of checks: first without keys (signed descriptor and head state, manifest chain up to
//! the signed tip, object checksums), then with the set's key (from a holder's identity; none
//! for a plain set): base, entry hash chain from the base on, event digests, content SHA-256.
//! The result and every finding go to `verify.json`; a restore must refuse an export whose
//! `verify.json` says `ok: false` unless told otherwise.

use crate::crypto::{Identity, SetKey};
use crate::journal::{GENESIS_PREV, sha256_hex, verify_run};
use crate::layout::{self, BasePlain, HeadChain, HeadsBody, Manifest, SegmentPlain};
use crate::source::DirSource;
use crate::store::{ObjectStore, Sub};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChainResult {
    pub pseudonym: String,
    pub chain: Option<String>,
    /// The chain starts from a base after this seq (-1: from genesis).
    #[serde(default = "minus_one")]
    pub base_seq: i64,
    pub head_seq: i64,
    pub fetched_to: i64,
    pub hash: String,
    pub complete: bool,
    pub missing_blobs: Vec<String>,
    pub problems: Vec<String>,
}

fn minus_one() -> i64 {
    -1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VerifyReport {
    pub target: String,
    pub set: Option<String>,
    pub encrypted: bool,
    pub fetched_at: DateTime<Utc>,
    pub heads: Option<HeadsBody>,
    pub heads_ok: bool,
    /// Newer objects under `heads/` that did not verify (skipped).
    pub heads_invalid: Vec<String>,
    pub chains: Vec<ChainResult>,
    pub ok: bool,
}

/// A chain asked for by name, also in a later epoch (`<name>-e<n>`).
fn wanted(only: &[String], chain: &str) -> bool {
    only.iter().any(|o| crate::keys::same_lineage(chain, o))
}

/// The current set on a target: valid descriptor and head state, not replaced by another such
/// set (the newest by name if there are several).
pub async fn newest_set(root: Arc<dyn ObjectStore>, trusted: &[String], now: DateTime<Utc>) -> Result<Option<String>> {
    Ok(crate::sets::current(root, trusted, now).await?.pop())
}

/// Fetch all chains of the newest valid signed head state of a set (default: the newest set), or
/// only `only` (by chain name or pseudonym).
#[allow(clippy::too_many_arguments)]
pub async fn fetch(
    root: Arc<dyn ObjectStore>,
    target: &str,
    trusted: &[String],
    identities: &[Identity],
    out: &Path,
    only: &[String],
    set: Option<&str>,
    now: DateTime<Utc>,
) -> Result<VerifyReport> {
    {
        use std::os::unix::fs::DirBuilderExt;
        std::fs::DirBuilder::new().recursive(true).mode(0o700).create(out)?;
    }
    let dir = DirSource::new(out);
    let set = match set {
        Some(s) => Some(s.to_string()),
        None => newest_set(root.clone(), trusted, now).await?,
    };
    let mut heads_invalid = vec![];
    let mut key: Option<SetKey> = None;
    let mut encrypted = false;
    if let Some(s) = &set {
        match crate::sets::descriptor(&*root, s, trusted).await {
            Ok(Some(d)) => {
                encrypted = d.encrypted;
                match crate::sets::reader(&*root, &d, identities).await {
                    Ok(k) => key = Some(k),
                    Err(e) => heads_invalid.push(format!("{e:#}")),
                }
            }
            Ok(None) => heads_invalid.push(format!("set {s} has no descriptor")),
            Err(e) => heads_invalid.push(format!("{e:#}")),
        }
    } else {
        heads_invalid.push(format!("no set with a valid head state on {target}"));
    }
    let store = Sub::new(root.clone(), layout::set_prefix(set.as_deref().unwrap_or("none")));
    let heads = match (&set, &key) {
        (Some(s), Some(_)) => match crate::replicate::latest_heads(&store, s, trusted, now).await {
            Ok((h, inv)) => {
                heads_invalid.extend(inv);
                h.map(|h| h.body)
            }
            Err(e) => {
                heads_invalid.push(format!("{e:#}"));
                None
            }
        },
        _ => None,
    };
    let heads_ok = heads.is_some();
    let store: &dyn ObjectStore = &store;
    let mut results = vec![];
    for hc in heads.as_ref().map(|h| h.chains.clone()).unwrap_or_default() {
        let mut r = ChainResult {
            pseudonym: hc.chain.clone(),
            chain: None,
            base_seq: -1,
            head_seq: hc.last,
            fetched_to: -1,
            hash: GENESIS_PREV.into(),
            complete: false,
            missing_blobs: vec![],
            problems: vec![],
        };
        let k = key.as_ref().expect("heads only with a key");
        let reached = match fetch_chain(store, &hc, k, &dir, &mut r, only).await {
            Ok(reached) => reached,
            Err(e) => {
                r.problems.push(format!("{e:#}"));
                false
            }
        };
        // with --chain: skip only chains known to be others; a chain that failed before its name
        // was known stays in the report (and makes it fail)
        if !only.is_empty() && r.chain.as_ref().is_some_and(|c| !wanted(only, c)) && !only.contains(&r.pseudonym) {
            continue;
        }
        if !reached && r.problems.is_empty() {
            r.problems.push("the manifests do not lead to the signed head state".into());
        }
        if r.fetched_to == hc.last && r.hash != hc.last_entry {
            r.problems.push("last entry hash differs from the signed head state".into());
        }
        if hc.closed
            && let Some(c) = &r.chain
        {
            dir.close_chain(c)?;
        }
        r.complete = reached && r.problems.is_empty() && r.missing_blobs.is_empty() && r.fetched_to == hc.last && r.hash == hc.last_entry;
        results.push(r);
    }
    let all_found = only
        .iter()
        .all(|o| {
            // every epoch of a requested chain complete, and at least one there
            let of = |r: &&ChainResult| r.chain.as_deref().is_some_and(|c| crate::keys::same_lineage(c, o)) || &r.pseudonym == o;
            results.iter().any(|r| of(&r)) && results.iter().filter(of).all(|r| r.complete)
        });
    // without --chain every chain counts; with it the requested ones must all be there and
    // complete (a failed chain whose name stayed unknown is still listed in the report)
    let ok = heads_ok && !results.is_empty() && if only.is_empty() { results.iter().all(|r| r.complete) } else { all_found };
    let report = VerifyReport {
        target: target.into(),
        set: set.clone(),
        encrypted,
        fetched_at: now,
        heads,
        heads_ok,
        heads_invalid,
        chains: results,
        ok,
    };
    let manifest = serde_json::json!({
        "format": "i3cm-journal-export", "v": 2, "source": target, "set": set, "fetched_at": report.fetched_at, "ok": ok,
        "chains": report.chains.iter().filter_map(|c| c.chain.as_ref().map(|n| serde_json::json!({"chain": n, "base": c.base_seq, "head": c.fetched_to, "hash": c.hash, "complete": c.complete}))).collect::<Vec<_>>(),
        "verify": "verify.json",
    });
    crate::source::write_atomic(&out.join("manifest.json"), &serde_json::to_vec_pretty(&manifest)?)?;
    crate::source::write_atomic(&out.join("verify.json"), &serde_json::to_vec_pretty(&report)?)?;
    Ok(report)
}

/// Returns whether the manifest chain reached the signed tip.
async fn fetch_chain(store: &dyn ObjectStore, hc: &HeadChain, sk: &SetKey, dir: &DirSource, r: &mut ChainResult, only: &[String]) -> Result<bool> {
    let p = hc.chain.as_str();
    let keys = store.list(&layout::manifest_prefix(p), None).await?;
    let (mut last, mut mhash, mut ehash) = (-1i64, layout::ZERO.to_string(), GENESIS_PREV.to_string());
    let mut missing: Vec<String> = vec![];
    for k in keys {
        if mhash == hc.manifest {
            break;
        }
        let mbytes = store.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
        let m = Manifest::parse(&mbytes).with_context(|| k.clone())?;
        if m.last > hc.last {
            break;
        }
        m.follows(&mhash, last, &ehash).with_context(|| k.clone())?;
        // contents listed: present and intact, before any key is used
        for b in &m.blobs {
            let bk = layout::blob_key(p, &b.name);
            match store.head(&bk).await? {
                Some(h) if h.sha256.as_deref() == Some(b.sha256.as_str()) => {}
                Some(_) => r.problems.push(format!("{bk}: checksum differs from the manifest")),
                None => r.problems.push(format!("{bk}: listed but missing")),
            }
        }
        if let Some(bref) = &m.base {
            let ct = store.get(&bref.key).await?.with_context(|| format!("base {} missing", bref.key))?;
            anyhow::ensure!(sha256_hex(&ct) == bref.sha256, "base {}: checksum differs from the manifest", bref.key);
            let bp = BasePlain::unpack(&sk.open(&layout::base_context(p, m.last), &ct)?)?;
            let b = &bp.base;
            b.check()?;
            anyhow::ensure!(crate::keys::valid_chain(&b.chain), "base {} names an invalid chain", bref.key);
            anyhow::ensure!(b.seq == m.last && b.hash == m.last_entry, "base {} does not match its manifest", bref.key);
            r.chain = Some(b.chain.clone());
            if !only.is_empty() && !wanted(only, &b.chain) && !only.iter().any(|o| o == p) {
                return Ok(true);
            }
            dir.put_base(b)?;
            for sha in &b.refs {
                let Some(name) = bp.names.get(sha) else {
                    missing.push(sha.clone());
                    continue;
                };
                fetch_blob(store, sk, p, name, sha, dir, r, &mut missing, false).await?;
            }
            r.base_seq = b.seq;
            r.fetched_to = b.seq;
            r.hash = b.hash.clone();
        }
        if let Some(seg) = &m.segment {
            let ct = store.get(&seg.key).await?.with_context(|| format!("segment {} missing", seg.key))?;
            anyhow::ensure!(sha256_hex(&ct) == seg.sha256, "segment {}: checksum differs from the manifest", seg.key);
            let plain = sk.open(&layout::seg_context(p, m.first, m.last), &ct)?;
            let sp = SegmentPlain::unpack(&plain)?;
            anyhow::ensure!(crate::keys::valid_chain(&sp.chain), "segment {} names an invalid chain", seg.key);
            if r.chain.is_none() {
                r.chain = Some(sp.chain.clone());
                if !only.is_empty() && !wanted(only, &sp.chain) && !only.iter().any(|o| o == p) {
                    return Ok(true);
                }
            }
            anyhow::ensure!(r.chain.as_deref() == Some(sp.chain.as_str()), "segment {} belongs to another chain", seg.key);
            anyhow::ensure!(
                sp.entries.first().map(|e| e.seq) == Some(m.first) && sp.entries.last().map(|e| e.seq) == Some(m.last),
                "segment {} does not hold {}..{}",
                seg.key,
                m.first,
                m.last
            );
            let h = verify_run(&sp.entries, last, &ehash)?;
            anyhow::ensure!(h == m.last_entry, "segment {}: last entry hash differs from the manifest", seg.key);
            for e in &sp.entries {
                dir.append(e)?;
                let erased = e.events.iter().any(|x| x.erased);
                for sha in e.body()?.refs {
                    let Some(name) = sp.names.get(&sha) else {
                        missing.push(sha);
                        continue;
                    };
                    fetch_blob(store, sk, p, name, &sha, dir, r, &mut missing, erased).await?;
                }
            }
            r.fetched_to = m.last;
            r.hash = h;
        }
        last = m.last;
        ehash = m.last_entry.clone();
        mhash = layout::manifest_hash(&mbytes);
    }
    missing.sort();
    missing.dedup();
    r.missing_blobs = missing;
    Ok(mhash == hc.manifest)
}

#[allow(clippy::too_many_arguments)]
async fn fetch_blob(store: &dyn ObjectStore, sk: &SetKey, p: &str, name: &str, sha: &str, dir: &DirSource, r: &mut ChainResult, missing: &mut Vec<String>, erased: bool) -> Result<()> {
    let bk = layout::blob_key(p, name);
    match store.get(&bk).await? {
        Some(ct) => {
            let data = sk.open(&layout::blob_context(p, name), &ct)?;
            if sha256_hex(&data) == sha {
                dir.put_blob(&data)?;
            } else {
                r.problems.push(format!("content {sha}: data does not match"));
            }
        }
        None if erased => {}
        None => missing.push(sha.to_string()),
    }
    Ok(())
}
