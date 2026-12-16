//! Fetch for a restore: one set of a target into a directory in the exchange format.
//!
//! ```text
//! DIR/tenants.json                          rows of the newest tenant list of the set
//! DIR/changes/<tenant>/<first seq>.ndjson   the lines of the changes route, gapless, without end line
//! DIR/blobs/<aa>/<bb>/<sha256>              contents, each once, checked
//! DIR/export.json                           {"exportId", "createdAt"}
//! DIR/shipper/verify.json                   findings; a restore refuses `ok: false` unless told otherwise
//! DIR/shipper/contents.ndjson               every content the rows name: present, pending or waived
//! ```
//!
//! Order of checks: first without keys (signed descriptor and head state, manifest chain up to
//! the signed tip, checksums of every record and part), then with the set's key: context of
//! every record and part, the hash chain of the entries, SHA-256 and size of every content.

use crate::crypto::{Identity, SetKey};
use crate::journal::ZERO;
use crate::keys::chain_of;
use crate::layout::{self, HeadChain, HeadsBody, Manifest, ObjRef, TenantList};
use crate::store::{ObjectStore, Sub};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChainResult {
    pub pseudonym: String,
    pub tenant: Option<String>,
    pub head_seq: i64,
    pub fetched_to: i64,
    pub hash: String,
    pub complete: bool,
    pub pending: Vec<String>,
    pub waived: Vec<String>,
    pub problems: Vec<String>,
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

/// The current set on a target: valid descriptor and head state, not replaced by another such
/// set (the newest by name if there are several).
pub async fn newest_set(root: Arc<dyn ObjectStore>, trusted: &[String], now: DateTime<Utc>) -> Result<Option<String>> {
    Ok(crate::sets::current(root, trusted, now).await?.pop())
}

/// A content named by the rows: by a content row that opens, or by a redaction's replacement.
#[derive(Debug, Clone)]
struct Named {
    tenant: String,
    object: String,
    seq: i64,
    sha256: String,
    size: u64,
}

fn named_in(tenant: &str, seq: i64, line: &str, out: &mut Vec<Named>) {
    let Ok(v) = serde_json::from_str::<Value>(line) else { return };
    let row = &v["row"];
    let (table, op) = (v["table"].as_str().unwrap_or_default(), v["op"].as_str().unwrap_or_default());
    let content = if table == "content" && op == "opened" {
        Some((row["objectId"].as_str(), row["sha256"].as_str(), row["size"].as_u64()))
    } else if op == "redacted" {
        let c = &row["summary"]["values"]["content"];
        Some((row["target"].as_str(), c["sha256"].as_str(), c["size"].as_u64()))
    } else {
        None
    };
    if let Some((Some(o), Some(s), Some(n))) = content {
        out.push(Named {
            tenant: tenant.into(),
            object: o.into(),
            seq,
            sha256: s.into(),
            size: n,
        });
    }
}

fn blob_path(out: &Path, sha: &str) -> std::path::PathBuf {
    out.join("blobs").join(&sha[..2]).join(&sha[2..4]).join(sha)
}

/// Fetch all tenants of the newest valid signed head state of a set (default: the current set),
/// or only `only` (tenant id or name).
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
    std::fs::create_dir_all(out.join("shipper"))?;
    let set = match set {
        Some(s) => s.to_string(),
        None => newest_set(root.clone(), trusted, now)
            .await?
            .context("no set with a valid descriptor and head state on the target")?,
    };
    let d = crate::sets::descriptor(&*root, &set, trusted)
        .await?
        .with_context(|| format!("set {set} has no descriptor"))?;
    anyhow::ensure!(d.target == target, "set {set} belongs to target {}, not {target}", d.target);
    let key = crate::sets::reader(&*root, &d, identities).await?;
    let store = Sub::new(root.clone(), layout::set_prefix(&set));
    let (heads, heads_invalid) = crate::replicate::latest_heads(&store, &set, trusted, now).await?;
    let mut rep = VerifyReport {
        target: target.into(),
        set: Some(set.clone()),
        encrypted: d.encrypted,
        fetched_at: now,
        heads: heads.as_ref().map(|h| h.body.clone()),
        heads_ok: heads.is_some(),
        heads_invalid,
        chains: vec![],
        ok: heads.is_some(),
    };
    let Some(h) = heads else {
        write_report(out, &rep)?;
        return Ok(rep);
    };
    // the newest tenant list names the tenants behind the pseudonyms
    let mut rows: Vec<Value> = vec![];
    if let Some(t) = &h.body.tenants {
        let data = store.get(&t.key).await?.with_context(|| format!("{} missing", t.key))?;
        let plain = crate::ship::open_record(&key, t, &data, &layout::tenants_context(&t.key))?;
        let list: TenantList = serde_json::from_slice(&plain)?;
        rows = list.tenants;
    }
    let mut by_p: BTreeMap<String, (String, Value)> = BTreeMap::new();
    for r in &rows {
        if let Some(id) = r["id"].as_str() {
            by_p.insert(key.pseudonym(&chain_of(id)), (id.to_string(), r.clone()));
        }
    }
    let wanted = |id: &str, row: &Value| only.is_empty() || only.iter().any(|o| o == id || row["name"].as_str() == Some(o));
    let mut fetched_rows = vec![];
    let mut contents: Vec<(Named, &'static str)> = vec![];
    for hc in &h.body.chains {
        let (tenant, row) = match by_p.get(&hc.chain) {
            Some(x) => x.clone(),
            None if only.is_empty() => {
                rep.ok = false;
                rep.chains.push(ChainResult {
                    pseudonym: hc.chain.clone(),
                    tenant: None,
                    head_seq: hc.last,
                    fetched_to: 0,
                    hash: ZERO.into(),
                    complete: false,
                    pending: vec![],
                    waived: vec![],
                    problems: vec!["no tenant list names this chain".into()],
                });
                continue;
            }
            None => continue,
        };
        if !wanted(&tenant, &row) {
            continue;
        }
        fetched_rows.push(row);
        let mut r = ChainResult {
            pseudonym: hc.chain.clone(),
            tenant: Some(tenant.clone()),
            head_seq: hc.last,
            fetched_to: 0,
            hash: ZERO.into(),
            complete: false,
            pending: vec![],
            waived: vec![],
            problems: vec![],
        };
        match fetch_chain(&store, hc, &key, &tenant, out, &mut r).await {
            Ok(cs) => contents.extend(cs),
            Err(e) => r.problems.push(format!("{e:#}")),
        }
        r.complete = r.problems.is_empty() && r.pending.is_empty() && r.fetched_to == hc.last;
        rep.ok &= r.problems.is_empty() && r.fetched_to == hc.last;
        rep.chains.push(r);
    }
    crate::state::write_atomic(&out.join("tenants.json"), &serde_json::to_vec_pretty(&serde_json::json!({ "tenants": fetched_rows }))?)?;
    crate::state::write_atomic(
        &out.join("export.json"),
        &serde_json::to_vec_pretty(&serde_json::json!({"exportId": crate::mock::uuid(), "createdAt": now}))?,
    )?;
    let mut lines = vec![];
    for (n, state) in &contents {
        lines.extend(serde_json::to_vec(
            &serde_json::json!({"tenant": n.tenant, "object": n.object, "seq": n.seq, "sha256": n.sha256, "size": n.size, "state": state}),
        )?);
        lines.push(b'\n');
    }
    crate::state::write_atomic(&out.join("shipper/contents.ndjson"), &lines)?;
    write_report(out, &rep)?;
    Ok(rep)
}

fn write_report(out: &Path, rep: &VerifyReport) -> Result<()> {
    crate::state::write_atomic(&out.join("shipper/verify.json"), &serde_json::to_vec_pretty(rep)?)
}

/// Walk the manifests of a chain up to the signed head state, then fetch segments and contents.
async fn fetch_chain(store: &dyn ObjectStore, hc: &HeadChain, key: &SetKey, tenant: &str, out: &Path, r: &mut ChainResult) -> Result<Vec<(Named, &'static str)>> {
    let mut walk: Vec<Manifest> = vec![];
    let (mut last, mut mhash, mut ehash) = (0i64, ZERO.to_string(), ZERO.to_string());
    if hc.last > 0 || hc.manifest != ZERO {
        for k in store.list(&layout::manifest_prefix(&hc.chain), None).await? {
            let bytes = store.get(&k).await?.with_context(|| format!("{k} listed but not found"))?;
            let m = Manifest::parse(&bytes).with_context(|| k.clone())?;
            m.follows(&mhash, last, &ehash).with_context(|| k.clone())?;
            last = m.last;
            ehash = m.last_entry.clone();
            mhash = layout::manifest_hash(&bytes);
            walk.push(m);
            if mhash == hc.manifest {
                break;
            }
        }
        anyhow::ensure!(
            mhash == hc.manifest && last == hc.last && ehash == hc.last_entry,
            "the manifests do not lead to the signed head state"
        );
    }
    let mut listed: BTreeMap<String, ObjRef> = BTreeMap::new();
    let mut waived: BTreeSet<String> = BTreeSet::new();
    let mut named = vec![];
    let dir = out.join("changes").join(tenant);
    std::fs::create_dir_all(&dir)?;
    let mut prev = ZERO.to_string();
    let mut seq = 0;
    for m in &walk {
        for b in &m.blobs {
            listed.insert(b.name.clone(), b.obj(&hc.chain));
        }
        waived.extend(m.waived.iter().cloned());
        let Some(seg) = &m.segment else { continue };
        anyhow::ensure!(m.first == seq + 1, "gap after seq {seq} (next is {})", m.first);
        // line by line into the file: a segment is never held whole
        let path = dir.join(format!("{:020}.ndjson", m.first));
        let tmp = path.with_extension("ndjson.part");
        let mut file = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
        let res = crate::ship::scan_segment(store, key, &hc.chain, m.first, m.last, seg, &prev, &mut |it| {
            if let crate::journal::SegItem::Line { seq, line } = it {
                use std::io::Write;
                named_in(tenant, seq, line, &mut named);
                file.write_all(line.as_bytes())?;
                file.write_all(b"\n")?;
            }
            Ok(())
        })
        .await;
        let res = res.and_then(|h| {
            file.into_inner().map_err(|e| e.into_error())?.sync_all()?;
            std::fs::rename(&tmp, &path)?;
            Ok(h)
        });
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        prev = res?;
        seq = m.last;
    }
    anyhow::ensure!(prev == hc.last_entry, "the entries do not end at the signed hash");
    r.fetched_to = seq;
    r.hash = prev;
    let mut done = vec![];
    for n in named {
        let name = key.blob_name(&chain_of(tenant), &n.sha256);
        let path = blob_path(out, &n.sha256);
        let state = if path.exists() {
            "present"
        } else if let Some(o) = listed.get(&name) {
            // piece by piece into the file, checked against the row before it is named
            use sha2::Digest;
            use std::io::Write;
            if let Some(d) = path.parent() {
                std::fs::create_dir_all(d)?;
            }
            let tmp = path.with_extension("part");
            let mut file = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
            let mut sha = sha2::Sha256::new();
            let mut size = 0u64;
            let res = crate::ship::read_record(store, key, o, &layout::blob_context(&hc.chain, &name), &mut |plain| {
                sha.update(&plain);
                size += plain.len() as u64;
                file.write_all(&plain)?;
                Ok(())
            })
            .await
            .with_context(|| format!("content {} of object {}", name, n.object))
            .and_then(|()| Ok(file.into_inner().map_err(|e| e.into_error())?.sync_all()?));
            if let Err(e) = res {
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
            if hex::encode(sha.finalize()) != n.sha256 || size != n.size {
                let _ = std::fs::remove_file(&tmp);
                anyhow::bail!("content of object {} differs from its row", n.object);
            }
            std::fs::rename(&tmp, &path)?;
            "present"
        } else if waived.contains(&name) {
            r.waived.push(n.object.clone());
            "waived"
        } else {
            r.pending.push(n.object.clone());
            "pending"
        };
        done.push((n, state));
    }
    Ok(done)
}

/// Check a directory in the exchange format without a target: gapless seq per tenant, every
/// file begins with a whole transaction, every content named is there, pending or waived (with
/// `complete`, pending is an error). Returns the findings.
pub fn verify_export(dir: &Path, complete: bool) -> Result<Vec<String>> {
    let mut problems = vec![];
    anyhow::ensure!(dir.join("export.json").exists(), "{} has no export.json", dir.display());
    let states: BTreeMap<String, String> = std::fs::read_to_string(dir.join("shipper/contents.ndjson"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| Some((v["sha256"].as_str()?.to_string(), v["state"].as_str()?.to_string())))
        .collect();
    let changes = dir.join("changes");
    let mut tenants: Vec<_> = std::fs::read_dir(&changes)
        .map(|r| r.filter_map(|e| e.ok()).map(|e| e.path()).collect())
        .unwrap_or_default();
    tenants.sort();
    for t in tenants {
        let tenant = t.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
        let mut files: Vec<_> = std::fs::read_dir(&t)?
            .filter_map(|e| e.ok())
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|x| x == "ndjson"))
            .collect();
        files.sort();
        let mut seq = 0i64;
        for f in files {
            let text = std::fs::read_to_string(&f)?;
            let first: i64 = f.file_stem().and_then(|s| s.to_str()).and_then(|s| s.parse().ok()).unwrap_or(-1);
            let mut head_first = true;
            let mut named = vec![];
            for l in text.lines() {
                match crate::source::parse_line(l) {
                    Ok(crate::source::Line::Head { seq: s, .. }) => {
                        if head_first && s != first {
                            problems.push(format!("{}: named {first}, begins at {s}", f.display()));
                        }
                        if s != seq + 1 {
                            problems.push(format!("{tenant}: gap after seq {seq}"));
                        }
                        seq = s;
                        head_first = false;
                    }
                    Ok(crate::source::Line::Row { seq: s, .. }) if !head_first && s == seq => named_in(&tenant, s, l, &mut named),
                    Ok(_) => problems.push(format!("{}: a line out of place at seq {seq}", f.display())),
                    Err(e) => problems.push(format!("{}: {e}", f.display())),
                }
            }
            for n in named {
                if blob_path(dir, &n.sha256).exists() {
                    continue;
                }
                match states.get(&n.sha256).map(String::as_str) {
                    Some("waived") => {}
                    Some("pending") if !complete => {}
                    _ => problems.push(format!("{tenant}: content of object {} at seq {} is missing", n.object, n.seq)),
                }
            }
        }
    }
    Ok(problems)
}
