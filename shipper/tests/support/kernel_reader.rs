//! What the kernel's `i3cm-server restore` reads from a directory in the exchange format, as a
//! model of its reader (kernel release 0.12.6, `restore.rs`): the same files, the same order, the
//! same checks and the same error ids, without a database. It stands in for the kernel until a
//! restore into a running instance checks the directories a fetch writes.
//!
//! Not modelled: the catalog (tables and columns of the instance), modules, the root room and
//! everything the kernel derives after reading.

#![allow(dead_code)]

use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

/// A refusal of the reader: the kernel's error id and a description.
#[derive(Debug)]
pub struct Refused {
    pub id: &'static str,
    pub what: String,
}

fn refuse<T>(id: &'static str, what: impl Into<String>) -> Result<T, Refused> {
    Err(Refused { id, what: what.into() })
}

/// One tenant as phase rows would write it.
#[derive(Debug)]
pub struct Tenant {
    pub id: String,
    pub name: String,
    /// The last transaction of the directory (the restore's state without `--until`).
    pub last: i64,
    /// The state restored.
    pub until: i64,
    /// Content rows after redactions and purges up to the state: (sha256, size, current).
    pub contents: Vec<(String, u64, bool)>,
    /// Purges and redactions after `--until` (only listed).
    pub later: Vec<i64>,
}

/// `tenants.json` as the route answers it or as its list, without purged tenants.
pub fn tenants(dir: &Path) -> Result<Vec<Value>, Refused> {
    let p = dir.join("tenants.json");
    let Ok(text) = std::fs::read_to_string(&p) else {
        return refuse("restore.bad_input", "cannot read tenants.json");
    };
    let Ok(v) = serde_json::from_str::<Value>(&text) else {
        return refuse("restore.bad_input", "tenants.json is not JSON");
    };
    let list = match v {
        Value::Array(a) => a,
        Value::Object(mut o) => match o.remove("tenants") {
            Some(Value::Array(a)) => a,
            _ => return refuse("restore.bad_input", "tenants.json: no list of tenants"),
        },
        _ => return refuse("restore.bad_input", "tenants.json: no list of tenants"),
    };
    Ok(list.into_iter().filter(|t| t.get("purged").and_then(Value::as_bool) != Some(true)).collect())
}

/// The `exportId` of `export.json`, a UUID.
pub fn origin(dir: &Path) -> Result<String, Refused> {
    let Ok(text) = std::fs::read_to_string(dir.join("export.json")) else {
        return refuse("restore.export_missing", "the directory has no readable export.json");
    };
    let Ok(v) = serde_json::from_str::<Value>(&text) else {
        return refuse("restore.export_missing", "export.json is not JSON");
    };
    match v.get("exportId").and_then(Value::as_str).filter(|s| is_uuid(s)) {
        Some(s) => Ok(s.to_string()),
        None => refuse("restore.export_missing", "export.json without an exportId (a UUID)"),
    }
}

fn is_uuid(s: &str) -> bool {
    let b = s.as_bytes();
    // the hyphenated form, or 32 hex digits (both parse as a UUID)
    let plain = |s: &str| s.len() == 32 && s.chars().all(|c| c.is_ascii_hexdigit());
    (b.len() == 36 && [8, 13, 18, 23].iter().all(|&i| b[i] == b'-') && s.chars().enumerate().all(|(i, c)| [8, 13, 18, 23].contains(&i) || c.is_ascii_hexdigit())) || plain(s)
}

/// A UUID in its canonical form (lower case, with hyphens).
pub fn canonical(s: &str) -> Option<String> {
    let hex: String = if s.len() == 36 && [8, 13, 18, 23].iter().all(|&i| s.as_bytes()[i] == b'-') {
        s.replace('-', "")
    } else {
        s.to_string()
    };
    if hex.len() != 32 || !hex.chars().all(|c| c.is_ascii_hexdigit()) {
        return None;
    }
    let h = hex.to_lowercase();
    Some(format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..]))
}

fn pick(all: &[Value], sel: &str) -> Result<Value, Refused> {
    let found: Vec<&Value> = all.iter().filter(|t| t["id"].as_str() == Some(sel) || t["name"].as_str() == Some(sel)).collect();
    match found.len() {
        0 => refuse("restore.tenant_unknown", format!("no tenant {sel} in tenants.json")),
        1 => Ok(found[0].clone()),
        _ => refuse("restore.tenant_ambiguous", format!("{sel} names more than one tenant")),
    }
}

pub fn valid_sha(s: &str) -> bool {
    s.len() == 64 && s.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
}

pub fn blob_path(dir: &Path, sha: &str) -> Option<PathBuf> {
    valid_sha(sha).then(|| dir.join("blobs").join(&sha[0..2]).join(&sha[2..4]).join(sha))
}

/// Phase rows for the selected tenants (empty: all), as far as the reader goes.
pub fn rows(dir: &Path, select: &[&str], until: Option<i64>) -> Result<Vec<Tenant>, Refused> {
    let all = tenants(dir)?;
    origin(dir)?;
    let mut chosen: Vec<Value> = vec![];
    for s in select {
        let t = pick(&all, s)?;
        if !chosen.iter().any(|c| c["id"] == t["id"]) {
            chosen.push(t);
        }
    }
    if select.is_empty() {
        chosen = all;
    }
    if until.is_some() && chosen.len() > 1 {
        return refuse("restore.until_invalid", "--until restores one tenant");
    }
    chosen.iter().map(|t| stage(dir, t, until)).collect()
}

struct Row {
    seq: i64,
    table: String,
    op: String,
    row: Value,
    closed: bool,
}

fn stage(dir: &Path, t: &Value, until: Option<i64>) -> Result<Tenant, Refused> {
    let Some(id) = t["id"].as_str() else {
        return refuse("restore.bad_input", "a tenant without id");
    };
    let Some(name) = t["name"].as_str() else {
        return refuse("restore.bad_input", "a tenant without name");
    };
    // the kernel parses the id and reads the directory of its canonical form
    let Some(canon) = canonical(id) else {
        return refuse("restore.bad_input", "a tenant without id");
    };
    let base = dir.join("changes").join(canon);
    let Ok(rd) = std::fs::read_dir(&base) else {
        return refuse("restore.bad_input", format!("cannot read {}", base.display()));
    };
    let mut files: Vec<PathBuf> = rd.flatten().map(|e| e.path()).filter(|p| p.extension().is_some_and(|x| x == "ndjson")).collect();
    files.sort();
    let (mut last, mut in_txn) = (0i64, false);
    let mut rows: Vec<Row> = vec![];
    let mut later = vec![];
    for f in &files {
        let text = std::fs::read_to_string(f).map_err(|e| Refused {
            id: "restore.bad_input",
            what: e.to_string(),
        })?;
        for (i, l) in text.lines().enumerate() {
            if l.trim().is_empty() {
                continue;
            }
            let bad = |m: &str| Refused {
                id: "restore.bad_input",
                what: format!("{}:{}: {m}", f.display(), i + 1),
            };
            let v: Value = serde_json::from_str(l).map_err(|_| bad("not a row of changes"))?;
            if v["end"] == true {
                continue;
            }
            let seq = v["seq"].as_i64().ok_or_else(|| bad("a row without seq"))?;
            if v.get("txn").is_some_and(|x| !x.is_null()) {
                if seq != last + 1 {
                    return refuse("restore.gap", format!("expected {}, found {seq}", last + 1));
                }
                last = seq;
                if until.is_some_and(|u| seq > u) {
                    in_txn = false;
                    continue;
                }
                if v["txn"]["id"].as_i64().is_none() {
                    return Err(bad("head without id"));
                }
                in_txn = true;
            } else {
                if seq != last || last == 0 {
                    return refuse("restore.gap", format!("expected {last}, found {seq}"));
                }
                let table = v["table"].as_str().ok_or_else(|| bad("a row without table"))?;
                let op = v["op"].as_str().ok_or_else(|| bad("a row without op"))?;
                if v.get("row").is_none() {
                    return Err(bad("a row without row"));
                }
                if !in_txn {
                    if matches!(op, "purged" | "redacted") {
                        later.push(seq);
                    }
                    continue;
                }
                if !["opened", "closed", "object", "state", "purged", "redacted"].contains(&op) {
                    return Err(bad("unknown op"));
                }
                rows.push(Row {
                    seq,
                    table: table.into(),
                    op: op.into(),
                    row: v["row"].clone(),
                    closed: false,
                });
            }
        }
    }
    if last == 0 {
        return refuse("restore.bad_input", "no transactions for the tenant in the directory");
    }
    let until = until.unwrap_or(last);
    if until > last || until < 1 {
        return refuse("restore.until_invalid", "--until lies outside the transactions of the directory");
    }
    // closed rows end the version they name (content: object and validFrom)
    let closed: BTreeSet<(String, String, String)> = rows
        .iter()
        .filter(|r| r.op == "closed")
        .map(|r| (r.table.clone(), r.row["objectId"].to_string(), r.row["validFrom"].to_string()))
        .collect();
    rows.retain(|r| r.op != "closed");
    for r in &mut rows {
        if r.op == "opened" && closed.contains(&(r.table.clone(), r.row["objectId"].to_string(), r.row["validFrom"].to_string())) {
            r.closed = true;
        }
    }
    // redactions: the values replace those of every earlier version of the object
    let redactions: Vec<(i64, Value)> = rows.iter().filter(|r| r.op == "redacted").map(|r| (r.seq, r.row.clone())).collect();
    for (seq, d) in redactions {
        let target = d["target"].as_str().unwrap_or_default().to_string();
        for (table, patch) in d["summary"]["values"].as_object().into_iter().flatten() {
            for r in rows
                .iter_mut()
                .filter(|r| r.table == *table && r.op == "opened" && r.seq < seq && r.row["objectId"] == target.as_str())
            {
                for (k, v) in patch.as_object().into_iter().flatten() {
                    if r.row.get(k).is_some() {
                        r.row[k] = v.clone();
                    }
                }
            }
        }
    }
    for r in rows.iter().filter(|r| r.table == "content" && r.op == "opened") {
        let sha_ok = r.row["sha256"].as_str().is_some_and(valid_sha);
        if !sha_ok || r.row["size"].as_u64().is_none() {
            return refuse("restore.bad_input", format!("a content row at seq {} names its file wrongly", r.seq));
        }
    }
    // purges: the rows of the purged objects go
    let purged: BTreeSet<String> = rows
        .iter()
        .filter(|r| r.op == "purged")
        .flat_map(|r| r.row["summary"]["ids"].as_array().cloned().unwrap_or_default())
        .filter_map(|v| v.as_str().map(String::from))
        .collect();
    rows.retain(|r| {
        matches!(r.op.as_str(), "purged" | "redacted")
            || !(r.row["objectId"].as_str().is_some_and(|o| purged.contains(o)) || (r.table == "object" && r.row["id"].as_str().is_some_and(|o| purged.contains(o))))
    });
    let mut contents: BTreeMap<(String, u64), bool> = BTreeMap::new();
    for r in rows.iter().filter(|r| r.table == "content" && r.op == "opened") {
        let k = (r.row["sha256"].as_str().unwrap_or_default().to_string(), r.row["size"].as_u64().unwrap_or_default());
        *contents.entry(k).or_default() |= !r.closed;
    }
    Ok(Tenant {
        id: id.into(),
        name: name.into(),
        last,
        until,
        contents: contents.into_iter().map(|((s, n), c)| (s, n, c)).collect(),
        later,
    })
}

/// Phase contents for a tenant: which contents load (present under `blobs/`, size and hash as
/// the row says) and which are missing.
pub fn contents(dir: &Path, t: &Tenant) -> (Vec<String>, Vec<String>) {
    use sha2::Digest;
    let (mut loaded, mut missing) = (vec![], vec![]);
    for (sha, size, _) in &t.contents {
        let ok = blob_path(dir, sha)
            .and_then(|p| std::fs::read(p).ok())
            .is_some_and(|b| b.len() as u64 == *size && hex::encode(sha2::Sha256::digest(&b)) == *sha);
        if ok { loaded.push(sha.clone()) } else { missing.push(sha.clone()) }
    }
    (loaded, missing)
}
