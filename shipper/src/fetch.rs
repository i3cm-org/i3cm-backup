//! Fetch for a restore: one set of a target into a directory in the exchange format that the
//! kernel's `i3cm-server restore --from DIR` reads.
//!
//! ```text
//! DIR/tenants.json                          rows of the newest tenant list of the set, for the
//!                                           tenants fetched
//! DIR/changes/<tenant>/<first seq>.ndjson   the lines of the changes route up to the state,
//!                                           from seq 1, gapless, without end line; 20 digits;
//!                                           <tenant> is the id as a canonical UUID
//! DIR/blobs/<aa>/<bb>/<sha256>              contents, each once, there only when whole and checked
//! DIR/export.json                           {"exportId", "createdAt"}: the id of the directory
//! DIR/shipper/fetch.json                    set, filter, state per tenant, phases
//! DIR/shipper/verify.json                   findings; an export with `ok: false` is not restored
//!                                           without a decision
//! DIR/shipper/contents.ndjson               every content the rows name: present, pending,
//!                                           waived or skipped (with the reason)
//! DIR/shipper/later/<tenant>.ndjson         transactions after the state with a redaction or purge
//! DIR/shipper/tmp/                          contents being written
//! DIR/shipper/lock                          held by the run that writes
//! ```
//!
//! The restore reads nothing under `shipper/`. Everything is plain text of the tenants: the
//! directories are created with mode 0700 and the files with 0600.
//!
//! Two phases: `rows` writes everything but the contents; `contents` fetches the contents still
//! pending, those current at the state first, then the others from new to old, and can be cut
//! short and run again. `all` does both. A content the restore never loads (its object was
//! purged, or a redaction replaced it, up to the state) is skipped, not fetched.
//!
//! Order of checks: first without keys (signed descriptor and head state, manifest chain up to
//! the signed tip, checksums of every record and part), then with the set's key: context of
//! every record and part, the hash chain of the entries, SHA-256 and size of every content.

use crate::crypto::{Identity, SetKey};
use crate::journal::ZERO;
use crate::keys::{canonical_uuid, chain_of};
use crate::layout::{self, HeadChain, HeadsBody, Manifest, ObjRef, TenantList};
use crate::store::{ObjectStore, Sub};
use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// At most this many object ids per list in a report; the full lists are in `contents.ndjson`.
pub const EXAMPLES: usize = 20;
/// At most this many findings of `verify_export`; then a count of the rest.
pub const MAX_FINDINGS: usize = 1000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ChainResult {
    pub pseudonym: String,
    pub tenant: Option<String>,
    pub head_seq: i64,
    /// The entries checked (up to `head_seq` when the chain is whole).
    #[serde(default)]
    pub verified_to: i64,
    /// The state: the last `seq` written under `changes/`.
    pub fetched_to: i64,
    /// Transactions after the state with a redaction or purge (in `shipper/later/`).
    #[serde(default)]
    pub later: Vec<i64>,
    pub hash: String,
    pub complete: bool,
    /// Contents not yet fetched: their number, and some of their objects.
    #[serde(default)]
    pub pending_count: usize,
    pub pending: Vec<String>,
    /// Contents that will not come (waived in the set): their number, and some of their objects.
    #[serde(default)]
    pub waived_count: usize,
    pub waived: Vec<String>,
    /// Contents the restore never loads (purged or replaced up to the state), not fetched: their
    /// number, and some of them with the reason.
    #[serde(default)]
    pub skipped_count: usize,
    #[serde(default)]
    pub skipped: Vec<String>,
    /// Problems of the rows: their number, and the first few.
    #[serde(default)]
    pub problem_count: usize,
    pub problems: Vec<String>,
    /// Contents that could not be fetched in the last run of phase contents (they stay pending):
    /// their number, and the first few.
    #[serde(default)]
    pub content_problem_count: usize,
    #[serde(default)]
    pub content_problems: Vec<String>,
}

impl ChainResult {
    fn new(pseudonym: &str, tenant: Option<String>, head_seq: i64) -> ChainResult {
        ChainResult {
            pseudonym: pseudonym.into(),
            tenant,
            head_seq,
            verified_to: 0,
            fetched_to: 0,
            later: vec![],
            hash: ZERO.into(),
            complete: false,
            pending_count: 0,
            pending: vec![],
            waived_count: 0,
            waived: vec![],
            skipped_count: 0,
            skipped: vec![],
            problem_count: 0,
            problems: vec![],
            content_problem_count: 0,
            content_problems: vec![],
        }
    }

    fn problem(&mut self, s: String) {
        note(&mut self.problems, &mut self.problem_count, s);
    }
}

/// Count a message and keep it while fewer than [`EXAMPLES`] are kept.
fn note(list: &mut Vec<String>, count: &mut usize, s: String) {
    *count += 1;
    if list.len() < EXAMPLES {
        list.push(s);
    }
}

/// A tenant of the set that is not in the directory.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LeftOut {
    pub tenant: String,
    pub reason: String,
    /// It was asked for by `--tenant`: the export lacks what was asked (`ok: false`).
    pub named: bool,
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
    /// Findings that concern the whole set (descriptor, head states).
    #[serde(default)]
    pub findings: Vec<String>,
    /// Tenants of the set that are not in the directory, and why.
    #[serde(default)]
    pub left_out: Vec<LeftOut>,
    pub ok: bool,
}

/// The current set on a target: valid descriptor and head state, not replaced by another such
/// set (the newest by name if there are several).
pub async fn newest_set(root: Arc<dyn ObjectStore>, trusted: &[String], now: DateTime<Utc>) -> Result<Option<String>> {
    Ok(crate::sets::current(root, trusted, now).await?.pop())
}

/// Which part of the tenants a run fetches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    /// Tenant list and every row up to the state; no contents.
    Rows,
    /// The contents still pending in a directory phase rows wrote.
    Contents,
    /// Both.
    All,
}

impl std::str::FromStr for Phase {
    type Err = anyhow::Error;
    fn from_str(s: &str) -> Result<Phase> {
        match s {
            "rows" => Ok(Phase::Rows),
            "contents" => Ok(Phase::Contents),
            "all" => Ok(Phase::All),
            _ => anyhow::bail!("phase is rows, contents or all, not {s}"),
        }
    }
}

/// Where the rows of a tenant end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Until {
    /// This `seq` (one tenant only).
    Seq(i64),
    /// Per tenant the largest `seq` s such that every transaction up to s is no later than this.
    Time(DateTime<Utc>),
}

/// What to fetch.
pub struct Request<'a> {
    /// The name of the target read (a target or a replica of the configuration).
    pub target: String,
    /// The instance the set must belong to (from the configuration); `None`: not compared.
    pub instance: Option<String>,
    /// Further target names the set's descriptor may name: for a replica, the targets it is
    /// filled from.
    pub via: Vec<String>,
    pub trusted: Vec<String>,
    pub identities: &'a [Identity],
    pub out: PathBuf,
    /// Tenant ids or names of the tenant list; empty: every tenant of the set.
    pub tenants: Vec<String>,
    /// The set; default: the current one.
    pub set: Option<String>,
    pub until: Option<Until>,
    pub phase: Phase,
    /// Stop after this many downloads (phases contents and all): a run in portions, or a test
    /// of a run cut short.
    pub max_contents: Option<usize>,
    pub now: DateTime<Utc>,
}

impl<'a> Request<'a> {
    pub fn new(target: &str, trusted: &[String], identities: &'a [Identity], out: &Path, now: DateTime<Utc>) -> Request<'a> {
        Request {
            target: target.into(),
            instance: None,
            via: vec![],
            trusted: trusted.to_vec(),
            identities,
            out: out.to_path_buf(),
            tenants: vec![],
            set: None,
            until: None,
            phase: Phase::All,
            max_contents: None,
            now,
        }
    }
}

/// `shipper/fetch.json`: what was fetched from where, the filter, the state per tenant, the phases.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FetchRecord {
    pub instance: String,
    pub target: String,
    pub set: String,
    pub drone: String,
    pub encrypted: bool,
    /// The signed head state the rows were fetched against.
    pub heads_at: DateTime<Utc>,
    pub heads_n: u64,
    pub filter: Filter,
    pub tenants: Vec<FetchedTenant>,
    pub phases: Phases,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Filter {
    pub tenants: Vec<String>,
    pub until: Option<i64>,
    pub until_time: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct FetchedTenant {
    /// The id as the tenant list gives it.
    pub id: String,
    pub name: Option<String>,
    pub pseudonym: String,
    /// The last `seq` under `changes/` (0: the tenant is left out, see `left_out`).
    pub state: i64,
    pub head_seq: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub left_out: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Phases {
    pub rows: Option<DateTime<Utc>>,
    pub contents: Option<DateTime<Utc>>,
    /// No content is pending any more.
    pub complete: bool,
    /// The head state the last run of phase contents read the set's listing from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub contents_heads_n: Option<u64>,
}

/// A line of `shipper/contents.ndjson`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct ContentLine {
    pub tenant: String,
    pub object: String,
    pub seq: i64,
    pub sha256: String,
    pub size: u64,
    /// The content is current at the state (fetched first).
    pub current: bool,
    /// `present`, `pending`, `waived` or `skipped`.
    pub state: String,
    /// Why a content is skipped: `purged` or `replaced`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

// ---- files of the directory: private, written whole -------------------------------------------

/// A directory and its missing parents, mode 0700.
fn private_dir(p: &Path) -> Result<()> {
    use std::os::unix::fs::DirBuilderExt;
    std::fs::DirBuilder::new().recursive(true).mode(0o700).create(p).with_context(|| p.display().to_string())
}

/// A new file, mode 0600; refused if the name exists.
fn new_file(p: &Path) -> Result<std::io::BufWriter<std::fs::File>> {
    use std::os::unix::fs::OpenOptionsExt;
    let f = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(p)
        .with_context(|| p.display().to_string())?;
    Ok(std::io::BufWriter::new(f))
}

/// Flush and sync a file written with [`new_file`].
fn finish(f: std::io::BufWriter<std::fs::File>) -> Result<()> {
    f.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    Ok(())
}

fn sync_dir(p: &Path) {
    if let Ok(d) = std::fs::File::open(p) {
        let _ = d.sync_all();
    }
}

/// Put a finished file or directory in place and make the rename durable.
fn put_in_place(from: &Path, to: &Path) -> Result<()> {
    std::fs::rename(from, to).with_context(|| to.display().to_string())?;
    if let Some(d) = to.parent() {
        sync_dir(d);
    }
    Ok(())
}

/// Remove what earlier runs that were cut short left behind: `shipper/tmp/`, and the temporary
/// files and directories of this module (named `.<name>.part` or `.<name>.tmp`) in the directory,
/// `shipper/`, `shipper/later/` and `changes/`. Only the holder of the lock calls it.
fn clean_leftovers(out: &Path, _held: &DirLock) {
    let tmp = out.join("shipper/tmp");
    if let Ok(rd) = std::fs::read_dir(&tmp) {
        for e in rd.flatten() {
            let _ = std::fs::remove_file(e.path());
        }
    }
    for d in [out.to_path_buf(), out.join("shipper"), out.join("shipper/later"), out.join("changes")] {
        let Ok(rd) = std::fs::read_dir(&d) else { continue };
        for e in rd.flatten() {
            let name = e.file_name().to_string_lossy().to_string();
            if !(name.starts_with('.') && (name.ends_with(".part") || name.ends_with(".tmp"))) {
                continue;
            }
            let p = e.path();
            let _ = if p.is_dir() { std::fs::remove_dir_all(&p) } else { std::fs::remove_file(&p) };
        }
    }
}

/// A name for a temporary file of this run: no other run writes to it.
fn run_tmp(dir: &Path, base: &str) -> PathBuf {
    dir.join(format!(".{base}.{}-{}.part", std::process::id(), &crate::keys::new_uuid()[..8]))
}

fn write_json(path: &Path, v: &impl Serialize) -> Result<()> {
    private_dir(path.parent().context("path without parent")?)?;
    crate::state::write_atomic(path, &serde_json::to_vec_pretty(v)?)
}

/// The run's hold on the directory: one writer at a time.
pub struct DirLock(#[allow(dead_code)] std::fs::File);

fn lock(out: &Path) -> Result<DirLock> {
    use std::os::unix::fs::OpenOptionsExt;
    private_dir(&out.join("shipper"))?;
    let p = out.join("shipper/lock");
    let f = std::fs::OpenOptions::new().create(true).truncate(false).write(true).mode(0o600).open(&p)?;
    f.try_lock()
        .map_err(|_| anyhow::anyhow!("another fetch writes into {} ({} is locked)", out.display(), p.display()))?;
    Ok(DirLock(f))
}

fn valid_sha(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|c| matches!(c, b'0'..=b'9' | b'a'..=b'f'))
}

/// Where a content lies in the directory; `None` for a name that is no SHA-256.
pub fn blob_path(out: &Path, sha: &str) -> Option<PathBuf> {
    valid_sha(sha).then(|| out.join("blobs").join(&sha[..2]).join(&sha[2..4]).join(sha))
}

/// Up to [`EXAMPLES`] distinct entries.
fn push_example(v: &mut Vec<String>, s: &str) {
    if v.len() < EXAMPLES && !v.iter().any(|x| x == s) {
        v.push(s.to_string());
    }
}

// ---- the run ----------------------------------------------------------------------------------

/// Fetch as asked.
pub async fn run(root: Arc<dyn ObjectStore>, r: &Request<'_>) -> Result<VerifyReport> {
    match r.phase {
        Phase::Rows => Ok(rows(root, r).await?.0),
        Phase::Contents => {
            anyhow::ensure!(
                r.tenants.is_empty() && r.until.is_none(),
                "phase contents takes the tenants and states of phase rows: leave out the tenants and the state"
            );
            contents(root, r, None).await
        }
        Phase::All => {
            let (rep, held) = rows(root.clone(), r).await?;
            if rep.heads.is_none() {
                return Ok(rep);
            }
            contents(root, r, held).await
        }
    }
}

/// Fetch all tenants of the newest valid signed head state of a set (default: the current set),
/// or only `only` (tenant id or name), rows and contents.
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
    let mut r = Request::new(target, trusted, identities, out, now);
    r.tenants = only.to_vec();
    r.set = set.map(String::from);
    run(root, &r).await
}

/// A set opened for reading: descriptor, key, newest valid head state, and what does not fit.
struct Opened {
    set: String,
    descriptor: layout::SetDescriptor,
    key: SetKey,
    store: Sub,
    heads: Option<crate::replicate::Heads>,
    heads_invalid: Vec<String>,
    findings: Vec<String>,
}

async fn open(root: Arc<dyn ObjectStore>, r: &Request<'_>, set: Option<&str>) -> Result<Opened> {
    let set = match set {
        Some(s) => s.to_string(),
        None => newest_set(root.clone(), &r.trusted, r.now)
            .await?
            .context("no set with a valid descriptor and head state on the target")?,
    };
    let d = crate::sets::descriptor(&*root, &set, &r.trusted)
        .await?
        .with_context(|| format!("set {set} has no descriptor"))?;
    let key = crate::sets::reader(&*root, &d, r.identities).await?;
    let store = Sub::new(root.clone(), layout::set_prefix(&set));
    let (heads, heads_invalid) = crate::replicate::latest_heads(&store, &set, &r.trusted, r.now).await?;
    // whose set this is: the descriptor and the head state against the target read (or the
    // targets a replica is filled from) and the instance expected
    let mut findings = vec![];
    if d.target != r.target && !r.via.contains(&d.target) {
        findings.push(format!(
            "the descriptor of set {set} names target {}, not {} or a target it is filled from",
            d.target, r.target
        ));
    }
    if let Some(i) = &r.instance
        && d.instance != *i
    {
        findings.push(format!("the descriptor of set {set} names instance {}, not {i}", d.instance));
    }
    if let Some(h) = &heads
        && (h.body.target != d.target || h.body.instance != d.instance || h.body.drone != d.drone)
    {
        findings.push(format!("the head state {} names another target, instance or drone than the descriptor", h.key));
    }
    Ok(Opened {
        set,
        descriptor: d,
        key,
        store,
        heads,
        heads_invalid,
        findings,
    })
}

fn report(r: &Request<'_>, o: &Opened) -> VerifyReport {
    VerifyReport {
        target: r.target.clone(),
        set: Some(o.set.clone()),
        encrypted: o.descriptor.encrypted,
        fetched_at: r.now,
        heads: o.heads.as_ref().map(|h| h.body.clone()),
        heads_ok: o.heads.is_some(),
        heads_invalid: o.heads_invalid.clone(),
        chains: vec![],
        findings: o.findings.clone(),
        left_out: vec![],
        ok: false,
    }
}

/// Whether the report holds nothing against restoring the export.
fn settle(rep: &mut VerifyReport) {
    for c in &mut rep.chains {
        c.complete = c.problems.is_empty() && c.content_problems.is_empty() && c.pending_count == 0 && c.verified_to == c.head_seq;
    }
    rep.ok = rep.heads_ok
        && rep.heads_invalid.is_empty()
        && rep.findings.is_empty()
        && rep.left_out.iter().all(|l| !l.named)
        && rep
            .chains
            .iter()
            .all(|c| c.problems.is_empty() && c.content_problems.is_empty() && c.verified_to == c.head_seq);
}

/// The newest tenant list of a set.
async fn tenant_rows(o: &Opened, h: &HeadsBody) -> Result<Vec<Value>> {
    let Some(t) = &h.tenants else { return Ok(vec![]) };
    let data = o.store.get(&t.key).await?.with_context(|| format!("{} missing", t.key))?;
    let plain = crate::ship::open_record(&o.key, t, &data, &layout::tenants_context(&t.key))?;
    Ok(serde_json::from_slice::<TenantList>(&plain)?.tenants)
}

/// Phase rows: tenant list, rows up to the state, `export.json`, and every content named.
/// Refused, before anything is written, for a directory that holds a fetch, a tenant that is
/// unknown or ambiguous, and a state that does not fit. Returns the hold on the directory.
async fn rows(root: Arc<dyn ObjectStore>, r: &Request<'_>) -> Result<(VerifyReport, Option<DirLock>)> {
    let out = &r.out;
    anyhow::ensure!(
        !out.join("export.json").exists() && !out.join("shipper/fetch.json").exists(),
        "{} holds a fetch already: phase rows runs once per directory",
        out.display()
    );
    let o = open(root, r, r.set.as_deref()).await?;
    let mut rep = report(r, &o);
    let Some(h) = &o.heads else {
        let held = start(out)?;
        settle(&mut rep);
        write_json(&out.join("shipper/verify.json"), &rep)?;
        return Ok((rep, Some(held)));
    };
    let rows = tenant_rows(&o, &h.body).await?;
    // the tenants asked for, each named by exactly one row of the list
    let mut chosen: BTreeSet<String> = BTreeSet::new();
    for sel in &r.tenants {
        let hits: Vec<&str> = rows
            .iter()
            .filter(|t| t["id"].as_str() == Some(sel) || t["name"].as_str() == Some(sel))
            .filter_map(|t| t["id"].as_str())
            .collect();
        match hits.as_slice() {
            [] => anyhow::bail!("no tenant {sel} in the tenant list of set {}", o.set),
            [id] => {
                chosen.insert(id.to_string());
            }
            _ => anyhow::bail!("{sel} names {} tenants of set {}: give the id", hits.len(), o.set),
        }
    }
    let mut by_p: HashMap<String, (String, Value)> = HashMap::new();
    for t in &rows {
        if let Some(id) = t["id"].as_str() {
            by_p.insert(o.key.pseudonym(&chain_of(id)), (id.to_string(), t.clone()));
        }
    }
    let mut todo: Vec<(&HeadChain, String, Value)> = vec![];
    for hc in &h.body.chains {
        match by_p.get(&hc.chain) {
            Some((id, row)) if r.tenants.is_empty() || chosen.contains(id) => todo.push((hc, id.clone(), row.clone())),
            Some(_) => {}
            None if r.tenants.is_empty() => {
                let mut c = ChainResult::new(&hc.chain, None, hc.last);
                c.problem("no tenant list names this chain".into());
                rep.chains.push(c);
            }
            None => {}
        }
    }
    if let Some(Until::Seq(s)) = r.until {
        anyhow::ensure!(todo.len() == 1, "a state by seq is for exactly one tenant, not {}: name it", todo.len());
        let last = todo[0].0.last;
        anyhow::ensure!((1..=last).contains(&s), "the state {s} lies outside the transactions 1 to {last} of the tenant");
    }
    let held = start(out)?;
    let named_one = |id: &str| chosen.contains(id);
    // the tenants the list names that have no chain to fetch
    for id in &chosen {
        if !todo.iter().any(|(_, t, _)| t == id) {
            rep.left_out.push(LeftOut {
                tenant: id.clone(),
                reason: "no chain in the set".into(),
                named: true,
            });
        }
    }
    if r.tenants.is_empty() {
        for t in &rows {
            let Some(id) = t["id"].as_str() else { continue };
            if !todo.iter().any(|(_, x, _)| x == id) {
                rep.left_out.push(LeftOut {
                    tenant: id.to_string(),
                    reason: "no chain in the head state of the set".into(),
                    named: false,
                });
            }
        }
    }
    let contents_tmp = run_tmp(&out.join("shipper"), "contents.ndjson");
    let mut contents_file = new_file(&contents_tmp)?;
    let mut fetched_rows = vec![];
    let mut tenants = vec![];
    for (hc, tenant, row) in todo {
        let mut c = ChainResult::new(&hc.chain, Some(tenant.clone()), hc.last);
        let mut ft = FetchedTenant {
            id: tenant.clone(),
            name: row["name"].as_str().map(String::from),
            pseudonym: hc.chain.clone(),
            state: 0,
            head_seq: hc.last,
            left_out: None,
        };
        let left = if row["purged"].as_bool() == Some(true) {
            // the restore skips a tenant the list marks purged; its rows are in an older set
            Some("purged from the instance: the restore skips it (an older set holds its rows)".to_string())
        } else if let Some(canon) = canonical_uuid(&tenant) {
            match fetch_rows(&o.store, hc, &o.key, &canon, out, r.until, &mut c).await {
                Ok(()) if c.fetched_to == 0 => Some("no transaction up to the state".into()),
                Ok(()) => {
                    // the contents the rows name, from the files just written
                    let dir = out.join("changes").join(&canon);
                    let res = scan_contents(&dir, &tenant, &mut |l| {
                        if let Some(why) = &l.reason {
                            c.skipped_count += 1;
                            push_example(&mut c.skipped, &format!("object {} at seq {}: {why}", l.object, l.seq));
                        } else {
                            c.pending_count += 1;
                            push_example(&mut c.pending, &l.object);
                        }
                        serde_json::to_writer(&mut contents_file, &l)?;
                        contents_file.write_all(b"\n")?;
                        Ok(())
                    });
                    match res {
                        Ok((bad, n)) => {
                            let kept = bad.len();
                            for b in bad {
                                c.problem(b);
                            }
                            c.problem_count += n - kept;
                        }
                        Err(e) => c.problem(format!("{e:#}")),
                    }
                    ft.state = c.fetched_to;
                    fetched_rows.push(row.clone());
                    None
                }
                Err(e) => {
                    c.problem(format!("{e:#}"));
                    c.fetched_to = 0;
                    Some("the chain did not check out".into())
                }
            }
        } else {
            c.problem("the tenant's id is no UUID".into());
            Some("the tenant's id is no UUID".into())
        };
        if let Some(reason) = left {
            rep.left_out.push(LeftOut {
                tenant: tenant.clone(),
                reason: reason.clone(),
                named: named_one(&tenant),
            });
            ft.left_out = Some(reason);
        }
        tenants.push(ft);
        rep.chains.push(c);
    }
    if fetched_rows.is_empty() {
        rep.findings.push("no tenant has rows in the directory".into());
    }
    finish(contents_file)?;
    put_in_place(&contents_tmp, &out.join("shipper/contents.ndjson"))?;
    write_json(&out.join("tenants.json"), &serde_json::json!({ "tenants": fetched_rows }))?;
    let rec = FetchRecord {
        instance: o.descriptor.instance.clone(),
        target: r.target.clone(),
        set: o.set.clone(),
        drone: o.descriptor.drone.clone(),
        encrypted: o.descriptor.encrypted,
        heads_at: h.body.at,
        heads_n: h.body.n,
        filter: Filter {
            tenants: r.tenants.clone(),
            until: match r.until {
                Some(Until::Seq(s)) => Some(s),
                _ => None,
            },
            until_time: match r.until {
                Some(Until::Time(t)) => Some(t),
                _ => None,
            },
        },
        tenants,
        phases: Phases {
            rows: Some(r.now),
            contents: None,
            complete: !rep.chains.iter().any(|c| c.pending_count > 0),
            contents_heads_n: None,
        },
    };
    write_json(&out.join("shipper/fetch.json"), &rec)?;
    settle(&mut rep);
    write_json(&out.join("shipper/verify.json"), &rep)?;
    // last: the restore takes a directory only with its id
    write_json(&out.join("export.json"), &serde_json::json!({"exportId": crate::keys::new_uuid(), "createdAt": r.now}))?;
    sync_dir(out);
    Ok((rep, Some(held)))
}

/// The directory made private and held for this run.
fn start(out: &Path) -> Result<DirLock> {
    use std::os::unix::fs::PermissionsExt;
    private_dir(out)?;
    std::fs::set_permissions(out, std::fs::Permissions::from_mode(0o700))?;
    let held = lock(out)?;
    // another run may have finished in the meantime
    anyhow::ensure!(
        !out.join("export.json").exists() && !out.join("shipper/fetch.json").exists(),
        "{} holds a fetch already: phase rows runs once per directory",
        out.display()
    );
    clean_leftovers(out, &held);
    private_dir(&out.join("changes"))?;
    private_dir(&out.join("blobs"))?;
    Ok(held)
}

/// Examples and counts per chain from `contents.ndjson`, read line by line.
fn refill_examples(out: &Path, rep: &mut VerifyReport) -> Result<()> {
    let mut by: HashMap<String, usize> = HashMap::new();
    for (i, c) in rep.chains.iter_mut().enumerate() {
        if let Some(t) = &c.tenant {
            by.insert(t.clone(), i);
        }
        (c.pending_count, c.waived_count, c.skipped_count) = (0, 0, 0);
        c.pending.clear();
        c.waived.clear();
        c.skipped.clear();
    }
    let f = std::fs::File::open(out.join("shipper/contents.ndjson"))?;
    for l in std::io::BufReader::new(f).lines() {
        let l: ContentLine = serde_json::from_str(&l?)?;
        let Some(&i) = by.get(&l.tenant) else { continue };
        let c = &mut rep.chains[i];
        match l.state.as_str() {
            "pending" => {
                c.pending_count += 1;
                push_example(&mut c.pending, &l.object);
            }
            "waived" => {
                c.waived_count += 1;
                push_example(&mut c.waived, &l.object);
            }
            "skipped" => {
                c.skipped_count += 1;
                push_example(
                    &mut c.skipped,
                    &format!("object {} at seq {}: {}", l.object, l.seq, l.reason.as_deref().unwrap_or_default()),
                );
            }
            _ => {}
        }
    }
    Ok(())
}

/// Walk the manifests of a chain up to the signed head state.
async fn manifests(store: &dyn ObjectStore, hc: &HeadChain) -> Result<Vec<Manifest>> {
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
    Ok(walk)
}

/// Check every entry of a chain up to the signed head state and write its lines up to the
/// state into `changes/<canon>/`; transactions after it with a redaction or purge go to
/// `shipper/later/`. The files appear only when the whole chain checked out.
async fn fetch_rows(store: &dyn ObjectStore, hc: &HeadChain, key: &SetKey, canon: &str, out: &Path, until: Option<Until>, r: &mut ChainResult) -> Result<()> {
    let dir = out.join("changes").join(canon);
    let tmp_dir = run_tmp(&out.join("changes"), canon);
    let later_path = out.join("shipper/later").join(format!("{canon}.ndjson"));
    let later_tmp = run_tmp(&out.join("shipper/later"), canon);
    let res = fetch_rows_into(store, hc, key, &tmp_dir, &later_tmp, until, r).await;
    let res = res.and_then(|wrote_later| {
        if tmp_dir.exists() {
            put_in_place(&tmp_dir, &dir)?;
        }
        if wrote_later {
            put_in_place(&later_tmp, &later_path)?;
        }
        Ok(())
    });
    if res.is_err() {
        let _ = std::fs::remove_dir_all(&tmp_dir);
        let _ = std::fs::remove_file(&later_tmp);
        r.later.clear();
    }
    res
}

/// Returns whether anything went to `later`.
async fn fetch_rows_into(store: &dyn ObjectStore, hc: &HeadChain, key: &SetKey, dir: &Path, later_path: &Path, until: Option<Until>, r: &mut ChainResult) -> Result<bool> {
    let walk = manifests(store, hc).await?;
    // the state: known from the start, or found at the first transaction later than the time
    let mut cut: Option<i64> = match until {
        Some(Until::Seq(s)) => Some(s),
        Some(Until::Time(_)) => None,
        None => Some(hc.last),
    };
    let mut later: Option<std::io::BufWriter<std::fs::File>> = None;
    let mut prev = ZERO.to_string();
    let mut seq = 0;
    for m in &walk {
        let Some(seg) = &m.segment else { continue };
        anyhow::ensure!(m.first == seq + 1, "gap after seq {seq} (next is {})", m.first);
        // line by line into the file: a segment is never held whole
        let path = dir.join(format!("{:020}.ndjson", m.first));
        let mut file: Option<std::io::BufWriter<std::fs::File>> = None;
        // the transaction being read: inside the state, its head line, whether it went to later/
        let (mut inside, mut head, mut first_line, mut kept) = (true, String::new(), false, false);
        let res = crate::ship::scan_segment(store, key, &hc.chain, m.first, m.last, seg, &prev, &mut |it| {
            match it {
                crate::journal::SegItem::Begin { seq, at, .. } => {
                    if let (None, Some(Until::Time(t))) = (cut, until) {
                        let at = DateTime::parse_from_rfc3339(at).with_context(|| format!("entry {seq}: time {at}"))?.with_timezone(&Utc);
                        if at > t {
                            cut = Some(seq - 1);
                        }
                    }
                    inside = cut.is_none_or(|c| seq <= c);
                    (first_line, kept) = (true, false);
                }
                crate::journal::SegItem::Line { line, .. } if inside => {
                    if file.is_none() {
                        private_dir(dir)?;
                        file = Some(new_file(&path)?);
                    }
                    let f = file.as_mut().context("file")?;
                    f.write_all(line.as_bytes())?;
                    f.write_all(b"\n")?;
                }
                crate::journal::SegItem::Line { seq, line } => {
                    if std::mem::take(&mut first_line) {
                        head = line.to_string();
                    } else if line.contains("purge_log") && matches!(op_of(line).as_deref(), Some("redacted" | "purged")) {
                        if later.is_none() {
                            private_dir(later_path.parent().context("later")?)?;
                            later = Some(new_file(later_path)?);
                        }
                        let f = later.as_mut().context("later")?;
                        if !kept {
                            f.write_all(head.as_bytes())?;
                            f.write_all(b"\n")?;
                            r.later.push(seq);
                            kept = true;
                        }
                        f.write_all(line.as_bytes())?;
                        f.write_all(b"\n")?;
                    }
                }
                crate::journal::SegItem::End { .. } => {}
            }
            Ok(())
        })
        .await;
        if let Some(f) = file.take() {
            finish(f)?;
        }
        prev = res?;
        seq = m.last;
        r.verified_to = seq;
    }
    let wrote_later = later.is_some();
    if let Some(f) = later {
        finish(f)?;
    }
    if dir.exists() {
        sync_dir(dir);
    }
    anyhow::ensure!(prev == hc.last_entry, "the entries do not end at the signed hash");
    r.hash = prev;
    r.fetched_to = cut.unwrap_or(hc.last).min(hc.last);
    Ok(wrote_later)
}

fn op_of(line: &str) -> Option<String> {
    serde_json::from_str::<Value>(line).ok()?["op"].as_str().map(String::from)
}

// ---- which contents the restore loads ---------------------------------------------------------

/// The lines of a tenant's files under `changes/`, in order, without holding a file.
fn each_line(dir: &Path, f: &mut dyn FnMut(&str) -> Result<()>) -> Result<()> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)?
        .filter_map(|e| e.ok())
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "ndjson"))
        .collect();
    files.sort();
    for p in files {
        let r = std::io::BufReader::new(std::fs::File::open(&p)?);
        for l in r.lines() {
            f(&l.with_context(|| p.display().to_string())?)?;
        }
    }
    Ok(())
}

/// A content row or a redaction's replacement content: object, version, SHA-256, size.
enum ContentFact {
    Opened {
        object: String,
        from: String,
        sha: String,
        size: u64,
    },
    Closed {
        object: String,
        from: String,
    },
    Replaced {
        object: String,
        sha: String,
        size: u64,
    },
    Purged {
        objects: Vec<String>,
    },
    /// A content row or replacement that names no SHA-256 and size.
    Bad(String),
}

fn content_fact(line: &str) -> Option<(i64, ContentFact)> {
    // a cheap test first; the table and op decide
    if !line.contains("content") && !line.contains("purge_log") {
        return None;
    }
    let v: Value = serde_json::from_str(line).ok()?;
    let seq = v["seq"].as_i64()?;
    let row = &v["row"];
    let (table, op) = (v["table"].as_str()?, v["op"].as_str().unwrap_or_default());
    let whole = |c: &Value| match (c["sha256"].as_str(), c["size"].as_u64()) {
        (Some(s), Some(n)) if valid_sha(s) => Some((s.to_string(), n)),
        _ => None,
    };
    let fact = match (table, op) {
        ("content", "opened") => match (row["objectId"].as_str(), whole(row)) {
            (Some(o), Some((sha, size))) => ContentFact::Opened {
                object: o.into(),
                from: row["validFrom"].to_string(),
                sha,
                size,
            },
            _ => ContentFact::Bad(format!("a content row at seq {seq} names no object, SHA-256 (64 lower case hex digits) and size")),
        },
        ("content", "closed") => ContentFact::Closed {
            object: row["objectId"].as_str().unwrap_or_default().into(),
            from: row["validFrom"].to_string(),
        },
        ("purge_log", "redacted") => {
            let c = &row["summary"]["values"]["content"];
            if c.is_null() {
                return None;
            }
            match (row["target"].as_str(), whole(c)) {
                (Some(o), Some((sha, size))) => ContentFact::Replaced { object: o.into(), sha, size },
                _ => ContentFact::Bad(format!("the redaction at seq {seq} names no object, SHA-256 and size of its content")),
            }
        }
        ("purge_log", "purged") => {
            let mut objects: Vec<String> = row["summary"]["ids"].as_array().into_iter().flatten().filter_map(Value::as_str).map(String::from).collect();
            objects.extend(row["target"].as_str().map(String::from));
            ContentFact::Purged { objects }
        }
        _ => return None,
    };
    Some((seq, fact))
}

/// The contents a tenant's rows name, as the restore sees them, in two passes over its files.
/// The first collects what holds at the end: the open versions (object, `validFrom`, the `seq`
/// they opened at), the objects purged, and per object the last redaction that replaced its
/// content. The second hands on every content: skipped when its object is purged or a later
/// redaction replaced it (the restore never loads it), otherwise current when its version is
/// still open. Memory grows with the open versions and the objects redacted or purged, not with
/// the rows. Returns the first few rows that name no proper content, and their number.
pub fn scan_contents(dir: &Path, tenant: &str, emit: &mut dyn FnMut(ContentLine) -> Result<()>) -> Result<(Vec<String>, usize)> {
    let mut open: HashMap<String, HashMap<String, i64>> = HashMap::new();
    let mut purged: HashSet<String> = HashSet::new();
    let mut replaced: HashMap<String, i64> = HashMap::new();
    let (mut bad, mut bad_count) = (vec![], 0usize);
    each_line(dir, &mut |l| {
        match content_fact(l) {
            Some((seq, ContentFact::Opened { object, from, .. })) => {
                open.entry(object).or_default().insert(from, seq);
            }
            Some((_, ContentFact::Closed { object, from })) => {
                if let Some(m) = open.get_mut(&object) {
                    m.remove(&from);
                    if m.is_empty() {
                        open.remove(&object);
                    }
                }
            }
            Some((seq, ContentFact::Replaced { object, .. })) => {
                replaced.insert(object, seq);
            }
            Some((_, ContentFact::Purged { objects })) => purged.extend(objects),
            Some((_, ContentFact::Bad(why))) => note(&mut bad, &mut bad_count, why),
            None => {}
        }
        Ok(())
    })?;
    each_line(dir, &mut |l| {
        let (seq, object, sha, size, current) = match content_fact(l) {
            Some((seq, ContentFact::Opened { object, from, sha, size })) => {
                let cur = open.get(&object).is_some_and(|m| m.contains_key(&from));
                (seq, object, sha, size, cur)
            }
            // the replacement stands for the versions opened before it
            Some((seq, ContentFact::Replaced { object, sha, size })) => {
                let cur = open.get(&object).is_some_and(|m| m.values().any(|&s| s < seq));
                (seq, object, sha, size, cur)
            }
            _ => return Ok(()),
        };
        let reason = if purged.contains(&object) {
            Some("purged")
        } else if replaced.get(&object).is_some_and(|&r| r > seq) {
            Some("replaced")
        } else {
            None
        };
        emit(ContentLine {
            tenant: tenant.into(),
            object,
            seq,
            sha256: sha,
            size,
            current: current && reason.is_none(),
            state: if reason.is_some() { "skipped" } else { "pending" }.into(),
            reason: reason.map(String::from),
        })
    })?;
    Ok((bad, bad_count))
}

// ---- phase contents ---------------------------------------------------------------------------

/// What a set holds of a tenant: contents written and waived, by name, and its chain.
struct Held {
    blobs: HashMap<String, ObjRef>,
    waived: HashSet<String>,
    chain: String,
}

/// Phase contents: the contents `shipper/contents.ndjson` names as pending, from the set phase
/// rows read; current ones first, then the others from new to old. A content that cannot be
/// fetched stays pending and is reported; the run goes on. Skipped contents are never fetched.
async fn contents(root: Arc<dyn ObjectStore>, r: &Request<'_>, held: Option<DirLock>) -> Result<VerifyReport> {
    let out = &r.out;
    anyhow::ensure!(out.join("shipper/fetch.json").exists(), "{} holds no fetch of phase rows: run it first", out.display());
    anyhow::ensure!(out.join("export.json").exists(), "{} has no export.json: phase rows did not finish", out.display());
    let held = match held {
        Some(h) => h,
        None => lock(out)?,
    };
    // read under the lock: what the last writer left
    let rec: FetchRecord = serde_json::from_slice(&std::fs::read(out.join("shipper/fetch.json"))?).context("shipper/fetch.json")?;
    if let Some(s) = &r.set {
        anyhow::ensure!(*s == rec.set, "the directory holds set {}, not {s}", rec.set);
    }
    clean_leftovers(out, &held);
    let mut rep: VerifyReport = serde_json::from_slice(&std::fs::read(out.join("shipper/verify.json"))?).context("shipper/verify.json")?;
    let o = open(root, r, Some(&rec.set)).await?;
    for f in &o.findings {
        if !rep.findings.contains(f) {
            rep.findings.push(f.clone());
        }
    }
    // what the set holds per tenant
    let mut listed: HashMap<String, Held> = HashMap::new();
    let mut problems: BTreeMap<String, (Vec<String>, usize)> = BTreeMap::new();
    let add = |problems: &mut BTreeMap<String, (Vec<String>, usize)>, t: &str, s: String| {
        let e = problems.entry(t.to_string()).or_default();
        note(&mut e.0, &mut e.1, s);
    };
    match &o.heads {
        None => {
            rep.heads_ok = false;
            for t in &rec.tenants {
                add(&mut problems, &t.id, "no valid signed head state on the target".into());
            }
        }
        Some(h) => {
            for t in rec.tenants.iter().filter(|t| t.state > 0) {
                let Some(hc) = h.body.chains.iter().find(|c| c.chain == t.pseudonym) else {
                    add(&mut problems, &t.id, "the head state has no chain for the tenant".into());
                    continue;
                };
                match manifests(&o.store, hc).await {
                    Ok(walk) => {
                        let mut held = Held {
                            blobs: HashMap::new(),
                            waived: HashSet::new(),
                            chain: hc.chain.clone(),
                        };
                        for m in walk {
                            for b in &m.blobs {
                                held.blobs.insert(b.name.clone(), b.obj(&hc.chain));
                            }
                            held.waived.extend(m.waived);
                        }
                        listed.insert(t.id.clone(), held);
                    }
                    Err(e) => add(&mut problems, &t.id, format!("{e:#}")),
                }
            }
        }
    }
    let list = out.join("shipper/contents.ndjson");
    // the pending ones by place in the file: current first, then from new to old
    let mut order: Vec<(bool, std::cmp::Reverse<i64>, u64)> = vec![];
    {
        let mut rd = std::io::BufReader::new(std::fs::File::open(&list).context("shipper/contents.ndjson")?);
        let (mut at, mut buf) = (0u64, String::new());
        loop {
            buf.clear();
            let n = rd.read_line(&mut buf)?;
            if n == 0 {
                break;
            }
            let l: ContentLine = serde_json::from_str(buf.trim_end()).context("shipper/contents.ndjson")?;
            if l.state != "skipped" && blob_path(out, &l.sha256).is_some_and(|p| !p.exists()) {
                order.push((!l.current, std::cmp::Reverse(l.seq), at));
            }
            at += n as u64;
        }
    }
    order.sort();
    let mut budget = r.max_contents.unwrap_or(usize::MAX);
    {
        use std::io::{Seek, SeekFrom};
        let mut rd = std::io::BufReader::new(std::fs::File::open(&list)?);
        let mut buf = String::new();
        // a content that failed once is not asked for again in this run
        let mut failed: HashSet<String> = HashSet::new();
        for (_, _, at) in order {
            rd.seek(SeekFrom::Start(at))?;
            buf.clear();
            rd.read_line(&mut buf)?;
            let l: ContentLine = serde_json::from_str(buf.trim_end())?;
            let Some(p) = blob_path(out, &l.sha256) else { continue };
            if p.exists() || failed.contains(&l.sha256) {
                continue;
            }
            let Some(h) = listed.get(&l.tenant) else { continue };
            let name = o.key.blob_name(&chain_of(&l.tenant), &l.sha256);
            let Some(obj) = h.blobs.get(&name) else { continue };
            if budget == 0 {
                break;
            }
            budget -= 1;
            if let Err(e) = download(&o.store, &o.key, obj, &layout::blob_context(&h.chain, &name), out, &l.sha256, l.size).await {
                failed.insert(l.sha256.clone());
                add(&mut problems, &l.tenant, format!("content of object {} at seq {}: {e:#}", l.object, l.seq));
            }
        }
    }
    // the states anew, line by line into a new list
    let tmp = run_tmp(&out.join("shipper"), "contents.ndjson");
    let mut w = new_file(&tmp)?;
    let mut pending_left = false;
    {
        let rd = std::io::BufReader::new(std::fs::File::open(&list)?);
        for l in rd.lines() {
            let mut l: ContentLine = serde_json::from_str(&l?)?;
            if l.state != "skipped" {
                l.state = if blob_path(out, &l.sha256).is_some_and(|p| p.exists()) {
                    "present"
                } else if listed.get(&l.tenant).is_some_and(|h| h.waived.contains(&o.key.blob_name(&chain_of(&l.tenant), &l.sha256))) {
                    "waived"
                } else {
                    pending_left = true;
                    "pending"
                }
                .into();
            }
            serde_json::to_writer(&mut w, &l)?;
            w.write_all(b"\n")?;
        }
    }
    finish(w)?;
    put_in_place(&tmp, &list)?;
    refill_examples(out, &mut rep)?;
    for c in &mut rep.chains {
        let Some(t) = &c.tenant else { continue };
        (c.content_problems, c.content_problem_count) = problems.remove(t).unwrap_or_default();
    }
    let mut rec = rec;
    rec.phases.contents = Some(r.now);
    rec.phases.complete = !pending_left;
    rec.phases.contents_heads_n = o.heads.as_ref().map(|h| h.body.n);
    write_json(&out.join("shipper/fetch.json"), &rec)?;
    settle(&mut rep);
    write_json(&out.join("shipper/verify.json"), &rep)?;
    Ok(rep)
}

/// One content, piece by piece into a file of this run under `shipper/tmp/`, checked against its
/// row, then put in place. The file is created new: no other run writes into it.
async fn download(store: &dyn ObjectStore, key: &SetKey, obj: &ObjRef, ctx: &str, out: &Path, sha256: &str, size: u64) -> Result<()> {
    use sha2::Digest;
    let path = blob_path(out, sha256).context("a row names no SHA-256")?;
    let tmp_dir = out.join("shipper/tmp");
    private_dir(&tmp_dir)?;
    let tmp = run_tmp(&tmp_dir, sha256);
    let mut file = new_file(&tmp)?;
    let mut sha = sha2::Sha256::new();
    let mut n = 0u64;
    let res = crate::ship::read_record(store, key, obj, ctx, &mut |plain| {
        sha.update(&plain);
        n += plain.len() as u64;
        file.write_all(&plain)?;
        Ok(())
    })
    .await
    .and_then(|()| finish(file))
    .and_then(|()| {
        anyhow::ensure!(hex::encode(sha.finalize()) == sha256 && n == size, "the content differs from its row");
        // blobs/aa and blobs/aa/bb: a directory made new is made durable in its parent
        let bb = path.parent().context("blob dir")?;
        let aa = bb.parent().context("blob dir")?;
        let (aa_new, bb_new) = (!aa.exists(), !bb.exists());
        private_dir(bb)?;
        if aa_new {
            sync_dir(&out.join("blobs"));
        }
        if aa_new || bb_new {
            sync_dir(aa);
        }
        put_in_place(&tmp, &path)
    });
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

// ---- verify-export ----------------------------------------------------------------------------

/// The operations of `changes` the restore knows.
const OPS: [&str; 6] = ["opened", "closed", "object", "state", "purged", "redacted"];

/// SHA-256 and size of a file, read in pieces.
fn file_digest(p: &Path) -> Result<(String, u64)> {
    use sha2::Digest;
    use std::io::Read;
    let mut f = std::fs::File::open(p)?;
    let mut sha = sha2::Sha256::new();
    let mut buf = vec![0u8; 1 << 16];
    let mut n = 0u64;
    loop {
        let k = f.read(&mut buf)?;
        if k == 0 {
            break;
        }
        sha.update(&buf[..k]);
        n += k as u64;
    }
    Ok((hex::encode(sha.finalize()), n))
}

/// Findings, at most [`MAX_FINDINGS`] kept.
struct Findings {
    list: Vec<String>,
    more: usize,
}

impl Findings {
    fn push(&mut self, s: String) {
        if self.list.len() < MAX_FINDINGS {
            self.list.push(s);
        } else {
            self.more += 1;
        }
    }
}

/// Check a directory in the exchange format without a target, as the restore will read it:
/// `export.json` with an id; `tenants.json` naming every tenant under `changes/` (by its id as a
/// canonical UUID, with a name) and each of them with transactions; per tenant gapless `seq`
/// from 1, every file beginning with a whole transaction, named after it and ending with a
/// whole line, known operations, a row object on every row, an integer id on every head; the
/// state `fetch.json` names; every content the restore loads there (size and hash), pending or
/// waived (with `complete`, pending is an error). Contents of objects purged or replaced up to
/// the state are not needed. Files are read line by line. Not checked: the tables and columns
/// of the instance restored into, and its modules. Returns the findings (at most
/// [`MAX_FINDINGS`], then their count).
pub fn verify_export(dir: &Path, complete: bool) -> Result<Vec<String>> {
    Ok(check_export(dir, complete)?.problems)
}

/// What [`check_export`] found: problems (the restore would refuse or lack something) and
/// warnings (the export is whole, but a use of it may lack something).
#[derive(Debug, Clone, Default)]
pub struct ExportCheck {
    pub problems: Vec<String>,
    pub warnings: Vec<String>,
}

/// [`verify_export`] with its warnings: contents skipped because their object was purged or
/// replaced up to the state are not in the directory, so a restore cut below the state of the
/// export (`--until`) lacks them.
pub fn check_export(dir: &Path, complete: bool) -> Result<ExportCheck> {
    let mut p = Findings { list: vec![], more: 0 };
    anyhow::ensure!(dir.is_dir(), "{} is no directory", dir.display());
    match std::fs::read(dir.join("export.json")).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()) {
        None => p.push("no readable export.json: the restore refuses the directory".into()),
        Some(v) => {
            if !v["exportId"].as_str().is_some_and(|s| canonical_uuid(s).is_some()) {
                p.push("export.json has no exportId (a UUID)".into());
            }
            if !v["createdAt"].as_str().is_some_and(|s| DateTime::parse_from_rfc3339(s).is_ok()) {
                p.push("export.json has no createdAt".into());
            }
        }
    }
    // the tenants of tenants.json by canonical id
    let mut listed: BTreeSet<String> = BTreeSet::new();
    match std::fs::read(dir.join("tenants.json")).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()) {
        Some(v) => {
            let list = match &v {
                Value::Array(a) => Some(a),
                Value::Object(o) => o.get("tenants").and_then(Value::as_array),
                _ => None,
            };
            if list.is_none() {
                p.push("tenants.json holds no list of tenants".into());
            }
            for t in list.into_iter().flatten().filter(|t| t["purged"].as_bool() != Some(true)) {
                match t["id"].as_str().and_then(canonical_uuid) {
                    None => p.push(format!("tenants.json: a tenant without an id that is a UUID ({})", t["id"])),
                    Some(id) => {
                        if t["name"].as_str().is_none() {
                            p.push(format!("tenants.json: tenant {id} without a name"));
                        }
                        listed.insert(id);
                    }
                }
            }
        }
        None => p.push("no readable tenants.json".into()),
    }
    let rec: Option<FetchRecord> = std::fs::read(dir.join("shipper/fetch.json")).ok().and_then(|b| serde_json::from_slice(&b).ok());
    // waived and pending contents by tenant and hash (present ones are found on disk)
    let mut states: HashMap<(String, String), String> = HashMap::new();
    if let Ok(f) = std::fs::File::open(dir.join("shipper/contents.ndjson")) {
        for l in std::io::BufReader::new(f).lines().map_while(Result::ok) {
            if let Ok(c) = serde_json::from_str::<ContentLine>(&l)
                && matches!(c.state.as_str(), "waived" | "pending")
            {
                let tenant = canonical_uuid(&c.tenant).unwrap_or(c.tenant);
                let e = states.entry((tenant, c.sha256)).or_insert_with(|| c.state.clone());
                // pending for one row wins over waived for another
                if c.state == "pending" {
                    *e = c.state;
                }
            }
        }
    }
    let mut tenants: Vec<PathBuf> = std::fs::read_dir(dir.join("changes"))
        .map(|r| r.filter_map(|e| e.ok()).map(|e| e.path()).collect())
        .unwrap_or_default();
    tenants.sort();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut skipped = 0usize;
    // hashes checked once (up to a bound)
    let mut checked: HashMap<String, bool> = HashMap::new();
    for t in tenants {
        let tenant = t.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
        if canonical_uuid(&tenant).as_deref() != Some(tenant.as_str()) {
            p.push(format!(
                "changes/{tenant}: not a tenant id in canonical form (lower case UUID); the restore does not read it"
            ));
            continue;
        }
        if !t.is_dir() {
            p.push(format!("changes/{tenant}: not a directory"));
            continue;
        }
        if !listed.contains(&tenant) {
            p.push(format!("{tenant}: under changes/ but not in tenants.json"));
        }
        let seq = check_changes(&t, &tenant, &mut p);
        if seq == 0 {
            p.push(format!("{tenant}: no transactions"));
        }
        if let Some(st) = rec
            .as_ref()
            .and_then(|r| r.tenants.iter().find(|x| canonical_uuid(&x.id).as_deref() == Some(tenant.as_str())))
            .map(|x| x.state)
            && st != seq
        {
            p.push(format!("{tenant}: the rows end at seq {seq}, the state of the fetch is {st}"));
        }
        let res = scan_contents(&t, &tenant, &mut |c| {
            if c.reason.is_some() {
                skipped += 1;
                return Ok(());
            }
            let Some(path) = blob_path(dir, &c.sha256) else { return Ok(()) };
            if path.exists() {
                let ok = match checked.get(&c.sha256) {
                    Some(&ok) => ok,
                    None => {
                        let ok = file_digest(&path).is_ok_and(|(h, size)| h == c.sha256 && size == c.size);
                        if checked.len() < 1_000_000 {
                            checked.insert(c.sha256.clone(), ok);
                        }
                        ok
                    }
                };
                if !ok {
                    p.push(format!("{tenant}: content of object {} at seq {} differs from its row", c.object, c.seq));
                }
                return Ok(());
            }
            match states.get(&(tenant.clone(), c.sha256.clone())).map(String::as_str) {
                Some("waived") => {}
                Some("pending") if !complete => {}
                _ => p.push(format!("{tenant}: content of object {} at seq {} is missing", c.object, c.seq)),
            }
            Ok(())
        });
        match res {
            Ok((bad, n)) => {
                let kept = bad.len();
                bad.into_iter().for_each(|b| p.push(format!("{tenant}: {b}")));
                for _ in kept..n {
                    p.more += 1;
                }
            }
            Err(e) => p.push(format!("{tenant}: {e:#}")),
        }
        seen.insert(tenant);
    }
    for t in listed.difference(&seen) {
        p.push(format!("{t}: in tenants.json without transactions under changes/"));
    }
    for t in rec.iter().flat_map(|r| &r.tenants).filter(|t| t.state > 0) {
        let canon = canonical_uuid(&t.id).unwrap_or_else(|| t.id.clone());
        if !seen.contains(&canon) && !listed.contains(&canon) {
            p.push(format!("{}: fetch.json names its rows, but changes/ and tenants.json do not", t.id));
        }
    }
    let mut out = p.list;
    if p.more > 0 {
        out.push(format!("… and {} more findings", p.more));
    }
    let mut warnings = vec![];
    if skipped > 0 {
        warnings.push(format!(
            "{skipped} contents are skipped (purged or replaced up to the state of this export): a restore with --until below that state lacks them and reports them lost (exit 8); fetch with that state instead"
        ));
    }
    Ok(ExportCheck { problems: out, warnings })
}

/// The files of one tenant under `changes/`, line by line; returns the last `seq`.
fn check_changes(t: &Path, tenant: &str, p: &mut Findings) -> i64 {
    let mut files: Vec<PathBuf> = match std::fs::read_dir(t) {
        Ok(r) => r.filter_map(|e| e.ok()).map(|e| e.path()).collect(),
        Err(e) => {
            p.push(format!("{tenant}: {e}"));
            return 0;
        }
    };
    files.sort();
    let mut seq = 0i64;
    for f in files {
        if f.extension().is_none_or(|x| x != "ndjson") {
            p.push(format!("{}: not a file of changes (a fetch cut short?)", f.display()));
            continue;
        }
        let stem = f.file_stem().and_then(|s| s.to_str()).unwrap_or_default().to_string();
        let first: i64 = if stem.len() == 20 { stem.parse().unwrap_or(-1) } else { -1 };
        let mut rd = match std::fs::File::open(&f) {
            Ok(x) => std::io::BufReader::new(x),
            Err(e) => {
                p.push(format!("{}: {e}", f.display()));
                continue;
            }
        };
        let mut head_first = true;
        let mut buf = Vec::new();
        loop {
            buf.clear();
            match rd.read_until(b'\n', &mut buf) {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) => {
                    p.push(format!("{}: {e}", f.display()));
                    break;
                }
            }
            if buf.last() != Some(&b'\n') {
                p.push(format!("{}: the last line is cut short", f.display()));
            }
            let Ok(l) = std::str::from_utf8(&buf) else {
                p.push(format!("{}: a line that is not UTF-8 after seq {seq}", f.display()));
                continue;
            };
            let l = l.trim_end_matches('\n');
            if l.trim().is_empty() {
                continue;
            }
            match crate::source::parse_line(l) {
                Ok(crate::source::Line::Head { seq: s, txn, .. }) => {
                    if head_first && s != first {
                        p.push(format!("{}: named {stem}, begins at {s}", f.display()));
                    }
                    if s != seq + 1 {
                        p.push(format!("{tenant}: gap after seq {seq}"));
                    }
                    if txn.as_i64().is_none() {
                        p.push(format!("{}: the head of seq {s} has no integer id", f.display()));
                    }
                    seq = s;
                    head_first = false;
                }
                Ok(crate::source::Line::Row { seq: s, op, value, .. }) if !head_first && s == seq => {
                    if !OPS.contains(&op.as_str()) {
                        p.push(format!("{}: unknown op {op} at seq {s}", f.display()));
                    }
                    if !value["row"].is_object() {
                        p.push(format!("{}: a row without its row object at seq {s}", f.display()));
                    }
                }
                Ok(crate::source::Line::End { .. }) => p.push(format!("{}: the end line of the route", f.display())),
                Ok(_) => p.push(format!("{}: a line out of place at seq {seq}", f.display())),
                Err(e) => p.push(format!("{}: {e}", f.display())),
            }
        }
    }
    seq
}
