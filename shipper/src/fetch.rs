//! Fetch for a restore: one set of a target into a directory in the exchange format that the
//! kernel's `i3cm-server restore --from DIR` reads.
//!
//! ```text
//! DIR/tenants.json                          rows of the newest tenant list of the set, for the
//!                                           tenants fetched
//! DIR/changes/<tenant>/<first seq>.ndjson   the lines of the changes route up to the state,
//!                                           from seq 1, gapless, without end line; 20 digits
//! DIR/blobs/<aa>/<bb>/<sha256>              contents, each once, there only when whole and checked
//! DIR/export.json                           {"exportId", "createdAt"}: the id of the directory
//! DIR/shipper/fetch.json                    set, filter, state per tenant, phases
//! DIR/shipper/verify.json                   findings; an export with `ok: false` is not restored
//!                                           without a decision
//! DIR/shipper/contents.ndjson               every content the rows name: present, pending or waived
//! DIR/shipper/later/<tenant>.ndjson         transactions after the state with a redaction or purge
//! DIR/shipper/tmp/                          contents being written
//! ```
//!
//! The restore reads nothing under `shipper/`.
//!
//! Two phases: `rows` writes everything but the contents; `contents` fetches the contents still
//! pending, those current at the state first, then the others from new to old, and can be cut
//! short and run again. `all` does both.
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
    pub pending: Vec<String>,
    pub waived: Vec<String>,
    pub problems: Vec<String>,
    /// Contents that could not be fetched in the last run of phase contents (they stay pending).
    #[serde(default)]
    pub content_problems: Vec<String>,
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
    pub target: String,
    /// The instance the set must belong to (from the configuration); `None`: not compared.
    pub instance: Option<String>,
    pub trusted: Vec<String>,
    pub identities: &'a [Identity],
    pub out: std::path::PathBuf,
    /// Tenant ids or names of the tenant list; empty: every tenant of the set.
    pub tenants: Vec<String>,
    /// The set; default: the current one.
    pub set: Option<String>,
    pub until: Option<Until>,
    pub phase: Phase,
    /// Stop after this many downloads, as a run cut short would (phases contents and all).
    pub max_contents: Option<usize>,
    pub now: DateTime<Utc>,
}

impl<'a> Request<'a> {
    pub fn new(target: &str, trusted: &[String], identities: &'a [Identity], out: &Path, now: DateTime<Utc>) -> Request<'a> {
        Request {
            target: target.into(),
            instance: None,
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
    pub id: String,
    pub name: Option<String>,
    pub pseudonym: String,
    /// The last `seq` under `changes/` (0: no transaction up to the state; the tenant is left out).
    pub state: i64,
    pub head_seq: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Phases {
    pub rows: Option<DateTime<Utc>>,
    pub contents: Option<DateTime<Utc>>,
    /// No content is pending any more.
    pub complete: bool,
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
    /// `present`, `pending` or `waived`.
    pub state: String,
}

/// Fetch as asked.
pub async fn run(root: Arc<dyn ObjectStore>, r: &Request<'_>) -> Result<VerifyReport> {
    match r.phase {
        Phase::Rows => rows(root, r).await,
        Phase::Contents => {
            anyhow::ensure!(
                r.tenants.is_empty() && r.until.is_none(),
                "phase contents takes the tenants and states of phase rows: leave out the tenants and the state"
            );
            contents(root, r).await
        }
        Phase::All => {
            let rep = rows(root.clone(), r).await?;
            if rep.heads.is_none() {
                return Ok(rep);
            }
            contents(root, r).await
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
    // whose set this is: the descriptor and the head state against the target read and the
    // instance expected
    let mut findings = vec![];
    if d.target != r.target {
        findings.push(format!("the descriptor of set {set} names target {}, not {}", d.target, r.target));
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
        ok: false,
    }
}

/// Whether the report holds nothing against restoring the export.
fn settle(rep: &mut VerifyReport) {
    for c in &mut rep.chains {
        c.complete = c.problems.is_empty() && c.content_problems.is_empty() && c.pending.is_empty() && c.verified_to == c.head_seq;
    }
    rep.ok = rep.heads_ok
        && rep.heads_invalid.is_empty()
        && rep.findings.is_empty()
        && rep
            .chains
            .iter()
            .all(|c| c.problems.is_empty() && c.content_problems.is_empty() && c.verified_to == c.head_seq);
}

fn write_json(path: &Path, v: &impl Serialize) -> Result<()> {
    crate::state::write_atomic(path, &serde_json::to_vec_pretty(v)?)
}

/// The newest tenant list of a set.
async fn tenant_rows(o: &Opened, h: &HeadsBody) -> Result<Vec<Value>> {
    let Some(t) = &h.tenants else { return Ok(vec![]) };
    let data = o.store.get(&t.key).await?.with_context(|| format!("{} missing", t.key))?;
    let plain = crate::ship::open_record(&o.key, t, &data, &layout::tenants_context(&t.key))?;
    Ok(serde_json::from_slice::<TenantList>(&plain)?.tenants)
}

/// Phase rows: tenant list, rows up to the state, `export.json`, and every content named as
/// pending. Refused, before anything is written, for a directory that holds a fetch, a tenant
/// that is unknown or ambiguous, and a state that does not fit.
async fn rows(root: Arc<dyn ObjectStore>, r: &Request<'_>) -> Result<VerifyReport> {
    let out = &r.out;
    anyhow::ensure!(
        !out.join("export.json").exists() && !out.join("shipper/fetch.json").exists(),
        "{} holds a fetch already: phase rows runs once per directory",
        out.display()
    );
    let o = open(root, r, r.set.as_deref()).await?;
    let mut rep = report(r, &o);
    let Some(h) = &o.heads else {
        std::fs::create_dir_all(out.join("shipper"))?;
        settle(&mut rep);
        write_json(&out.join("shipper/verify.json"), &rep)?;
        return Ok(rep);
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
    let mut by_p: BTreeMap<String, (String, Value)> = BTreeMap::new();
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
            None if r.tenants.is_empty() => rep.chains.push(ChainResult {
                pseudonym: hc.chain.clone(),
                tenant: None,
                head_seq: hc.last,
                verified_to: 0,
                fetched_to: 0,
                later: vec![],
                hash: ZERO.into(),
                complete: false,
                pending: vec![],
                waived: vec![],
                problems: vec!["no tenant list names this chain".into()],
                content_problems: vec![],
            }),
            None => {}
        }
    }
    if let Some(Until::Seq(s)) = r.until {
        anyhow::ensure!(todo.len() == 1, "a state by seq is for exactly one tenant, not {}: name it", todo.len());
        let last = todo[0].0.last;
        anyhow::ensure!((1..=last).contains(&s), "the state {s} lies outside the transactions 1 to {last} of the tenant");
    }
    std::fs::create_dir_all(out.join("shipper"))?;
    let mut fetched_rows = vec![];
    let mut tenants = vec![];
    let mut named: Vec<Named> = vec![];
    for (hc, tenant, row) in todo {
        let mut c = ChainResult {
            pseudonym: hc.chain.clone(),
            tenant: Some(tenant.clone()),
            head_seq: hc.last,
            verified_to: 0,
            fetched_to: 0,
            later: vec![],
            hash: ZERO.into(),
            complete: false,
            pending: vec![],
            waived: vec![],
            problems: vec![],
            content_problems: vec![],
        };
        match fetch_rows(&o.store, hc, &o.key, &tenant, out, r.until, &mut c).await {
            Ok(n) => named.extend(n),
            Err(e) => c.problems.push(format!("{e:#}")),
        }
        if c.fetched_to > 0 {
            fetched_rows.push(row.clone());
        }
        c.pending = named.iter().filter(|n| n.tenant == tenant).map(|n| n.object.clone()).collect();
        tenants.push(FetchedTenant {
            id: tenant,
            name: row["name"].as_str().map(String::from),
            pseudonym: hc.chain.clone(),
            state: c.fetched_to,
            head_seq: hc.last,
        });
        rep.chains.push(c);
    }
    write_json(&out.join("tenants.json"), &serde_json::json!({ "tenants": fetched_rows }))?;
    let lines: Vec<ContentLine> = named
        .into_iter()
        .map(|n| ContentLine {
            tenant: n.tenant,
            object: n.object,
            seq: n.seq,
            sha256: n.sha256,
            size: n.size,
            current: n.current,
            state: "pending".into(),
        })
        .collect();
    write_contents(out, &lines)?;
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
            complete: lines.is_empty(),
        },
    };
    write_json(&out.join("shipper/fetch.json"), &rec)?;
    settle(&mut rep);
    write_json(&out.join("shipper/verify.json"), &rep)?;
    // last: the restore takes a directory only with its id
    write_json(&out.join("export.json"), &serde_json::json!({"exportId": crate::mock::uuid(), "createdAt": r.now}))?;
    Ok(rep)
}

fn write_contents(out: &Path, lines: &[ContentLine]) -> Result<()> {
    let mut buf = vec![];
    for l in lines {
        buf.extend(serde_json::to_vec(l)?);
        buf.push(b'\n');
    }
    crate::state::write_atomic(&out.join("shipper/contents.ndjson"), &buf)
}

/// A content named by the rows up to the state: by a content row that opens, or by a
/// redaction's replacement.
#[derive(Debug, Clone)]
struct Named {
    tenant: String,
    object: String,
    seq: i64,
    sha256: String,
    size: u64,
    current: bool,
}

/// Which contents the rows name, and which of them are current at the state: a content row
/// that opens and whose version no row closes, of an object neither redacted nor purged since;
/// a redaction's replacement stands in for the versions it replaced.
#[derive(Default)]
struct Contents {
    named: Vec<Named>,
    /// Open versions (object, `validFrom`): the contents that stand for them.
    open: BTreeMap<(String, String), Vec<usize>>,
}

impl Contents {
    fn line(&mut self, tenant: &str, seq: i64, line: &str) {
        if !line.contains("content") && !line.contains("purge_log") {
            return;
        }
        let Ok(v) = serde_json::from_str::<Value>(line) else { return };
        let row = &v["row"];
        let (table, op) = (v["table"].as_str().unwrap_or_default(), v["op"].as_str().unwrap_or_default());
        let version = |row: &Value| (row["objectId"].as_str().unwrap_or_default().to_string(), row["validFrom"].to_string());
        match (table, op) {
            ("content", "opened") => {
                let (Some(o), Some(s), Some(n)) = (row["objectId"].as_str(), row["sha256"].as_str(), row["size"].as_u64()) else {
                    return;
                };
                self.named.push(Named {
                    tenant: tenant.into(),
                    object: o.into(),
                    seq,
                    sha256: s.into(),
                    size: n,
                    current: true,
                });
                self.open.entry(version(row)).or_default().push(self.named.len() - 1);
            }
            ("content", "closed") => {
                for i in self.open.remove(&version(row)).unwrap_or_default() {
                    self.named[i].current = false;
                }
            }
            (_, "redacted") => {
                let Some(o) = row["target"].as_str() else { return };
                let open = self.end(o);
                let c = &row["summary"]["values"]["content"];
                if let (Some(s), Some(n)) = (c["sha256"].as_str(), c["size"].as_u64()) {
                    // the replacement is what the open versions of the object now name
                    self.named.push(Named {
                        tenant: tenant.into(),
                        object: o.into(),
                        seq,
                        sha256: s.into(),
                        size: n,
                        current: !open.is_empty(),
                    });
                    let i = self.named.len() - 1;
                    for k in open {
                        self.open.insert(k, vec![i]);
                    }
                }
            }
            (_, "purged") => {
                let mut objects: Vec<&str> = row["summary"]["ids"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
                objects.extend(row["target"].as_str());
                for o in objects {
                    self.end(o);
                }
            }
            _ => {}
        }
    }

    /// No content of the object is current any more; returns the versions that were open.
    fn end(&mut self, object: &str) -> Vec<(String, String)> {
        let keys: Vec<(String, String)> = self.open.keys().filter(|k| k.0 == object).cloned().collect();
        for k in &keys {
            for i in self.open.remove(k).unwrap_or_default() {
                self.named[i].current = false;
            }
        }
        keys
    }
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
/// state; transactions after it with a redaction or purge go to `shipper/later/`. Returns the
/// contents the rows up to the state name.
async fn fetch_rows(store: &dyn ObjectStore, hc: &HeadChain, key: &SetKey, tenant: &str, out: &Path, until: Option<Until>, r: &mut ChainResult) -> Result<Vec<Named>> {
    use std::io::Write;
    let walk = manifests(store, hc).await?;
    // the state: known from the start, or found at the first transaction later than the time
    let mut cut: Option<i64> = match until {
        Some(Until::Seq(s)) => Some(s),
        Some(Until::Time(_)) => None,
        None => Some(hc.last),
    };
    let dir = out.join("changes").join(tenant);
    let later_path = out.join("shipper/later").join(format!("{tenant}.ndjson"));
    let mut later: Option<std::io::BufWriter<std::fs::File>> = None;
    let mut contents = Contents::default();
    let mut prev = ZERO.to_string();
    let mut seq = 0;
    for m in &walk {
        let Some(seg) = &m.segment else { continue };
        anyhow::ensure!(m.first == seq + 1, "gap after seq {seq} (next is {})", m.first);
        // line by line into the file: a segment is never held whole
        let path = dir.join(format!("{:020}.ndjson", m.first));
        let tmp = path.with_extension("ndjson.part");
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
                crate::journal::SegItem::Line { seq, line } if inside => {
                    if file.is_none() {
                        std::fs::create_dir_all(&dir)?;
                        file = Some(std::io::BufWriter::new(std::fs::File::create(&tmp)?));
                    }
                    let f = file.as_mut().context("file")?;
                    contents.line(tenant, seq, line);
                    f.write_all(line.as_bytes())?;
                    f.write_all(b"\n")?;
                }
                crate::journal::SegItem::Line { seq, line } => {
                    if std::mem::take(&mut first_line) {
                        head = line.to_string();
                    } else if line.contains("purge_log") && matches!(op_of(line).as_deref(), Some("redacted" | "purged")) {
                        if later.is_none() {
                            std::fs::create_dir_all(later_path.parent().context("later")?)?;
                            later = Some(std::io::BufWriter::new(std::fs::File::create(&later_path)?));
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
        let res = res.and_then(|h| {
            if let Some(f) = file.take() {
                f.into_inner().map_err(|e| e.into_error())?.sync_all()?;
                std::fs::rename(&tmp, &path)?;
            }
            Ok(h)
        });
        if res.is_err() {
            let _ = std::fs::remove_file(&tmp);
        }
        prev = res?;
        seq = m.last;
        r.verified_to = seq;
    }
    if let Some(f) = later {
        f.into_inner().map_err(|e| e.into_error())?.sync_all()?;
    }
    anyhow::ensure!(prev == hc.last_entry, "the entries do not end at the signed hash");
    r.hash = prev;
    r.fetched_to = cut.unwrap_or(hc.last).min(hc.last);
    Ok(contents.named)
}

fn op_of(line: &str) -> Option<String> {
    serde_json::from_str::<Value>(line).ok()?["op"].as_str().map(String::from)
}

fn blob_path(out: &Path, sha: &str) -> std::path::PathBuf {
    out.join("blobs").join(&sha[..2]).join(&sha[2..4]).join(sha)
}

/// What a set holds of a tenant: contents written and waived, by name, and its chain.
type Held = (BTreeMap<String, ObjRef>, BTreeSet<String>, String);

/// Phase contents: the contents `shipper/contents.ndjson` names as pending, from the set phase
/// rows read; current ones first, then the others from new to old. A content that cannot be
/// fetched stays pending and is reported; the run goes on.
async fn contents(root: Arc<dyn ObjectStore>, r: &Request<'_>) -> Result<VerifyReport> {
    let out = &r.out;
    let rec: FetchRecord = match std::fs::read(out.join("shipper/fetch.json")) {
        Ok(b) => serde_json::from_slice(&b).context("shipper/fetch.json")?,
        Err(_) => anyhow::bail!("{} holds no fetch of phase rows: run it first", out.display()),
    };
    anyhow::ensure!(out.join("export.json").exists(), "{} has no export.json: phase rows did not finish", out.display());
    if let Some(s) = &r.set {
        anyhow::ensure!(*s == rec.set, "the directory holds set {}, not {s}", rec.set);
    }
    let mut rep: VerifyReport = serde_json::from_slice(&std::fs::read(out.join("shipper/verify.json"))?).context("shipper/verify.json")?;
    let o = open(root, r, Some(&rec.set)).await?;
    for f in &o.findings {
        if !rep.findings.contains(f) {
            rep.findings.push(f.clone());
        }
    }
    let mut lines: Vec<ContentLine> = std::fs::read_to_string(out.join("shipper/contents.ndjson"))
        .context("shipper/contents.ndjson")?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()
        .context("shipper/contents.ndjson")?;
    // what the set holds per tenant: contents written and waived, by name
    let mut listed: BTreeMap<String, Held> = BTreeMap::new();
    let mut unread: BTreeMap<String, String> = BTreeMap::new();
    match &o.heads {
        None => {
            rep.heads_ok = false;
            for t in &rec.tenants {
                unread.insert(t.id.clone(), "no valid signed head state on the target".into());
            }
        }
        Some(h) => {
            for t in rec.tenants.iter().filter(|t| t.state > 0) {
                let Some(hc) = h.body.chains.iter().find(|c| c.chain == t.pseudonym) else {
                    unread.insert(t.id.clone(), "the head state has no chain for the tenant".into());
                    continue;
                };
                match manifests(&o.store, hc).await {
                    Ok(walk) => {
                        let mut blobs = BTreeMap::new();
                        let mut waived = BTreeSet::new();
                        for m in &walk {
                            for b in &m.blobs {
                                blobs.insert(b.name.clone(), b.obj(&hc.chain));
                            }
                            waived.extend(m.waived.iter().cloned());
                        }
                        listed.insert(t.id.clone(), (blobs, waived, hc.chain.clone()));
                    }
                    Err(e) => {
                        unread.insert(t.id.clone(), format!("{e:#}"));
                    }
                }
            }
        }
    }
    let mut problems: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for (t, e) in &unread {
        problems.entry(t.clone()).or_default().push(e.clone());
    }
    // current ones first, then from new to old
    let mut order: Vec<usize> = (0..lines.len()).filter(|&i| lines[i].state == "pending").collect();
    order.sort_by_key(|&i| (!lines[i].current, std::cmp::Reverse(lines[i].seq)));
    let mut budget = r.max_contents.unwrap_or(usize::MAX);
    for i in order {
        let l = &lines[i];
        if blob_path(out, &l.sha256).exists() {
            lines[i].state = "present".into();
            continue;
        }
        let Some((blobs, waived, chain)) = listed.get(&l.tenant) else { continue };
        let name = o.key.blob_name(&chain_of(&l.tenant), &l.sha256);
        if let Some(obj) = blobs.get(&name) {
            if budget == 0 {
                continue;
            }
            budget -= 1;
            match download(&o.store, &o.key, obj, &layout::blob_context(chain, &name), out, &l.sha256, l.size).await {
                Ok(()) => lines[i].state = "present".into(),
                Err(e) => problems
                    .entry(l.tenant.clone())
                    .or_default()
                    .push(format!("content of object {} at seq {}: {e:#}", l.object, l.seq)),
            }
        } else if waived.contains(&name) {
            lines[i].state = "waived".into();
        }
    }
    write_contents(out, &lines)?;
    for c in &mut rep.chains {
        let Some(t) = c.tenant.clone() else { continue };
        let of = |s: &str| -> Vec<String> {
            let mut v: Vec<String> = lines.iter().filter(|l| l.tenant == t && l.state == s).map(|l| l.object.clone()).collect();
            v.dedup();
            v
        };
        c.pending = of("pending");
        c.waived = of("waived");
        c.content_problems = problems.remove(&t).unwrap_or_default();
    }
    let mut rec = rec;
    rec.phases.contents = Some(r.now);
    rec.phases.complete = lines.iter().all(|l| l.state != "pending");
    write_json(&out.join("shipper/fetch.json"), &rec)?;
    settle(&mut rep);
    write_json(&out.join("shipper/verify.json"), &rep)?;
    Ok(rep)
}

/// One content, piece by piece into `shipper/tmp/`, checked against its row, then put in place.
async fn download(store: &dyn ObjectStore, key: &SetKey, obj: &ObjRef, ctx: &str, out: &Path, sha256: &str, size: u64) -> Result<()> {
    use sha2::Digest;
    use std::io::Write;
    anyhow::ensure!(sha256.len() == 64 && sha256.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')), "a row names no SHA-256");
    let path = blob_path(out, sha256);
    let tmp = out.join("shipper/tmp").join(format!("{sha256}.part"));
    std::fs::create_dir_all(tmp.parent().context("tmp")?)?;
    let mut file = std::io::BufWriter::new(std::fs::File::create(&tmp)?);
    let mut sha = sha2::Sha256::new();
    let mut n = 0u64;
    let res = crate::ship::read_record(store, key, obj, ctx, &mut |plain| {
        sha.update(&plain);
        n += plain.len() as u64;
        file.write_all(&plain)?;
        Ok(())
    })
    .await
    .and_then(|()| Ok(file.into_inner().map_err(|e| e.into_error())?.sync_all()?))
    .and_then(|()| {
        anyhow::ensure!(hex::encode(sha.finalize()) == sha256 && n == size, "the content differs from its row");
        std::fs::create_dir_all(path.parent().context("blob dir")?)?;
        std::fs::rename(&tmp, &path)?;
        Ok(())
    });
    if res.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    res
}

/// The operations of `changes` the restore knows.
const OPS: [&str; 6] = ["opened", "closed", "object", "state", "purged", "redacted"];

fn valid_sha(s: &str) -> bool {
    s.len() == 64 && s.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f'))
}

fn is_uuid(s: &str) -> bool {
    let groups: Vec<&str> = s.split('-').collect();
    groups.iter().map(|g| g.len()).collect::<Vec<_>>() == [8, 4, 4, 4, 12] && groups.iter().all(|g| g.chars().all(|c| c.is_ascii_hexdigit()))
}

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

/// Check a directory in the exchange format without a target, as the restore will read it:
/// `export.json` with an id; `tenants.json` naming every tenant under `changes/` and each of
/// them with transactions; per tenant gapless `seq` from 1, every file beginning with a whole
/// transaction, named after it and ending with a whole line, ending at the state `fetch.json`
/// names; every content named there (size and hash), pending or waived (with `complete`,
/// pending is an error). Returns the findings.
pub fn verify_export(dir: &Path, complete: bool) -> Result<Vec<String>> {
    let mut problems = vec![];
    anyhow::ensure!(dir.is_dir(), "{} is no directory", dir.display());
    match std::fs::read(dir.join("export.json")).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()) {
        None => problems.push("no readable export.json: the restore refuses the directory".into()),
        Some(v) => {
            if !v["exportId"].as_str().is_some_and(is_uuid) {
                problems.push("export.json has no exportId (a UUID)".into());
            }
            if !v["createdAt"].as_str().is_some_and(|s| DateTime::parse_from_rfc3339(s).is_ok()) {
                problems.push("export.json has no createdAt".into());
            }
        }
    }
    let listed: BTreeSet<String> = match std::fs::read(dir.join("tenants.json")).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()) {
        Some(v) => {
            let list = match &v {
                Value::Array(a) => Some(a),
                Value::Object(o) => o.get("tenants").and_then(Value::as_array),
                _ => None,
            };
            if list.is_none() {
                problems.push("tenants.json holds no list of tenants".into());
            }
            list.into_iter()
                .flatten()
                .filter(|t| t["purged"].as_bool() != Some(true))
                .filter_map(|t| t["id"].as_str().map(String::from))
                .collect()
        }
        None => {
            problems.push("no readable tenants.json".into());
            BTreeSet::new()
        }
    };
    let rec: Option<FetchRecord> = std::fs::read(dir.join("shipper/fetch.json")).ok().and_then(|b| serde_json::from_slice(&b).ok());
    let states: BTreeMap<String, String> = std::fs::read_to_string(dir.join("shipper/contents.ndjson"))
        .unwrap_or_default()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter_map(|v| Some((v["sha256"].as_str()?.to_string(), v["state"].as_str()?.to_string())))
        .collect();
    let mut tenants: Vec<_> = std::fs::read_dir(dir.join("changes"))
        .map(|r| r.filter_map(|e| e.ok()).map(|e| e.path()).collect())
        .unwrap_or_default();
    tenants.sort();
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut checked: BTreeMap<String, bool> = BTreeMap::new();
    for t in tenants {
        let tenant = t.file_name().and_then(|n| n.to_str()).unwrap_or_default().to_string();
        if !listed.contains(&tenant) {
            problems.push(format!("{tenant}: under changes/ but not in tenants.json"));
        }
        let mut files: Vec<_> = std::fs::read_dir(&t)?.filter_map(|e| e.ok()).map(|e| e.path()).collect();
        files.sort();
        let mut seq = 0i64;
        let mut named = vec![];
        for f in files {
            if f.extension().is_none_or(|x| x != "ndjson") {
                problems.push(format!("{}: not a file of changes (a fetch cut short?)", f.display()));
                continue;
            }
            let text = std::fs::read_to_string(&f)?;
            let stem = f.file_stem().and_then(|s| s.to_str()).unwrap_or_default();
            let first: i64 = if stem.len() == 20 { stem.parse().unwrap_or(-1) } else { -1 };
            if !text.ends_with('\n') {
                problems.push(format!("{}: the last line is cut short", f.display()));
            }
            let mut head_first = true;
            for l in text.lines() {
                match crate::source::parse_line(l) {
                    Ok(crate::source::Line::Head { seq: s, .. }) => {
                        if head_first && s != first {
                            problems.push(format!("{}: named {stem}, begins at {s}", f.display()));
                        }
                        if s != seq + 1 {
                            problems.push(format!("{tenant}: gap after seq {seq}"));
                        }
                        seq = s;
                        head_first = false;
                    }
                    Ok(crate::source::Line::Row { seq: s, op, .. }) if !head_first && s == seq => {
                        if !OPS.contains(&op.as_str()) {
                            problems.push(format!("{}: unknown op {op} at seq {s}", f.display()));
                        }
                        let mut c = Contents::default();
                        c.line(&tenant, s, l);
                        named.extend(c.named);
                        if l.contains("\"content\"") && op == "opened" {
                            let v: Value = serde_json::from_str(l).unwrap_or_default();
                            if !v["row"]["sha256"].as_str().is_some_and(valid_sha) || v["row"]["size"].as_u64().is_none() {
                                problems.push(format!("{}: a content row at seq {s} names no SHA-256 and size", f.display()));
                            }
                        }
                    }
                    Ok(crate::source::Line::End { .. }) => problems.push(format!("{}: the end line of the route", f.display())),
                    Ok(_) => problems.push(format!("{}: a line out of place at seq {seq}", f.display())),
                    Err(e) => problems.push(format!("{}: {e}", f.display())),
                }
            }
        }
        if seq == 0 {
            problems.push(format!("{tenant}: no transactions"));
        }
        if let Some(st) = rec.as_ref().and_then(|r| r.tenants.iter().find(|x| x.id == tenant)).map(|x| x.state)
            && st != seq
        {
            problems.push(format!("{tenant}: the rows end at seq {seq}, the state of the fetch is {st}"));
        }
        for n in named {
            if !valid_sha(&n.sha256) {
                continue;
            }
            let p = blob_path(dir, &n.sha256);
            if p.exists() {
                let ok = *checked
                    .entry(n.sha256.clone())
                    .or_insert_with(|| file_digest(&p).is_ok_and(|(h, size)| h == n.sha256 && size == n.size));
                if !ok {
                    problems.push(format!("{tenant}: content of object {} at seq {} differs from its row", n.object, n.seq));
                }
                continue;
            }
            match states.get(&n.sha256).map(String::as_str) {
                Some("waived") => {}
                Some("pending") if !complete => {}
                _ => problems.push(format!("{tenant}: content of object {} at seq {} is missing", n.object, n.seq)),
            }
        }
        seen.insert(tenant);
    }
    for t in listed.difference(&seen) {
        problems.push(format!("{t}: in tenants.json without transactions under changes/"));
    }
    Ok(problems)
}
