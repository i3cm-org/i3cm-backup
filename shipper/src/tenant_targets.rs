//! Tenant targets from the tenants' change streams.
//!
//! A tenant admin creates `backup:Target` (`scope = "tenant"`) and `backup:Holder` objects in
//! their own tenant. The drone learns of them from that tenant's change stream, which it reads
//! with its right `backup` anyway: it evaluates the rows of the type tables of both types, the
//! links at the end `holders`, and deletions. It needs no right in the tenant and no other route.
//!
//! * **Discovery state** (`state/discovery.json`): per tenant of the scope, the `seq` up to which
//!   the stream was evaluated, and the targets, holders and links found. When a target of the
//!   drone reads a tenant anyway, its lines are evaluated in passing ([`Tap`]); a tenant no target
//!   reads at that position is read for discovery only: nothing is written, no content fetched.
//! * **Targets take effect at the end of the stream:** a stream read from 0 shows old versions
//!   first. A tenant's targets count only once its discovery has reached the highest `seq` the
//!   tenant list named at the start of that round ([`TenantFound::ready`]).
//! * **Foreign input:** the objects are the tenant's. A target is named `<tenant id>/<name>`, its
//!   prefix is fixed (`<tenant id>/<name>/`), its policy is bounded, it may back up its own tenant
//!   only, and at most five targets per tenant count (the first five created). Whether its
//!   address and bucket match the operator's entry in `s3-credentials`, and whether the host is
//!   among the egress names, the deployment checks ([`crate::deploy`]).
//! * **Rows** as the kernel writes them: the type tables `t_backup_target` and `t_backup_holder`
//!   (one row per version, columns named after the attributes), the reference table
//!   `r_backup_target_holders` (`aId` the target, `bId` the holder), and `object_state` with
//!   `deletedAt` for a deletion (kernels before 0.13.0-alpha.2 write a deletion as `object_change`
//!   and `object_state` only, without the type: the ids found tell; later ones also write the row
//!   of the type table with `deletedAt`). Rows of one transaction are
//!   evaluated together: closed rows first, then opened ones, then deletions.

use crate::config::{ScopeKind, Target};
use crate::source::{Line, Source, SourceError, Tenant, parse_line};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

/// The type table of `backup:Target`.
pub const TARGET_TABLE: &str = "t_backup_target";
/// The type table of `backup:Holder`.
pub const HOLDER_TABLE: &str = "t_backup_holder";
/// The reference table of the end `holders` of `backup:Target`.
pub const LINK_TABLE: &str = "r_backup_target_holders";
/// Answers of `changes` read for discovery only in one tick, over all tenants.
pub const ANSWERS_PER_TICK: usize = 50;
/// Lines one read keeps for discovery, at most; a read of a target that keeps more is not given
/// to discovery (discovery reads the tenant itself).
pub const KEEP_LINES_MAX: usize = 10_000;
/// Bytes one read keeps for discovery, at most.
pub const KEEP_BYTES_MAX: usize = 4 << 20;
/// Reads waiting for discovery per target, at most; beyond, discovery reads the tenant itself.
pub const READS_MAX: usize = 1_000;
/// Object ids a read knows per tenant, at most.
pub const KNOWN_MAX: usize = 20_000;
/// Targets kept per tenant: the first five created ([`crate::discovery::TARGETS_MAX`]).
pub const TARGETS_KEPT: usize = crate::discovery::TARGETS_MAX;
/// Targets beyond the fifth kept by name only, per tenant.
pub const EXTRA_KEPT: usize = 100;
/// Holders kept per tenant.
pub const HOLDERS_KEPT: usize = 250;
/// Links at the end `holders` kept per tenant.
pub const LINKS_KEPT: usize = 250;
/// Targets of one tenant named one by one among the targets that cannot be used.
pub const PROBLEMS_PER_TENANT: usize = 5;
/// Characters of a text from a tenant in a reason or a hint, at most.
pub const TEXT_MAX: usize = 200;
/// Characters of the policy of a tenant's target, at most.
pub const POLICY_MAX: usize = 4096;

/// A text from a tenant as one line of at most `max` characters (control characters become
/// spaces).
pub fn cut_to(s: &str, max: usize) -> String {
    let s: String = s.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
    if s.chars().count() > max { s.chars().take(max).collect::<String>() + "…" } else { s }
}

/// A text from a tenant as one line of at most [`TEXT_MAX`] characters.
pub fn one_line(s: &str) -> String {
    cut_to(s, TEXT_MAX)
}

/// What a read keeps of a line: a row of the two types or their link, whole; of a deletion only
/// the object's id.
#[derive(Debug, Clone, PartialEq)]
pub enum Kept {
    Row(String),
    Deleted(String),
}

/// Lines of `changes` a target read, kept for discovery: the read began after `from` and reached
/// `to` without a gap.
#[derive(Debug, Clone, Default)]
pub struct TapRead {
    pub tenant: String,
    pub from: i64,
    pub to: i64,
    pub lines: Vec<(i64, Kept)>,
}

/// What the targets of a drone leave for discovery, and the ids of the objects discovery knows
/// per tenant (deletions of other objects are not kept).
#[derive(Debug, Default)]
pub struct TapState {
    /// Discovery takes the reads. Off (without the module, run by hand): nothing is kept.
    pub on: bool,
    pub reads: Vec<TapRead>,
    pub known: BTreeMap<String, BTreeSet<String>>,
}

/// Where the targets of a drone leave what they read for discovery.
pub type Tap = Arc<Mutex<TapState>>;

/// A keep for a read of `tenant` by a target, knowing the ids discovery knows; of a tenant
/// discovery has not named yet every deletion is kept.
pub fn tap_keep(tap: &Tap, tenant: &str) -> Keep {
    let t = tap.lock().unwrap_or_else(|e| e.into_inner());
    if t.on { Keep::new(t.known.get(tenant).cloned()) } else { Keep::off() }
}

/// Give a read to discovery; one that kept too much is left out (discovery reads the tenant
/// itself, answer by answer).
pub fn tap_push(tap: &Tap, tenant: &str, from: i64, to: i64, keep: Keep) {
    if to <= from || keep.off {
        return;
    }
    if keep.over() {
        tracing::debug!(tenant, "a read kept more than discovery takes in passing; discovery reads the tenant itself");
        return;
    }
    let mut t = tap.lock().unwrap_or_else(|e| e.into_inner());
    if !t.on || t.reads.len() >= READS_MAX {
        return;
    }
    if let Some(k) = keep.known {
        t.known.insert(tenant.to_string(), k);
    }
    t.reads.push(TapRead {
        tenant: tenant.to_string(),
        from,
        to,
        lines: keep.lines,
    });
}

enum Class {
    Row(Option<String>),
    Deleted(String),
}

/// Whether a line of `changes` may matter for discovery: a row of the tables of the two types or
/// of their link, or a state row that marks an object deleted. A cheap test on the text first,
/// then the table exactly.
fn classify(line: &str) -> Option<Class> {
    let row = line.contains(TARGET_TABLE) || line.contains(HOLDER_TABLE) || line.contains(LINK_TABLE);
    let deletion = line.contains("\"object_state\"") && line.contains("\"deletedAt\"") && !line.contains("\"deletedAt\": null") && !line.contains("\"deletedAt\":null");
    if !row && !deletion {
        return None;
    }
    let v: Value = serde_json::from_str(line).ok()?;
    match v["table"].as_str()? {
        TARGET_TABLE | HOLDER_TABLE => Some(Class::Row(v["row"]["objectId"].as_str().map(String::from))),
        LINK_TABLE => Some(Class::Row(None)),
        "object_state" if v["op"] == "opened" && v["row"]["deletedAt"].is_string() => v["row"]["objectId"].as_str().map(|i| Class::Deleted(i.to_string())),
        _ => None,
    }
}

/// The lines one read keeps for discovery, bounded ([`KEEP_LINES_MAX`], [`KEEP_BYTES_MAX`]).
#[derive(Debug, Clone, Default)]
pub struct Keep {
    pub lines: Vec<(i64, Kept)>,
    bytes: usize,
    /// Lines that would have been kept beyond the bounds.
    pub dropped: u64,
    /// The ids of objects of the two types known: a deletion of another object is not kept.
    /// `None`: every deletion is kept (checked when merged into a read that knows).
    known: Option<BTreeSet<String>>,
    /// Nobody takes what is kept: nothing is.
    off: bool,
}

impl Keep {
    /// Keeps nothing.
    pub fn off() -> Keep {
        Keep { off: true, ..Default::default() }
    }

    pub fn new(known: Option<BTreeSet<String>>) -> Keep {
        Keep { known, ..Default::default() }
    }

    /// More was read than kept.
    pub fn over(&self) -> bool {
        self.dropped > 0
    }

    fn push(&mut self, seq: i64, k: Kept) {
        let n = 16
            + match &k {
                Kept::Row(l) => l.len(),
                Kept::Deleted(i) => i.len(),
            };
        if self.lines.len() >= KEEP_LINES_MAX || self.bytes + n > KEEP_BYTES_MAX {
            self.dropped += 1;
            return;
        }
        self.bytes += n;
        self.lines.push((seq, k));
    }

    fn deleted(&mut self, seq: i64, id: String) {
        if self.known.as_ref().is_none_or(|k| k.contains(&id)) {
            self.push(seq, Kept::Deleted(id));
        }
    }

    /// One line of transaction `seq`.
    pub fn line(&mut self, seq: i64, line: &str) {
        if self.off {
            return;
        }
        match classify(line) {
            Some(Class::Row(id)) => {
                if let (Some(k), Some(id)) = (self.known.as_mut(), id) {
                    if k.len() >= KNOWN_MAX && !k.contains(&id) {
                        self.dropped += 1;
                        return;
                    }
                    k.insert(id);
                }
                self.push(seq, Kept::Row(line.to_string()));
            }
            Some(Class::Deleted(id)) => self.deleted(seq, id),
            None => {}
        }
    }

    /// What another keep holds (a large transaction streamed on its own), after this one's lines.
    pub fn merge(&mut self, other: &Keep) {
        if self.off {
            return;
        }
        self.dropped += other.dropped;
        for (seq, k) in &other.lines {
            match k {
                Kept::Row(l) => self.line(*seq, l),
                Kept::Deleted(id) => self.deleted(*seq, id.clone()),
            }
        }
    }
}

/// A target found in a tenant: the `seq` of its first version, its attributes now (the ones the
/// drone uses, texts bounded).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FoundTarget {
    pub since: i64,
    pub attributes: Value,
}

/// A link at the end `holders`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FoundLink {
    pub target: String,
    pub holder: String,
    #[serde(default)]
    pub rank: Option<i64>,
}

/// What discovery knows of one tenant, bounded: five targets ([`TARGETS_KEPT`]), the names of
/// those beyond ([`EXTRA_KEPT`]), [`HOLDERS_KEPT`] holders and [`LINKS_KEPT`] links; what does
/// not fit is counted in `ignored`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct TenantFound {
    /// Evaluated up to this `seq`.
    pub seq: i64,
    /// Discovery reached the end of the stream once: the targets count.
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub life_id: Option<String>,
    #[serde(default)]
    pub created_at: Option<String>,
    /// By object id.
    #[serde(default)]
    pub targets: BTreeMap<String, FoundTarget>,
    /// Targets created after the fifth, by object id: their names only.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extra: BTreeMap<String, String>,
    /// The recipient of each holder, by object id.
    #[serde(default)]
    pub holders: BTreeMap<String, String>,
    /// By link id.
    #[serde(default)]
    pub links: BTreeMap<String, FoundLink>,
    /// Rows left out: more objects than discovery keeps, or a transaction too large.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub ignored: u64,
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// The discovery state of the drone (`state/discovery.json`).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Discovery {
    #[serde(default)]
    pub tenants: BTreeMap<String, TenantFound>,
}

impl Discovery {
    pub fn path(state_dir: &Path) -> PathBuf {
        state_dir.join("discovery.json")
    }

    /// The state on the volume; `None` when there is none (a new drone, or a lost state). A
    /// damaged file counts as none: discovery starts over.
    pub fn load(state_dir: &Path) -> Option<Discovery> {
        let d = std::fs::read(Self::path(state_dir)).ok()?;
        match serde_json::from_slice(&d) {
            Ok(x) => Some(x),
            Err(e) => {
                tracing::warn!("{} is damaged ({e}); discovery starts over", Self::path(state_dir).display());
                None
            }
        }
    }

    pub fn save(&self, state_dir: &Path) -> anyhow::Result<()> {
        crate::state::write_atomic(&Self::path(state_dir), &serde_json::to_vec(self)?)
    }

    /// The ids of the objects found per tenant (for [`TapState::known`]).
    pub fn known(&self) -> BTreeMap<String, BTreeSet<String>> {
        self.tenants
            .iter()
            .map(|(t, f)| (t.clone(), f.targets.keys().chain(f.extra.keys()).chain(f.holders.keys()).cloned().collect()))
            .collect()
    }

    /// What decides the configuration, without the positions (saved at once when it changes).
    pub fn found_part(&self) -> String {
        self.tenants
            .iter()
            .map(|(t, f)| format!("{t}\0{}\0{:?}\0{:?}\0{:?}\0{:?}\0{}\n", f.ready, f.targets, f.extra, f.holders, f.links, f.ignored))
            .collect()
    }
}

fn row_id<'a>(row: &'a Value, k: &str) -> Option<&'a str> {
    row[k].as_str()
}

/// The attributes of a type table row the drone uses, texts bounded.
fn attributes(row: &Value) -> Value {
    let mut out = serde_json::Map::new();
    for k in [
        "name",
        "scope",
        "endpoint",
        "bucket",
        "prefix",
        "plaintext",
        "virtualHost",
        "location",
        "avv",
        "policy",
        "tenants",
    ] {
        let v = match &row[k] {
            Value::String(s) => Value::String(cut_to(s, if k == "policy" { POLICY_MAX } else { TEXT_MAX })),
            Value::Array(l) => Value::Array(
                l.iter()
                    .take(2)
                    .map(|x| match x {
                        Value::String(s) => Value::String(cut_to(s, 64)),
                        _ => Value::Null,
                    })
                    .collect(),
            ),
            Value::Bool(b) => Value::Bool(*b),
            Value::Null => continue,
            _ => Value::String("(not text)".into()),
        };
        out.insert(k.to_string(), v);
    }
    Value::Object(out)
}

/// The name of a target row for a hint: its name when valid, else `object-<id>`.
fn name_of(row: &Value, id: &str) -> String {
    row["name"]
        .as_str()
        .filter(|n| crate::keys::valid_name(n))
        .map_or_else(|| format!("object-{}", cut_to(id, 64)), String::from)
}

impl TenantFound {
    /// Evaluate the rows of one transaction (each the whole line of `changes`) and the objects it
    /// deleted.
    pub fn apply_txn(&mut self, seq: i64, lines: &[Value], deleted: &[String]) {
        let table = |v: &Value| v["table"].as_str().unwrap_or_default().to_string();
        let op = |v: &Value| v["op"].as_str().unwrap_or_default().to_string();
        let mut closed: BTreeSet<String> = BTreeSet::new();
        let mut opened: BTreeSet<String> = BTreeSet::new();
        for v in lines.iter().filter(|v| op(v) == "closed") {
            let row = &v["row"];
            match table(v).as_str() {
                TARGET_TABLE | HOLDER_TABLE => {
                    if let Some(id) = row_id(row, "objectId") {
                        closed.insert(id.to_string());
                    }
                }
                LINK_TABLE => {
                    if let Some(id) = row_id(row, "id") {
                        self.links.remove(id);
                    }
                }
                _ => {}
            }
        }
        for v in lines.iter().filter(|v| op(v) == "opened") {
            let row = &v["row"];
            let gone = row["deletedAt"].is_string();
            match table(v).as_str() {
                TARGET_TABLE => {
                    let Some(id) = row_id(row, "objectId") else { continue };
                    opened.insert(id.to_string());
                    if gone {
                        self.targets.remove(id);
                        self.extra.remove(id);
                    } else if !self.targets.contains_key(id) && self.targets.len() >= TARGETS_KEPT {
                        // created after the fifth: its name only
                        if self.extra.len() < EXTRA_KEPT || self.extra.contains_key(id) {
                            self.extra.insert(id.to_string(), name_of(row, id));
                        } else {
                            self.ignored += 1;
                        }
                    } else {
                        let since = self.targets.get(id).map_or(seq, |t| t.since);
                        self.extra.remove(id);
                        self.targets.insert(
                            id.to_string(),
                            FoundTarget {
                                since,
                                attributes: attributes(row),
                            },
                        );
                    }
                }
                HOLDER_TABLE => {
                    let Some(id) = row_id(row, "objectId") else { continue };
                    opened.insert(id.to_string());
                    if gone {
                        self.holders.remove(id);
                    } else if !self.holders.contains_key(id) && self.holders.len() >= HOLDERS_KEPT {
                        self.ignored += 1;
                    } else {
                        self.holders.insert(id.to_string(), cut_to(row["recipient"].as_str().unwrap_or_default(), TEXT_MAX));
                    }
                }
                _ => {}
            }
        }
        // links after the targets of the same transaction
        for v in lines.iter().filter(|v| op(v) == "opened" && table(v) == LINK_TABLE) {
            let row = &v["row"];
            if let (Some(id), Some(a), Some(b)) = (row_id(row, "id"), row_id(row, "aId"), row_id(row, "bId")) {
                // links of a target beyond the fifth too: it may take a free place later
                let used = self.targets.contains_key(a);
                if !used && !self.extra.contains_key(a) {
                    continue;
                }
                if !self.links.contains_key(id) && self.links.len() >= LINKS_KEPT {
                    // the links of deleted targets go first: nothing in use is left out. All of one
                    // target at once: restored with some of its holders only, it would silently
                    // encrypt for too few; without any it is refused
                    let gone = self.links.values().find(|l| !self.lives(&l.target)).map(|l| l.target.clone());
                    if let Some(t) = gone {
                        self.links.retain(|_, l| l.target != t);
                    }
                }
                if !self.links.contains_key(id) && self.links.len() >= LINKS_KEPT {
                    self.ignored += 1;
                    // the links of the targets in use come first
                    let spare = self.links.iter().find(|(_, l)| !self.targets.contains_key(&l.target)).map(|(i, _)| i.clone());
                    match spare.filter(|_| used) {
                        Some(i) => self.links.remove(&i),
                        None => continue,
                    };
                }
                self.links.insert(
                    id.to_string(),
                    FoundLink {
                        target: a.to_string(),
                        holder: b.to_string(),
                        rank: row["rank"].as_i64(),
                    },
                );
            }
        }
        // deletions (on 0.12.8 a state row without the type), and a version closed with none
        // opened: the type left the object
        for id in deleted.iter().chain(closed.difference(&opened)) {
            self.targets.remove(id);
            self.extra.remove(id);
            self.holders.remove(id);
        }
        // The links of a deleted target stay: a kernel that ends them with the delete closes their
        // rows in the same transaction (above). One that keeps them has no reason to name them
        // again should the target be restored (no kernel restores objects yet), and it would come
        // back without its holders.
    }

    /// A target in use or beyond the fifth, not a deleted one.
    fn lives(&self, target: &str) -> bool {
        self.targets.contains_key(target) || self.extra.contains_key(target)
    }

    /// Evaluate kept lines (in `seq` order) above the position.
    fn apply_lines(&mut self, lines: &[(i64, Kept)]) {
        let mut by: BTreeMap<i64, (Vec<Value>, Vec<String>)> = BTreeMap::new();
        for (seq, k) in lines.iter().filter(|(s, _)| *s > self.seq) {
            let e = by.entry(*seq).or_default();
            match k {
                Kept::Row(l) => {
                    if let Ok(v) = serde_json::from_str::<Value>(l) {
                        e.0.push(v);
                    }
                }
                Kept::Deleted(id) => e.1.push(id.clone()),
            }
        }
        for (seq, (rows, deleted)) in by {
            self.apply_txn(seq, &rows, &deleted);
        }
    }

    /// Evaluate the kept lines of a read above the position; the position moves to the end of
    /// the read.
    pub fn apply_read(&mut self, r: &TapRead) {
        self.apply_lines(&r.lines);
        self.seq = self.seq.max(r.to);
    }

    fn known(&self) -> BTreeSet<String> {
        self.targets.keys().chain(self.extra.keys()).chain(self.holders.keys()).cloned().collect()
    }

    /// The recipients of a target's holders, in the order of the end; a holder that is gone
    /// (deleted) counts as removed.
    fn recipients(&self, target: &str) -> Vec<(String, String)> {
        let mut l: Vec<(&String, &FoundLink)> = self.links.iter().filter(|(_, l)| l.target == target).collect();
        l.sort_by_key(|(id, l)| (l.rank.unwrap_or(i64::MAX), (*id).clone()));
        l.into_iter()
            .filter_map(|(_, l)| self.holders.get(&l.holder).map(|r| (l.holder.clone(), r.clone())))
            .collect()
    }
}

/// The tenant target of a `backup:Target` found in tenant `tenant`, or why it cannot be used
/// (one line, texts of the tenant bounded).
pub fn target_of(tenant: &str, a: &Value, recipients: &[(String, String)], buffer_budget: u64) -> Result<Target, String> {
    check_target(tenant, a, recipients, buffer_budget).map_err(|e| one_line(&e))
}

fn check_target(tenant: &str, a: &Value, recipients: &[(String, String)], buffer_budget: u64) -> Result<Target, String> {
    match a["scope"].as_str() {
        Some("tenant") => {}
        Some(s) => return Err(format!("scope is {:?}: a target in a tenant backs up that tenant only (scope tenant)", cut_to(s, 40))),
        None => return Err("scope is missing: a target in a tenant backs up that tenant only (scope tenant)".into()),
    }
    match &a["tenants"] {
        Value::Null => {}
        Value::Array(l) if l.is_empty() || (l.len() == 1 && l[0].as_str() == Some(tenant)) => {}
        _ => return Err("tenants names another tenant: a target in a tenant backs up that tenant only".into()),
    }
    if a["prefix"].as_str().is_some_and(|p| !p.trim().is_empty()) {
        return Err("prefix is set: the prefix of a tenant target is fixed (<tenant id>/<name>/)".into());
    }
    if recipients.len() > crate::discovery::HOLDERS_MAX {
        return Err(format!("more than {} holders", crate::discovery::HOLDERS_MAX));
    }
    let mut rs = vec![];
    for (id, r) in recipients {
        if crate::crypto::parse_recipient(r).is_err() {
            return Err(format!("holder {} has no valid age recipient", cut_to(id, 64)));
        }
        rs.push(r.trim().to_string());
    }
    // the checks of a target object, as an instance target without tenants and prefix
    let mut x = a.clone();
    x["scope"] = Value::from("instance");
    x["tenants"] = Value::Null;
    x["prefix"] = Value::Null;
    let mut t = crate::discovery::target_of(&x, &rs, buffer_budget)?;
    if !t.policy.lock.require {
        return Err("policy lock.require is false: a tenant target is written with Object Lock only".into());
    }
    let own = t.name.clone();
    t.name = format!("{tenant}/{own}");
    t.scope = ScopeKind::Tenant;
    t.tenant = Some(tenant.to_string());
    t.tenants = vec![];
    t.s3.prefix = format!("{tenant}/{own}/");
    t.validate_shipping().map_err(|e| format!("{e:#}"))?;
    Ok(t)
}

/// The key of a tenant's targets that cannot be used beyond those named one by one.
pub fn others_key(tenant: &str) -> String {
    format!("{tenant}/(others)")
}

/// The tenant targets of the tenants whose discovery reached the end of their stream, and the
/// targets that cannot be used, with why (by full name; an object without a usable name as
/// `<tenant id>/object-<id>`). At most [`PROBLEMS_PER_TENANT`] are named per tenant, the rest
/// in one entry ([`others_key`]).
pub fn found(d: &Discovery, buffer_budget: u64) -> (Vec<Target>, BTreeMap<String, String>) {
    let mut out = vec![];
    let mut problems = BTreeMap::new();
    for (tenant, f) in d.tenants.iter().filter(|(_, f)| f.ready) {
        let mut order: Vec<(&String, &FoundTarget)> = f.targets.iter().collect();
        order.sort_by_key(|(id, t)| (t.since, (*id).clone()));
        let mut names = BTreeSet::new();
        let mut mine: Vec<(String, String)> = vec![];
        for (id, t) in order {
            let a = &t.attributes;
            let key = format!("{tenant}/{}", name_of(a, id));
            if !names.insert(key.clone()) {
                mine.push((format!("{tenant}/object-{}", cut_to(id, 64)), format!("the name {key} is taken by another target")));
                continue;
            }
            match target_of(tenant, a, &f.recipients(id), buffer_budget) {
                Ok(t) => out.push(t),
                Err(why) => mine.push((key, why)),
            }
        }
        for (id, name) in &f.extra {
            let key = format!("{tenant}/{name}");
            let key = if names.insert(key.clone()) {
                key
            } else {
                format!("{tenant}/object-{}", cut_to(id, 64))
            };
            mine.push((
                key,
                format!("more than {} targets in the tenant; this one was created after the fifth", crate::discovery::TARGETS_MAX),
            ));
        }
        let more = mine.len().saturating_sub(PROBLEMS_PER_TENANT);
        for (k, why) in mine.into_iter().take(PROBLEMS_PER_TENANT) {
            problems.insert(k, why);
        }
        if more > 0 || f.ignored > 0 {
            let mut why = vec![];
            if more > 0 {
                why.push(format!("{more} more targets of the tenant cannot be used"));
            }
            if f.ignored > 0 {
                why.push(format!("{} rows of the tenant's targets and holders were left out (more than discovery keeps)", f.ignored));
            }
            problems.insert(others_key(tenant), why.join("; "));
        }
    }
    (out, problems)
}

/// Make the discovery of a tenant fit its row in the tenant list: a lower highest `seq`, another
/// life or another creation time means the stream was rewound or numbered anew; discovery of that
/// tenant starts over (its targets count again once it reached the end). Whether it started over.
pub fn check_source(f: &mut TenantFound, t: &Tenant) -> bool {
    let differs = |a: &Option<String>, b: &Option<String>| a.is_some() && b.is_some() && a != b;
    let rewound = f.seq > t.seq || differs(&f.life_id, &t.life_id) || differs(&f.created_at, &t.created_at);
    if rewound {
        tracing::warn!(tenant = %t.id, "the tenant's change stream was rewound or numbered anew; discovery of its targets starts over");
        *f = TenantFound::default();
    }
    if t.life_id.is_some() {
        f.life_id = t.life_id.clone();
    }
    if t.created_at.is_some() {
        f.created_at = t.created_at.clone();
    }
    rewound
}

/// Read a tenant for discovery only, from its position up to `until`, at most `answers` answers
/// (counted down): whole answers without a gap are evaluated, nothing else is kept and no
/// content fetched. `429 backup.too_many` ends the reading of this tick quietly. Rows beyond the
/// bounds of a read are counted as left out.
pub async fn read(source: &dyn Source, tenant: &str, f: &mut TenantFound, until: i64, max_rows: i64, answers: &mut usize) -> Result<(), SourceError> {
    while *answers > 0 && f.seq < until {
        *answers -= 1;
        let mut lines = match source.changes(tenant, f.seq, max_rows).await {
            Ok(l) => l,
            Err(SourceError::TooMany(_)) => {
                *answers = 0;
                return Ok(());
            }
            Err(e) => return Err(e),
        };
        let mut expect = f.seq + 1;
        let mut keep = Keep::new(Some(f.known()));
        let mut end = None;
        let mut cur = None;
        while let Some(l) = lines.next_line().await? {
            match parse_line(&l)? {
                Line::Head { seq, .. } => {
                    if seq != expect {
                        return Err(SourceError::Other(format!("the answer goes from seq {} to {seq}", expect - 1)));
                    }
                    expect = seq + 1;
                    cur = Some(seq);
                }
                Line::Row { seq, .. } => {
                    if cur != Some(seq) {
                        return Err(SourceError::Other(format!("a row of seq {seq} outside its transaction")));
                    }
                    keep.line(seq, &l);
                }
                Line::End { seq, more } => {
                    end = Some((seq, more));
                    break;
                }
            }
        }
        let Some((seq, more)) = end else {
            return Err(SourceError::Other("an answer ended without its end line".into()));
        };
        if seq != expect - 1 {
            return Err(SourceError::Other(format!("the end line names seq {seq}, the answer ends at {}", expect - 1)));
        }
        if keep.over() {
            tracing::warn!(
                tenant,
                "discovery of tenant targets: {} rows of one answer left out (more than discovery keeps)",
                keep.dropped
            );
            f.ignored += keep.dropped;
        }
        f.apply_lines(&keep.lines);
        f.seq = f.seq.max(seq);
        if !more {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const T: &str = "7e5a0000-0000-4000-8000-000000000001";
    const R: &str = "age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p";

    fn line(seq: i64, table: &str, op: &str, row: Value) -> Value {
        json!({"seq": seq, "table": table, "op": op, "row": row})
    }

    fn target(id: &str, seq: i64, name: &str) -> Value {
        line(
            seq,
            TARGET_TABLE,
            "opened",
            json!({"objectId": id, "validFrom": 10, "validTo": null, "deletedAt": null, "name": name, "scope": "tenant",
                   "endpoint": "https://s3.example.org", "bucket": "b", "plaintext": null, "virtualHost": null, "policy": null,
                   "tenants": null, "prefix": null, "location": null, "avv": null}),
        )
    }

    fn deletion(seq: i64, id: &str) -> Vec<Value> {
        vec![
            line(seq, "object_change", "opened", json!({"objectId": id, "txn": 20, "kind": 2})),
            line(seq, "object_state", "closed", json!({"objectId": id, "validFrom": 10})),
            line(
                seq,
                "object_state",
                "opened",
                json!({"objectId": id, "validFrom": 20, "deletedAt": "2026-12-20T10:00:00Z", "roomId": null}),
            ),
        ]
    }

    /// The lines of one transaction as a read keeps and evaluates them.
    fn apply(f: &mut TenantFound, seq: i64, lines: &[Value]) {
        let mut k = Keep::new(Some(f.known()));
        for l in lines {
            k.line(seq, &l.to_string());
        }
        f.apply_lines(&k.lines);
        f.seq = seq;
    }

    #[test]
    fn rows_of_the_kernel_make_targets_and_holders() {
        let mut f = TenantFound::default();
        apply(
            &mut f,
            1,
            &[
                line(
                    1,
                    HOLDER_TABLE,
                    "opened",
                    json!({"objectId": "h", "validFrom": 9, "validTo": null, "deletedAt": null, "name": "h", "recipient": R}),
                ),
                target("a", 1, "inhouse"),
                line(
                    1,
                    LINK_TABLE,
                    "opened",
                    json!({"id": "l", "aId": "a", "bId": "h", "rank": null, "validFrom": 9, "validTo": null, "seq": 4}),
                ),
            ],
        );
        f.ready = true;
        let d = Discovery {
            tenants: [(T.to_string(), f.clone())].into(),
        };
        let (ts, p) = found(&d, 128 << 20);
        assert!(p.is_empty(), "{p:?}");
        assert_eq!(ts.len(), 1);
        let t = &ts[0];
        assert_eq!(t.name, format!("{T}/inhouse"));
        assert_eq!(t.s3.prefix, format!("{T}/inhouse/"));
        assert_eq!((t.scope, t.tenant.as_deref(), t.holders.clone()), (ScopeKind::Tenant, Some(T), vec![R.to_string()]));
        assert!(t.encrypt && t.s3.path_style);
        // an update: closed then opened, the first seq stays
        let mut u = target("a", 2, "inhouse");
        u["row"]["bucket"] = json!("c");
        apply(&mut f, 2, &[line(2, TARGET_TABLE, "closed", json!({"objectId": "a", "validFrom": 10})), u]);
        assert_eq!((f.targets["a"].since, f.targets["a"].attributes["bucket"].as_str()), (1, Some("c")));
        // the link ends: the holder is gone from the target
        apply(&mut f, 3, &[line(3, LINK_TABLE, "closed", json!({"id": "l", "validFrom": 9}))]);
        assert!(f.recipients("a").is_empty());
        // a deletion on 0.12.8: object_change and object_state only
        let mut marked = f.clone();
        apply(&mut f, 4, &deletion(4, "a"));
        assert!(f.targets.is_empty());
        // from 0.13.0-alpha.2 on also the row of the type table, with `deletedAt`
        let mut row = target("a", 4, "x");
        row["row"]["deletedAt"] = json!("2026-12-25T07:18:58Z");
        // on its own, so that the rows of `object_state` do not hide what it does
        let lines = vec![line(4, TARGET_TABLE, "closed", json!({"objectId": "a", "validFrom": 10})), row];
        assert!(!marked.targets.is_empty() && !marked.holders.is_empty());
        apply(&mut marked, 4, &lines);
        assert!(marked.targets.is_empty() && marked.extra.is_empty());
        let holders: Vec<String> = marked.holders.keys().cloned().collect();
        for h in &holders {
            let gone = json!({"objectId": h, "validFrom": 20, "deletedAt": "2026-12-25T07:18:58Z", "name": h, "recipient": R});
            let closed = line(5, HOLDER_TABLE, "closed", json!({"objectId": h, "validFrom": 9}));
            apply(&mut marked, 5, &[closed, line(5, HOLDER_TABLE, "opened", gone)]);
        }
        assert!(marked.holders.is_empty());
    }

    #[test]
    fn only_rows_of_the_tables_and_deletions_of_known_objects_are_kept() {
        let mut k = Keep::new(Some(["a".to_string()].into()));
        k.line(1, &target("b", 1, "x").to_string());
        // a row of another table naming the tables in its text
        k.line(
            1,
            &line(1, "t_crm_note", "opened", json!({"objectId": "n", "text": "t_backup_target r_backup_target_holders"})).to_string(),
        );
        k.line(1, r#"{"seq":1,"table":"object_state","op":"opened","row":{"objectId": "z", "deletedAt": null}}"#);
        // deletions: of known ids (a, and b seen before in this read) as the id only, not of others
        for id in ["a", "b", "c"] {
            k.line(2, &deletion(2, id)[2].to_string());
        }
        assert_eq!(k.lines.len(), 3, "{:?}", k.lines);
        assert!(matches!(&k.lines[0].1, Kept::Row(_)));
        assert_eq!(
            k.lines[1..].iter().map(|(_, x)| x.clone()).collect::<Vec<_>>(),
            vec![Kept::Deleted("a".into()), Kept::Deleted("b".into())]
        );
    }

    #[test]
    fn a_read_keeps_a_bounded_number_of_lines() {
        let mut k = Keep::new(None);
        let big = target("a", 1, "x").to_string();
        for i in 0..(KEEP_LINES_MAX + 50) {
            k.line(1, &deletion(1, &format!("id-{i}"))[2].to_string());
        }
        assert!(k.over() && k.lines.len() == KEEP_LINES_MAX);
        let mut b = Keep::new(None);
        let long = big.replace("\"x\"", &format!("\"{}\"", "y".repeat(1 << 20)));
        for _ in 0..10 {
            b.line(1, &long);
        }
        assert!(b.over() && b.bytes <= KEEP_BYTES_MAX, "{} bytes", b.bytes);
        // a read that kept too much is not given to discovery
        let tap: Tap = Default::default();
        tap_push(&tap, T, 0, 1, k);
        assert!(tap.lock().unwrap().reads.is_empty());
    }

    #[test]
    fn foreign_input_is_bounded() {
        let ok = target("a", 1, "x")["row"].clone();
        let bad = |k: &str, v: Value| {
            let mut a = attributes(&ok);
            a[k] = v;
            target_of(T, &attributes(&a), &[], 128 << 20).unwrap_err()
        };
        let mut plain = attributes(&ok);
        plain["plaintext"] = json!(true);
        assert!(target_of(T, &plain, &[], 128 << 20).is_ok());
        assert!(bad("scope", json!("instance")).contains("scope"));
        assert!(bad("tenants", json!(["7e5a0000-0000-4000-8000-000000000002"])).contains("another tenant"));
        assert!(bad("prefix", json!("x/")).contains("prefix"));
        assert!(bad("plaintext", json!(false)).contains("holder"));
        assert!(bad("name", json!("A/B")).contains("name"));
        assert!(bad("policy", json!(r#"{"lock": {"days": 500}}"#)).contains("lock.days"));
        let mut unlocked = plain.clone();
        unlocked["policy"] = json!(r#"{"lock": {"days": 30, "require": false}}"#);
        assert!(target_of(T, &unlocked, &[], 128 << 20).unwrap_err().contains("require"));
        assert!(bad("endpoint", json!("https://10.0.0.1")).contains("IP"));
        // the own tenant named in tenants is no other tenant
        let mut own = plain.clone();
        own["tenants"] = json!([T]);
        assert!(target_of(T, &own, &[], 128 << 20).is_ok());
        // long texts and line breaks: one line, bounded
        for (k, v) in [
            ("scope", json!(format!("x\n{}", "s".repeat(100_000)))),
            ("name", json!(format!("n\r\n{}", "n".repeat(100_000)))),
            ("policy", json!(format!("{{\"lock\":\n{{\"{}\": 1}}}}", "k".repeat(100_000)))),
            ("endpoint", json!(format!("https://{}\n.example.org", "e".repeat(100_000)))),
        ] {
            let why = bad(k, v);
            assert!(!why.contains('\n') && !why.contains('\r') && why.chars().count() <= TEXT_MAX + 1, "{k}: {why}");
        }
        // two holders with the same key: the key once
        let mut enc = attributes(&ok);
        enc["plaintext"] = json!(false);
        let t = target_of(T, &enc, &[("h1".into(), R.into()), ("h2".into(), format!(" {R} "))], 128 << 20).unwrap();
        assert_eq!(t.holders, vec![R.to_string()]);
    }

    #[test]
    fn the_sixth_target_is_refused_and_a_tenant_counts_only_at_the_end() {
        let mut f = TenantFound::default();
        for i in 0..6 {
            let mut t = target(&format!("o{i}"), i + 1, &format!("t{i}"));
            t["row"]["plaintext"] = json!(true);
            apply(&mut f, i + 1, &[t]);
        }
        let mut d = Discovery {
            tenants: [(T.to_string(), f)].into(),
        };
        assert_eq!(found(&d, 128 << 20).0.len(), 0, "not at the end of the stream yet");
        d.tenants.get_mut(T).unwrap().ready = true;
        let (ts, p) = found(&d, 128 << 20);
        assert_eq!(ts.len(), 5);
        assert!(p[&format!("{T}/t5")].contains("more than 5"), "{p:?}");
        // one of the five deleted: the sixth takes the place once it is saved again
        let f = d.tenants.get_mut(T).unwrap();
        apply(f, 10, &deletion(10, "o1"));
        let mut t = target("o5", 11, "t5");
        t["row"]["plaintext"] = json!(true);
        apply(f, 11, &[line(11, TARGET_TABLE, "closed", json!({"objectId": "o5", "validFrom": 10})), t]);
        let (ts, p) = found(&d, 128 << 20);
        assert_eq!((ts.len(), p.len()), (5, 0), "{p:?}");
        assert!(ts.iter().any(|t| t.name == format!("{T}/t5")));
    }

    #[test]
    fn a_target_that_takes_a_free_place_keeps_its_holders() {
        let mut f = TenantFound::default();
        apply(&mut f, 1, &[line(1, HOLDER_TABLE, "opened", json!({"objectId": "h", "deletedAt": null, "recipient": R}))]);
        for i in 0..6 {
            let link = line(
                i + 2,
                LINK_TABLE,
                "opened",
                json!({"id": format!("l{i}"), "aId": format!("o{i}"), "bId": "h", "rank": null}),
            );
            apply(&mut f, i + 2, &[target(&format!("o{i}"), i + 2, &format!("t{i}")), link]);
        }
        // this kernel ends the link of a deleted target with it
        let mut del = deletion(10, "o1");
        del.push(line(10, LINK_TABLE, "closed", json!({"id": "l1", "validFrom": 9})));
        apply(&mut f, 10, &del);
        assert!(!f.links.contains_key("l1") && f.links.contains_key("l5"), "{:?}", f.links);
        // saved again, its links are not named anew
        apply(
            &mut f,
            11,
            &[line(11, TARGET_TABLE, "closed", json!({"objectId": "o5", "validFrom": 7})), target("o5", 11, "t5")],
        );
        assert!(f.targets.contains_key("o5") && f.extra.is_empty());
        assert_eq!(f.recipients("o5"), vec![("h".to_string(), R.to_string())]);
    }

    #[test]
    fn a_restored_target_has_its_holders_again() {
        let mut f = TenantFound::default();
        let holder = |seq| line(seq, HOLDER_TABLE, "opened", json!({"objectId": "h", "deletedAt": null, "recipient": R}));
        let link = |seq: i64, id: String, a: &str| line(seq, LINK_TABLE, "opened", json!({"id": id, "aId": a, "bId": "h", "rank": null}));
        apply(&mut f, 1, &[holder(1), target("a", 1, "x"), link(1, "l".into(), "a")]);
        // a kernel that keeps the links of what it deletes: no row of the link, then or later
        apply(&mut f, 2, &deletion(2, "a"));
        assert!(f.targets.is_empty() && f.links.contains_key("l"));
        apply(&mut f, 3, &deletion(3, "h"));
        apply(&mut f, 4, &[holder(4), target("a", 4, "x")]);
        assert_eq!(f.recipients("a"), vec![("h".to_string(), R.to_string())]);
        // the links of deleted targets make room for others, and nothing counts as left out
        apply(&mut f, 5, &deletion(5, "a"));
        apply(&mut f, 6, &[target("b", 6, "y")]);
        let many: Vec<Value> = (0..LINKS_KEPT).map(|i| link(7, format!("x{i}"), "b")).collect();
        apply(&mut f, 7, &many);
        assert!(!f.links.contains_key("l") && f.links.len() == LINKS_KEPT && f.ignored == 0, "{}", f.ignored);
    }

    #[test]
    fn a_deleted_target_loses_all_its_links_or_none() {
        let mut f = TenantFound::default();
        let holder = |h: &str| line(1, HOLDER_TABLE, "opened", json!({"objectId": h, "deletedAt": null, "recipient": R}));
        let link = |seq: i64, id: String, a: &str, h: &str| line(seq, LINK_TABLE, "opened", json!({"id": id, "aId": a, "bId": h, "rank": null}));
        apply(
            &mut f,
            1,
            &[
                holder("h1"),
                holder("h2"),
                target("a", 1, "x"),
                target("b", 1, "y"),
                link(1, "l1".into(), "a", "h1"),
                link(1, "z2".into(), "a", "h2"),
            ],
        );
        apply(&mut f, 2, &deletion(2, "a"));
        let fill: Vec<Value> = (0..LINKS_KEPT - 2).map(|i| link(3, format!("m{i}"), "b", "h1")).collect();
        apply(&mut f, 3, &fill);
        assert_eq!((f.links.len(), f.recipients("a").len()), (LINKS_KEPT, 2), "full, nothing evicted yet");
        apply(&mut f, 4, &[link(4, "n".into(), "b", "h2")]);
        apply(&mut f, 5, &[target("a", 5, "x")]);
        assert!(f.recipients("a").is_empty() && f.ignored == 0, "{:?}", f.recipients("a"));
    }

    #[test]
    fn links_of_targets_in_use_come_before_those_beyond_the_fifth() {
        let mut f = TenantFound::default();
        for i in 0..6 {
            apply(&mut f, i + 1, &[target(&format!("o{i}"), i + 1, &format!("t{i}"))]);
        }
        let link = |seq: i64, id: String, a: &str| line(seq, LINK_TABLE, "opened", json!({"id": id, "aId": a, "bId": "h", "rank": null}));
        let many: Vec<Value> = (0..LINKS_KEPT).map(|i| link(10, format!("x{i}"), "o5")).collect();
        apply(&mut f, 10, &many);
        apply(&mut f, 11, &[link(11, "used".into(), "o0"), link(11, "more".into(), "o5")]);
        assert_eq!(f.links.len(), LINKS_KEPT);
        assert!(f.links.contains_key("used") && !f.links.contains_key("more"));
    }

    #[test]
    fn a_tap_nobody_empties_keeps_nothing_and_an_unknown_tenant_keeps_deletions() {
        let deleted = r#"{"seq":1,"table":"object_state","op":"opened","row":{"objectId": "z", "deletedAt": "2026-12-20T10:00:00Z"}}"#;
        let tap = Tap::default();
        let read = |i: i64| {
            let mut k = tap_keep(&tap, T);
            k.line(i, deleted);
            tap_push(&tap, T, i - 1, i, k);
        };
        read(1);
        assert!(tap.lock().unwrap().reads.is_empty());
        tap.lock().unwrap().on = true;
        read(2);
        assert_eq!(tap.lock().unwrap().reads[0].lines, vec![(2, Kept::Deleted("z".into()))]);
        for i in 3..(READS_MAX as i64 + 10) {
            read(i);
        }
        assert_eq!(tap.lock().unwrap().reads.len(), READS_MAX);
    }

    #[test]
    fn many_objects_of_a_tenant_are_bounded() {
        let mut f = TenantFound::default();
        let mut rows = vec![];
        for i in 0..1000 {
            let mut t = target(&format!("o{i}"), 1, &format!("t{i}"));
            t["row"]["scope"] = json!(format!("bad\n{}", "x".repeat(1000)));
            rows.push(t);
            rows.push(line(
                1,
                HOLDER_TABLE,
                "opened",
                json!({"objectId": format!("h{i}"), "deletedAt": null, "recipient": "x".repeat(10_000)}),
            ));
            rows.push(line(
                1,
                LINK_TABLE,
                "opened",
                json!({"id": format!("l{i}"), "aId": "o0", "bId": format!("h{i}"), "rank": null}),
            ));
        }
        apply(&mut f, 1, &rows);
        assert_eq!(
            (f.targets.len(), f.extra.len(), f.holders.len(), f.links.len()),
            (TARGETS_KEPT, EXTRA_KEPT, HOLDERS_KEPT, LINKS_KEPT)
        );
        assert!(f.ignored > 0);
        assert!(f.holders.values().all(|r| r.chars().count() <= TEXT_MAX + 1));
        assert!(serde_json::to_vec(&f).unwrap().len() < 256 << 10);
        f.ready = true;
        let d = Discovery {
            tenants: [(T.to_string(), f)].into(),
        };
        let (ts, p) = found(&d, 128 << 20);
        assert!(ts.is_empty());
        assert_eq!(p.len(), PROBLEMS_PER_TENANT + 1, "{p:?}");
        assert!(p[&others_key(T)].contains("more targets") && p[&others_key(T)].contains("left out"));
        assert!(p.values().all(|w| !w.contains('\n') && w.chars().count() <= TEXT_MAX + 1), "{p:?}");
    }

    #[test]
    fn a_rewound_stream_starts_discovery_over() {
        let mut f = TenantFound {
            seq: 10,
            ready: true,
            life_id: Some("l1".into()),
            ..Default::default()
        };
        let t = |seq: i64, life: &str| Tenant {
            id: T.into(),
            name: "acme".into(),
            seq,
            last_seq_at: None,
            life_id: Some(life.into()),
            created_at: None,
            purged: false,
            raw: json!({}),
        };
        assert!(!check_source(&mut f, &t(12, "l1")));
        assert!(f.ready);
        assert!(check_source(&mut f, &t(12, "l2")));
        assert!(!f.ready && f.seq == 0 && f.life_id.as_deref() == Some("l2"));
        f.seq = 20;
        assert!(check_source(&mut f, &t(12, "l2")));
    }
}
