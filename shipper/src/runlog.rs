//! The records of runs (`backup:Run`) the drone writes in the room `backup` of the operator
//! tenant, for the page of the module. They are for display only: the drone works from its volume
//! and its targets, never from these objects.
//!
//! **When a record is written,** per target:
//!
//! - A run that wrote something to the target writes one, unless every transaction it wrote only
//!   created or deleted records of runs (of any drone): a record would otherwise beget the next
//!   one. What counts is [`ChainState::foreign_seq`](crate::state::ChainState) and how far the
//!   chain is complete up to it.
//! - A change of the open alerts writes one even when nothing was written.
//! - Between two records of a target lie at least `run_interval`. A record held back by it comes
//!   with the next one, which names every tenant that advanced since the last. The first change
//!   of the alerts after a record is written at once; later ones within `run_interval` wait. A
//!   flapping alert so writes at most two records per `run_interval`.
//! - At least every 24 hours a full record (`full: true`) names every tenant of the target, so that
//!   a reader needs no older record than the newest full one.
//!
//! **Retention:** the drone deletes its own records older than `run_retention`, never the newest
//! full one of a target.

use crate::objects::{self, ApiError, Objects};
use crate::state::Alert;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// A full record at least this often.
pub const FULL_EVERY: Duration = Duration::from_secs(86400);

/// How often a full record is due: [`FULL_EVERY`], or every 30 s while the test switch
/// (`I3CM_SHIPPER_SHORT_RETENTION=1`) is set and `run_retention` is below two days, so that a
/// full record lies within it. The switch alone changes nothing.
pub fn full_every(retention: Duration) -> Duration {
    if crate::config::short_retention() && retention < 2 * FULL_EVERY {
        Duration::from_secs(30)
    } else {
        FULL_EVERY
    }
}
/// The most records looked at in one pass of the retention.
pub const RETENTION_MAX: usize = 5000;
/// Records deleted per order.
pub const DELETE_BATCH: usize = 100;
/// The longest a detail of an alert stands in a record (one line).
const DETAIL_MAX: usize = 300;
/// The most record ids the drone remembers as its own (see [`note_run`]).
const KNOWN_MAX: usize = 50_000;

/// Ids of records of runs this process wrote or deleted. Kernels before 0.13.0-alpha.2 write a
/// deletion as rows of `object_change` and `object_state` only, which do not say the object was a
/// record: the ids the drone deleted itself tell. Later ones also write the row of the type table,
/// with `deletedAt`.
fn known() -> &'static std::sync::Mutex<(std::collections::VecDeque<String>, BTreeSet<String>)> {
    static K: std::sync::OnceLock<std::sync::Mutex<(std::collections::VecDeque<String>, BTreeSet<String>)>> = std::sync::OnceLock::new();
    K.get_or_init(Default::default)
}

/// Remember an id as a record of a run.
pub fn note_run(id: &str) {
    let mut k = known().lock().unwrap_or_else(|e| e.into_inner());
    if k.1.insert(id.to_string()) {
        k.0.push_back(id.to_string());
        if k.0.len() > KNOWN_MAX
            && let Some(old) = k.0.pop_front()
        {
            k.1.remove(&old);
        }
    }
}

fn is_known_run(id: &str) -> bool {
    known().lock().unwrap_or_else(|e| e.into_inner()).1.contains(id)
}

/// Whether a transaction (its lines as the kernel delivered them) only created, changed or
/// deleted records of runs: its rows are only of the tables of objects (`object`,
/// `object_change`, `object_state`, `object_room`, `object_type`) and of the type table of
/// `backup:Run`, and every object they name is shown a record by a row of `object_type`
/// (`backup:Run`) or of that type table. A transaction that names no object is not one.
pub fn only_run_records(lines: &[String]) -> bool {
    let mut touched = BTreeSet::new();
    let mut runs = BTreeSet::new();
    let table = format!("t_{}", objects::RUN.replace(':', "_").to_ascii_lowercase());
    for l in lines {
        let Ok(v) = serde_json::from_str::<Value>(l) else { return false };
        // the head of the transaction names no table
        let Some(t) = v["table"].as_str() else { continue };
        let row = &v["row"];
        let id = match t {
            "object" => row["id"].as_str(),
            "object_change" | "object_state" | "object_room" | "object_type" => row["objectId"].as_str(),
            t if t == table => row["objectId"].as_str(),
            // any other table (another type, references, contents, texts, module state)
            _ => return false,
        };
        let Some(id) = id else { return false };
        if t == table || (t == "object_type" && row["typeName"] == objects::RUN) || is_known_run(id) {
            runs.insert(id.to_string());
        } else if t == "object_type" {
            return false;
        }
        touched.insert(id.to_string());
    }
    !touched.is_empty() && touched.is_subset(&runs)
}

/// What the last record said of a tenant.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reported {
    pub shipped: i64,
    pub complete: i64,
    /// `foreign_seq` then, and how far the chain was complete up to it.
    pub foreign: i64,
    pub complete_foreign: i64,
}

/// What the drone remembers of the records of one target.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetLog {
    pub last_at: Option<DateTime<Utc>>,
    pub last_full_at: Option<DateTime<Utc>>,
    /// A record was written early for a change of the alerts since the last regular one.
    pub forced: bool,
    /// The open alerts of the last record (id, level, chain).
    pub alerts: BTreeSet<String>,
    pub tenants: BTreeMap<String, Reported>,
    pub set: Option<String>,
    pub sealed: bool,
    /// The holders' recipients the last record knew.
    #[serde(default)]
    pub holders: BTreeSet<String>,
}

/// The records of every target, kept in `state/runlog.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLog {
    pub targets: BTreeMap<String, TargetLog>,
    /// When the retention last ran.
    pub retention_at: Option<DateTime<Utc>>,
    /// Old records the kernel refuses to delete.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub kept: Kept,
}

impl RunLog {
    pub fn path(state_dir: &Path) -> PathBuf {
        state_dir.join("runlog.json")
    }

    pub fn load(state_dir: &Path) -> RunLog {
        std::fs::read(Self::path(state_dir)).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default()
    }

    pub fn save(&self, state_dir: &Path) -> anyhow::Result<()> {
        crate::state::write_atomic(&Self::path(state_dir), &serde_json::to_vec_pretty(self)?)
    }
}

/// One tenant of a target as the drone sees it now.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TenantView {
    pub id: String,
    pub name: String,
    pub shipped: i64,
    pub complete: i64,
    pub foreign: i64,
    /// Commit time of the transaction at `complete`, when known.
    pub shipped_at: Option<DateTime<Utc>>,
    pub redacted: u64,
    pub purged: u64,
    /// The tenant's highest seq and its time, from this round's tenant list.
    pub head_seq: Option<i64>,
    pub head_at: Option<DateTime<Utc>>,
}

impl TenantView {
    fn marker(&self) -> (i64, i64) {
        (self.foreign, self.complete.min(self.foreign))
    }
}

/// One target as the drone sees it now.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TargetView {
    pub name: String,
    pub set: Option<String>,
    pub set_started_at: Option<DateTime<Utc>>,
    pub sealed: bool,
    pub tenants: Vec<TenantView>,
    pub alerts: Vec<Alert>,
    pub hints: Vec<String>,
    /// The recipients of the target's holders.
    pub holders: Vec<String>,
}

fn alert_key(a: &Alert) -> String {
    format!("{}|{}|{}", a.id, a.level, a.chain.as_deref().unwrap_or_default())
}

/// Whether a record is due now: `Some(full)`, else `None`. `forced` comes back true when it is
/// written early for a change of the alerts.
pub fn due(log: Option<&TargetLog>, v: &TargetView, now: DateTime<Utc>, interval: Duration, full_every: Duration) -> Option<(bool, bool)> {
    let empty = TargetLog::default();
    let log = log.unwrap_or(&empty);
    let since = |t: Option<DateTime<Utc>>, d: Duration| t.is_none_or(|t| (now - t).to_std().unwrap_or_default() >= d);
    let full = since(log.last_full_at, full_every);
    let interval_ok = since(log.last_at, interval);
    let progressed = v.tenants.iter().any(|t| {
        let r = log.tenants.get(&t.id).cloned().unwrap_or_default();
        t.marker() != (r.foreign, r.complete_foreign)
    }) || (log.last_at.is_some() && (v.set != log.set || v.sealed != log.sealed || added_holders(log, v).next().is_some()));
    let alerts: BTreeSet<String> = v.alerts.iter().map(alert_key).collect();
    let alerts_changed = alerts != log.alerts;
    if interval_ok && (full || progressed || alerts_changed) {
        return Some((full, false));
    }
    if alerts_changed && !log.forced {
        return Some((full, true));
    }
    None
}

fn level(l: &str) -> &str {
    match l {
        "warn" => "warning",
        "info" => "notice",
        l => l,
    }
}

/// The holders of the view the last record did not know (none before the first record).
fn added_holders<'a>(log: &'a TargetLog, v: &'a TargetView) -> impl Iterator<Item = &'a String> {
    v.holders.iter().filter(move |h| log.last_at.is_some() && !log.holders.contains(*h))
}

/// Hints in one record, at most.
pub const HINTS_MAX: usize = 20;

/// One line, at most [`DETAIL_MAX`] characters.
pub fn cut(s: &str) -> String {
    let s = s.replace(['\n', '\r'], " ");
    if s.chars().count() > DETAIL_MAX {
        s.chars().take(DETAIL_MAX).collect::<String>() + "…"
    } else {
        s
    }
}

/// The attributes of the record (`backup:Run`).
pub fn record(log: Option<&TargetLog>, v: &TargetView, drone: &str, now: DateTime<Utc>, full: bool) -> Value {
    let empty = TargetLog::default();
    let log = log.unwrap_or(&empty);
    let tenants: Vec<Value> = v
        .tenants
        .iter()
        .filter(|t| full || log.tenants.get(&t.id).is_none_or(|r| (r.shipped, r.complete) != (t.shipped, t.complete)))
        .map(|t| {
            let mut e = json!({
                "tenant": t.id, "name": t.name, "shippedSeq": t.shipped, "completeSeq": t.complete,
                "redacted": t.redacted, "purged": t.purged,
            });
            if let Some(a) = t.shipped_at {
                e["shippedAt"] = json!(objects::time(a));
            }
            if let Some(h) = t.head_seq {
                e["headSeq"] = json!(h);
            }
            if let Some(a) = t.head_at {
                e["headAt"] = json!(objects::time(a));
            }
            e
        })
        .collect();
    let mut events = vec![];
    if log.last_at.is_some()
        && let Some(s) = &v.set
        && log.set.as_ref() != Some(s)
    {
        events.push(json!({"kind": "new_set", "at": objects::time(v.set_started_at.unwrap_or(now)), "detail": s}));
    }
    for h in added_holders(log, v) {
        let short: String = h.chars().take(16).collect();
        events.push(json!({"kind": "holder_added", "at": objects::time(now), "detail": format!("{short}…")}));
    }
    if v.sealed && !log.sealed {
        let short = v.alerts.iter().any(|a| a.id == "backup.snapshot_incomplete");
        let kind = if short { "snapshot_incomplete" } else { "snapshot_complete" };
        events.push(json!({"kind": kind, "at": objects::time(now), "detail": v.set}));
    }
    let alerts: Vec<Value> = v
        .alerts
        .iter()
        .map(|a| {
            let detail = match &a.chain {
                Some(c) => format!("{c}: {}", a.detail),
                None => a.detail.clone(),
            };
            json!({"id": a.id, "level": level(&a.level), "since": objects::time(a.since), "detail": cut(&detail)})
        })
        .collect();
    let mut r = json!({
        "drone": drone, "target": v.name, "at": objects::time(now), "full": full,
        "tenants": tenants, "events": events, "alerts": alerts, "hints": v.hints.iter().take(HINTS_MAX).map(|h| cut(h)).collect::<Vec<_>>(),
    });
    if let Some(s) = &v.set {
        r["set"] = json!(s);
    }
    if let Some(t) = v.set_started_at {
        r["setStartedAt"] = json!(objects::time(t));
    }
    r
}

/// Remember a record written now.
pub fn written(log: &mut TargetLog, v: &TargetView, now: DateTime<Utc>, full: bool, forced: bool) {
    log.last_at = Some(now);
    if full {
        log.last_full_at = Some(now);
    }
    log.forced = forced;
    log.alerts = v.alerts.iter().map(alert_key).collect();
    for t in &v.tenants {
        let (foreign, complete_foreign) = t.marker();
        log.tenants.insert(
            t.id.clone(),
            Reported {
                shipped: t.shipped,
                complete: t.complete,
                foreign,
                complete_foreign,
            },
        );
    }
    log.set = v.set.clone();
    log.sealed = v.sealed;
    log.holders = v.holders.iter().cloned().collect();
}

/// Write a record in the room `backup`: the id of the new object.
pub async fn write(objects: &Objects, room: &str, attrs: Value) -> Result<String, ApiError> {
    let a = objects
        .order(vec![json!({"op": "create", "ref": "run", "room": room, "types": {objects::RUN: attrs}})])
        .await?;
    let id = a["created"]["run"].as_str().unwrap_or_default().to_string();
    note_run(&id);
    Ok(id)
}

/// A record found by the retention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub id: String,
    pub target: String,
    pub at: String,
    pub full: bool,
}

/// Which of the drone's records older than the cut-off go. A target with a full record after the
/// cut-off (`newer_full`) loses all of them. Otherwise its newest full record among them stays,
/// and so does every record after it (the page reads the newest full record and all later ones);
/// the older ones go. A target that is no longer configured (not in `current`) loses even those
/// once they are older than `gone_cut`.
pub fn to_delete(found: &[Found], newer_full: &BTreeSet<String>, current: &BTreeSet<String>, gone_cut: DateTime<Utc>) -> Vec<String> {
    let mut keep_from: BTreeMap<&str, DateTime<Utc>> = BTreeMap::new();
    for f in found.iter().filter(|f| f.full && !newer_full.contains(&f.target)) {
        if let Some(a) = at_of(&f.at) {
            let k = keep_from.entry(&f.target).or_insert(a);
            if a > *k {
                *k = a;
            }
        }
    }
    found
        .iter()
        .filter(|f| {
            let at = at_of(&f.at);
            let kept = keep_from.get(f.target.as_str()).is_some_and(|k| at.is_none_or(|a| a >= *k));
            let abandoned = !current.contains(&f.target) && at.is_some_and(|a| a < gone_cut);
            !kept || abandoned
        })
        .map(|f| f.id.clone())
        .collect()
}

/// What a pass of the retention did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Pass {
    pub deleted: usize,
    /// More old records wait than one pass reads: the next pass follows at once.
    pub more: bool,
}

/// Old records the kernel refuses to delete, because something refers to them for example: when
/// each was last tried, and the reason. They are tried again after a day.
pub type Kept = BTreeMap<String, (DateTime<Utc>, String)>;

/// What an administrator should know: records that stay beyond their retention.
pub fn kept_hint(kept: &Kept) -> Option<String> {
    let (id, (_, why)) = kept.first_key_value()?;
    Some(cut(&format!(
        "{} records of runs stay beyond run_retention, the kernel refuses to delete them; the first: {id} ({why})",
        kept.len()
    )))
}

/// Refused orders per pass, at most; the next pass goes on.
const REFUSED_MAX: usize = 50;

/// The kernel is busy for a moment: the same order may pass later.
pub fn busy(e: &ApiError) -> bool {
    matches!(e.id(), "tenant.busy" | "order.retry")
}

/// The drone may not delete records of runs at all. The kernel names the type the right is missing
/// for: another one is a part someone else put on a single record.
fn no_right(e: &ApiError) -> bool {
    let ApiError::Refused { id, body, .. } = e else { return false };
    id == "rights.denied" && body["params"]["type"].as_str().is_none_or(|t| t == objects::RUN)
}

/// Whether a refusal may concern single objects of an order. The status alone does not tell: a
/// missing right is a 404 as well.
fn concerns_objects(e: &ApiError) -> bool {
    matches!(e.status(), Some(404 | 409 | 422)) && !busy(e) && !no_right(e)
}

/// The objects a refusal names: `params.id`, or (`object.referenced`) the targets of the references
/// in the way, `params.blockers[].target`.
fn named_in(e: &ApiError) -> BTreeSet<String> {
    let ApiError::Refused { body, .. } = e else { return BTreeSet::new() };
    let p = &body["params"];
    let refs = p["blockers"].as_array().into_iter().flatten().map(|r| &r["target"]);
    std::iter::once(&p["id"]).chain(refs).filter_map(|v| v.as_str().map(String::from)).collect()
}

/// Delete `gone`. An order is all or nothing: a refused one goes again without the objects the
/// kernel names, or is halved until the refused records stand alone.
async fn delete(objects: &Objects, gone: &[String], now: DateTime<Utc>, kept: &mut Kept) -> Result<Pass, ApiError> {
    kept.retain(|id, _| gone.contains(id));
    let due: Vec<String> = gone
        .iter()
        .filter(|id| kept.get(*id).is_none_or(|(at, _)| now - *at >= chrono::Duration::days(1)))
        .cloned()
        .collect();
    let mut p = Pass::default();
    let (mut refused, mut settled) = (0, 0);
    let mut todo: Vec<Vec<String>> = due.chunks(DELETE_BATCH).rev().map(<[String]>::to_vec).collect();
    while let Some(mut chunk) = todo.pop() {
        for id in &chunk {
            note_run(id);
        }
        let e = match objects.order(chunk.iter().map(|id| json!({"op": "delete", "id": id})).collect()).await {
            Ok(_) => {
                p.deleted += chunk.len();
                continue;
            }
            Err(e) if concerns_objects(&e) => e,
            Err(e) => return Err(e),
        };
        refused += 1;
        let mut named = named_in(&e);
        named.retain(|id| chunk.contains(id));
        if named.is_empty() && chunk.len() == 1 {
            named.extend(chunk.first().cloned());
        }
        if !named.is_empty() {
            chunk.retain(|id| !named.contains(id));
            settled += named.len();
            for id in named {
                if e.id() == "object.not_found" {
                    kept.remove(&id);
                } else {
                    kept.insert(id, (now, e.id().to_string()));
                }
            }
            if !chunk.is_empty() {
                todo.push(chunk);
            }
        } else {
            let b = chunk.split_off(chunk.len() / 2);
            todo.extend([b, chunk]);
        }
        if refused >= REFUSED_MAX {
            break;
        }
    }
    p.more = !todo.is_empty() && (p.deleted > 0 || settled > 0);
    Ok(p)
}

/// Delete the drone's own records older than `retention`, never the newest full one of a target
/// nor those after it; records of targets no longer in `current` go after twice the retention.
/// The list is narrowed to the drone on the kernel (`where` with a period on `at`).
pub async fn retention(objects: &Objects, drone: &str, retention: Duration, now: DateTime<Utc>, current: &BTreeSet<String>, kept: &mut Kept) -> Result<Pass, ApiError> {
    let span = chrono::Duration::from_std(retention).unwrap_or_default();
    let cut = now - span;
    let mine = format!("drone = {}", objects::literal(drone));
    let q = format!("where={}&attr=at&to={}", objects::enc(&mine), objects::enc(&objects::time(cut)));
    let (ids, more) = objects.list(objects::RUN, &q, RETENTION_MAX).await?;
    if ids.is_empty() {
        kept.clear();
        return Ok(Pass::default());
    }
    let found = runs_of(objects, &ids, drone).await?;
    let mut newer_full = BTreeSet::new();
    let targets: BTreeSet<String> = found.iter().map(|f| f.target.clone()).collect();
    for t in targets {
        let w = format!("drone = {} and target = {} and full = true", objects::literal(drone), objects::literal(&t));
        let q = format!("where={}&attr=at&from={}", objects::enc(&w), objects::enc(&objects::time(cut)));
        let (newer, _) = objects.list(objects::RUN, &q, 1).await?;
        if !newer.is_empty() {
            newer_full.insert(t);
        }
    }
    let gone = to_delete(&found, &newer_full, current, cut - span);
    let mut p = delete(objects, &gone, now, kept).await?;
    p.more |= more && p.deleted > 0;
    Ok(p)
}

/// Whether the drone can read its own records: one of them, any age.
pub async fn readable(objects: &Objects, drone: &str) -> Result<bool, ApiError> {
    let w = format!("drone = {}", objects::literal(drone));
    let (ids, _) = objects.list(objects::RUN, &format!("where={}", objects::enc(&w)), 1).await?;
    Ok(!ids.is_empty())
}

fn at_of(s: &str) -> Option<DateTime<Utc>> {
    DateTime::parse_from_rfc3339(s).ok().map(|d| d.with_timezone(&Utc))
}

/// The drone's own records among `ids`.
async fn runs_of(objects: &Objects, ids: &[String], drone: &str) -> Result<Vec<Found>, ApiError> {
    let mut found = vec![];
    for o in objects.batch(ids).await? {
        let Some(a) = objects::part(&o, objects::RUN) else { continue };
        if a["drone"].as_str() != Some(drone) {
            continue;
        }
        found.push(Found {
            id: o["id"].as_str().unwrap_or_default().to_string(),
            target: a["target"].as_str().unwrap_or_default().to_string(),
            at: a["at"].as_str().unwrap_or_default().to_string(),
            full: a["full"] == true,
        });
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(s: i64) -> DateTime<Utc> {
        DateTime::from_timestamp(1_800_000_000 + s, 0).unwrap()
    }

    fn tv(shipped: i64, complete: i64, foreign: i64) -> TenantView {
        TenantView {
            id: "t1".into(),
            name: "acme".into(),
            shipped,
            complete,
            foreign,
            ..Default::default()
        }
    }

    fn view(t: Vec<TenantView>, alerts: Vec<Alert>) -> TargetView {
        TargetView {
            name: "inhouse".into(),
            set: Some("s1".into()),
            tenants: t,
            alerts,
            ..Default::default()
        }
    }

    fn al(id: &str, level: &str) -> Alert {
        Alert {
            id: id.into(),
            level: level.into(),
            target: "inhouse".into(),
            chain: None,
            since: at(0),
            detail: "d".into(),
        }
    }

    const MIN5: Duration = Duration::from_secs(300);

    #[test]
    fn a_record_names_a_sealed_set_by_what_it_holds() {
        let kind = |alerts: Vec<Alert>| {
            let mut v = view(vec![tv(5, 5, 5)], alerts);
            v.sealed = true;
            let log = TargetLog {
                last_at: Some(at(0)),
                set: v.set.clone(),
                ..Default::default()
            };
            let r = record(Some(&log), &v, "backup", at(9), false);
            r["events"].as_array().unwrap().iter().map(|e| e["kind"].as_str().unwrap().to_string()).collect::<Vec<_>>()
        };
        assert_eq!(kind(vec![]), ["snapshot_complete"]);
        assert_eq!(kind(vec![al("backup.snapshot_incomplete", "alarm")]), ["snapshot_incomplete"]);
    }

    #[test]
    fn own_records_beget_no_record() {
        let run = |id: &str| {
            vec![
                r#"{"seq":5,"txn":{"id":9}}"#.to_string(),
                format!(r#"{{"seq":5,"table":"object_change","op":"opened","row":{{"objectId":"{id}","txn":9,"kind":0}}}}"#),
                format!(r#"{{"seq":5,"table":"object_type","op":"opened","row":{{"objectId":"{id}","typeName":"backup:Run","implied":false}}}}"#),
                format!(r#"{{"seq":5,"table":"t_backup_run","op":"opened","row":{{"objectId":"{id}"}}}}"#),
            ]
        };
        assert!(only_run_records(&run("a")));
        // as the kernel writes a create: no row of object_change, a head without a table
        let id = "e8b78f0c";
        let created = vec![
            r#"{"seq":34,"txn":{"id":62,"seq":34}}"#.to_string(),
            format!(r#"{{"seq":34,"table":"object","op":"object","row":{{"id": "{id}", "createdTxn": 62}}}}"#),
            format!(r#"{{"seq":34,"table":"object_state","op":"opened","row":{{"objectId": "{id}", "validFrom": 62}}}}"#),
            format!(r#"{{"seq":34,"table":"object_type","op":"opened","row":{{"objectId": "{id}", "typeName": "backup:Run"}}}}"#),
            format!(r#"{{"seq":34,"table":"t_backup_run","op":"opened","row":{{"objectId": "{id}", "full": true}}}}"#),
            format!(r#"{{"seq":34,"table":"object_room","op":"opened","row":{{"objectId": "{id}", "roomId": "r"}}}}"#),
        ];
        assert!(only_run_records(&created));
        let mut with_link = created.clone();
        with_link.push(r#"{"seq":34,"table":"r_x_y","op":"opened","row":{"id": "l"}}"#.into());
        assert!(!only_run_records(&with_link));
        // a deletion closes and opens its type rows
        let mut del = run("a");
        del.push(r#"{"seq":5,"table":"object_type","op":"closed","row":{"objectId":"a","typeName":"backup:Run","validFrom":3}}"#.into());
        assert!(only_run_records(&del));
        // another object in the same transaction
        let mut other = run("a");
        other.push(r#"{"seq":5,"table":"object_change","op":"opened","row":{"objectId":"b","txn":9,"kind":0}}"#.into());
        assert!(!only_run_records(&other));
        // a target, a task attached to it
        let target = vec![
            r#"{"seq":6,"table":"object_change","op":"opened","row":{"objectId":"c","txn":10,"kind":0}}"#.to_string(),
            r#"{"seq":6,"table":"object_type","op":"opened","row":{"objectId":"c","typeName":"tasks:Task","implied":false}}"#.to_string(),
        ];
        assert!(!only_run_records(&target));
        // a transaction without objects (a module's state)
        assert!(!only_run_records(&[r#"{"seq":7,"table":"module_active","op":"state","row":{"name":"x"}}"#.to_string()]));
    }

    #[test]
    fn records_follow_progress_alerts_and_the_interval() {
        let mut log = TargetLog::default();
        // the first record is full
        let v = view(vec![tv(5, 5, 5)], vec![]);
        assert_eq!(due(None, &v, at(0), MIN5, FULL_EVERY), Some((true, false)));
        written(&mut log, &v, at(0), true, false);
        // nothing new: none
        assert_eq!(due(Some(&log), &v, at(1000), MIN5, FULL_EVERY), None);
        // only records of runs were shipped (shipped moves, foreign does not): none
        let v = view(vec![tv(7, 7, 5)], vec![]);
        assert_eq!(due(Some(&log), &v, at(1000), MIN5, FULL_EVERY), None);
        // progress: within the interval it waits, after it a record
        let v = view(vec![tv(9, 9, 9)], vec![]);
        assert_eq!(due(Some(&log), &v, at(100), MIN5, FULL_EVERY), None);
        assert_eq!(due(Some(&log), &v, at(300), MIN5, FULL_EVERY), Some((false, false)));
        // the record names the tenant that advanced
        let r = record(Some(&log), &v, "d1", at(300), false);
        assert_eq!(r["tenants"][0]["shippedSeq"], 9);
        assert_eq!(r["full"], false);
        written(&mut log, &v, at(300), false, false);
        // contents of a foreign transaction arrive late: progress
        let late = view(vec![tv(9, 8, 9)], vec![]);
        let mut l2 = log.clone();
        written(&mut l2, &late, at(300), false, false);
        assert_eq!(due(Some(&l2), &v, at(1000), MIN5, FULL_EVERY), Some((false, false)));
        // contents of records of runs only: none
        let own = view(vec![tv(12, 12, 9)], vec![]);
        assert_eq!(due(Some(&log), &own, at(1000), MIN5, FULL_EVERY), None);
        // an alert: at once, also within the interval; a second change waits
        let a = view(vec![tv(9, 9, 9)], vec![al("backup.target_not_ready", "warn")]);
        assert_eq!(due(Some(&log), &a, at(310), MIN5, FULL_EVERY), Some((false, true)));
        written(&mut log, &a, at(310), false, true);
        let b = view(vec![tv(9, 9, 9)], vec![]);
        assert_eq!(due(Some(&log), &b, at(320), MIN5, FULL_EVERY), None, "a flapping alert waits");
        assert_eq!(due(Some(&log), &b, at(610), MIN5, FULL_EVERY), Some((false, false)));
        let r = record(Some(&log), &a, "d1", at(310), false);
        assert_eq!(r["alerts"][0]["level"], "warning");
        written(&mut log, &b, at(610), false, false);
        // a day after the last full record: a full one, naming every tenant
        assert_eq!(due(Some(&log), &b, at(86400), MIN5, FULL_EVERY), Some((true, false)));
        let r = record(Some(&log), &b, "d1", at(86400), true);
        assert_eq!(r["tenants"].as_array().unwrap().len(), 1);
        assert_eq!(r["full"], true);
        // a new set is an event
        let mut n = b.clone();
        n.set = Some("s2".into());
        assert_eq!(due(Some(&log), &n, at(1000), MIN5, FULL_EVERY), Some((false, false)));
        assert_eq!(record(Some(&log), &n, "d1", at(1000), false)["events"][0]["kind"], "new_set");
    }

    #[test]
    fn retention_keeps_the_newest_full_record_and_those_after_it() {
        let f = |id: &str, t: &str, at: &str, full: bool| Found {
            id: id.into(),
            target: t.into(),
            at: at.into(),
            full,
        };
        let found = vec![
            f("0", "a", "2025-12-31T00:00:00Z", false),
            f("1", "a", "2026-01-01T00:00:00Z", true),
            f("2", "a", "2026-01-02T00:00:00Z", true),
            f("3", "a", "2026-01-03T00:00:00Z", false),
            f("4", "b", "2026-01-01T00:00:00Z", true),
            f("5", "b", "2025-12-01T00:00:00Z", false),
        ];
        let current = BTreeSet::from(["a".to_string(), "b".to_string()]);
        let long_ago = at_of("2000-01-01T00:00:00Z").unwrap();
        let mut gone = to_delete(&found, &BTreeSet::new(), &current, long_ago);
        gone.sort();
        assert_eq!(gone, vec!["0", "1", "5"], "the newest full one of a stays, and the record after it");
        // a newer full record of b after the cut-off: its old ones go as well
        let mut gone = to_delete(&found, &BTreeSet::from(["b".to_string()]), &current, long_ago);
        gone.sort();
        assert_eq!(gone, vec!["0", "1", "4", "5"]);
        // b is no longer configured: after twice the retention even its newest full one goes
        let mut gone = to_delete(&found, &BTreeSet::new(), &BTreeSet::from(["a".to_string()]), at_of("2026-01-05T00:00:00Z").unwrap());
        gone.sort();
        assert_eq!(gone, vec!["0", "1", "4", "5"]);
    }

    #[test]
    fn deletions_of_own_records_beget_no_record() {
        // as kernels before 0.13.0-alpha.2 write a delete: object_change and object_state only
        let id = "d0d0d0d0-run";
        let del = vec![
            r#"{"seq":48,"txn":{"id":70,"seq":48}}"#.to_string(),
            format!(r#"{{"seq":48,"table":"object_change","op":"opened","row":{{"objectId": "{id}", "txn": 70, "kind": 2}}}}"#),
            format!(r#"{{"seq":48,"table":"object_state","op":"closed","row":{{"objectId": "{id}", "validFrom": 65}}}}"#),
            format!(r#"{{"seq":48,"table":"object_state","op":"opened","row":{{"objectId": "{id}", "deletedAt": "2026-12-20T14:30:32Z"}}}}"#),
        ];
        assert!(!only_run_records(&del), "an object the drone does not know as a record");
        note_run(id);
        assert!(only_run_records(&del));
        // later ones mark the row of the type table too: enough to tell for an unknown id
        let mut marked: Vec<String> = del.iter().map(|l| l.replace(id, "e0e0e0e0-run")).collect();
        assert!(!only_run_records(&marked));
        marked.push(r#"{"seq":48,"table":"t_backup_run","op":"closed","row":{"objectId": "e0e0e0e0-run", "validFrom": 65}}"#.into());
        marked.push(r#"{"seq":48,"table":"t_backup_run","op":"opened","row":{"objectId": "e0e0e0e0-run", "deletedAt": "2026-12-25T07:18:58Z"}}"#.into());
        assert!(only_run_records(&marked));
    }

    #[test]
    fn a_holder_added_is_an_event() {
        let mut log = TargetLog::default();
        let mut v = view(vec![tv(5, 5, 5)], vec![]);
        v.holders = vec!["age1aaa".into()];
        written(&mut log, &v, at(0), true, false);
        v.holders.push("age1bbbbbbbbbbbbbbbbbbbbbbbbbbbb".into());
        assert_eq!(due(Some(&log), &v, at(1000), MIN5, FULL_EVERY), Some((false, false)));
        let r = record(Some(&log), &v, "d1", at(1000), false);
        assert_eq!(r["events"][0]["kind"], "holder_added");
        assert_eq!(r["events"][0]["detail"], "age1bbbbbbbbbbbb…");
    }
}
