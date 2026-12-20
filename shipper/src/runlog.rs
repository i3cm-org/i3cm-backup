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
/// The most records looked at in one pass of the retention.
pub const RETENTION_MAX: usize = 5000;
/// Records deleted per order.
pub const DELETE_BATCH: usize = 100;
/// The longest a detail of an alert stands in a record.
const DETAIL_MAX: usize = 1000;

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
        if t == table || (t == "object_type" && row["typeName"] == objects::RUN) {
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
}

/// The records of every target, kept in `state/runlog.json`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLog {
    pub targets: BTreeMap<String, TargetLog>,
    /// When the retention last ran.
    pub retention_at: Option<DateTime<Utc>>,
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
}

fn alert_key(a: &Alert) -> String {
    format!("{}|{}|{}", a.id, a.level, a.chain.as_deref().unwrap_or_default())
}

/// Whether a record is due now: `Some(full)`, else `None`. `forced` comes back true when it is
/// written early for a change of the alerts.
pub fn due(log: Option<&TargetLog>, v: &TargetView, now: DateTime<Utc>, interval: Duration) -> Option<(bool, bool)> {
    let empty = TargetLog::default();
    let log = log.unwrap_or(&empty);
    let since = |t: Option<DateTime<Utc>>, d: Duration| t.is_none_or(|t| (now - t).to_std().unwrap_or_default() >= d);
    let full = since(log.last_full_at, FULL_EVERY);
    let interval_ok = since(log.last_at, interval);
    let progressed = v.tenants.iter().any(|t| {
        let r = log.tenants.get(&t.id).cloned().unwrap_or_default();
        t.marker() != (r.foreign, r.complete_foreign)
    }) || (log.last_at.is_some() && (v.set != log.set || v.sealed != log.sealed));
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

fn cut(s: &str) -> String {
    if s.chars().count() > DETAIL_MAX {
        s.chars().take(DETAIL_MAX).collect::<String>() + "…"
    } else {
        s.to_string()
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
    if v.sealed && !log.sealed {
        events.push(json!({"kind": "snapshot_complete", "at": objects::time(now), "detail": v.set}));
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
        "tenants": tenants, "events": events, "alerts": alerts, "hints": v.hints,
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
}

/// Write a record in the room `backup`: the id of the new object.
pub async fn write(objects: &Objects, room: &str, attrs: Value) -> Result<String, ApiError> {
    let a = objects
        .order(vec![json!({"op": "create", "ref": "run", "room": room, "types": {objects::RUN: attrs}})])
        .await?;
    Ok(a["created"]["run"].as_str().unwrap_or_default().to_string())
}

/// A record found by the retention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Found {
    pub id: String,
    pub target: String,
    pub at: String,
    pub full: bool,
}

/// Which of the drone's records older than the cut-off go: all, but the newest full one of each
/// target that has no full record after the cut-off (`newer_full`).
pub fn to_delete(found: &[Found], newer_full: &BTreeSet<String>) -> Vec<String> {
    let mut keep: BTreeMap<&str, &Found> = BTreeMap::new();
    for f in found.iter().filter(|f| f.full && !newer_full.contains(&f.target)) {
        let k = keep.entry(&f.target).or_insert(f);
        if (&f.at, &f.id) > (&k.at, &k.id) {
            *k = f;
        }
    }
    let kept: BTreeSet<&str> = keep.values().map(|f| f.id.as_str()).collect();
    found.iter().filter(|f| !kept.contains(f.id.as_str())).map(|f| f.id.clone()).collect()
}

/// Delete the drone's own records older than `retention`, never the newest full one of a target:
/// the number deleted.
pub async fn retention(objects: &Objects, drone: &str, retention: Duration, now: DateTime<Utc>) -> Result<usize, ApiError> {
    let cut = now - chrono::Duration::from_std(retention).unwrap_or_default();
    // the simple filter on `at`; the drone is checked on the objects read. The drone needs `read`
    // on `backup:Run` (the profile `backup:drone`): without it the list is empty
    let q = format!("attr=at&to={}", objects::enc(&objects::time(cut)));
    let (ids, _) = objects.list(objects::RUN, &q, RETENTION_MAX).await?;
    if ids.is_empty() {
        return Ok(0);
    }
    let found = runs_of(objects, &ids, drone).await?;
    let mut newer_full = BTreeSet::new();
    let targets: BTreeSet<String> = found.iter().filter(|f| f.full).map(|f| f.target.clone()).collect();
    for t in targets {
        let w = format!("drone = {} and target = {} and full = true", objects::literal(drone), objects::literal(&t));
        let (full, _) = objects.list(objects::RUN, &format!("where={}", objects::enc(&w)), FULL_MAX).await?;
        let newer = runs_of(objects, &full, drone).await?.iter().any(|f| f.target == t && at_of(&f.at).is_some_and(|a| a > cut));
        if newer {
            newer_full.insert(t);
        }
    }
    let gone = to_delete(&found, &newer_full);
    let mut n = 0;
    for chunk in gone.chunks(DELETE_BATCH) {
        objects.order(chunk.iter().map(|id| json!({"op": "delete", "id": id})).collect()).await?;
        n += chunk.len();
    }
    Ok(n)
}

/// The most full records of one target read to find one after the cut-off.
const FULL_MAX: usize = 1000;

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
        assert_eq!(due(None, &v, at(0), MIN5), Some((true, false)));
        written(&mut log, &v, at(0), true, false);
        // nothing new: none
        assert_eq!(due(Some(&log), &v, at(1000), MIN5), None);
        // only records of runs were shipped (shipped moves, foreign does not): none
        let v = view(vec![tv(7, 7, 5)], vec![]);
        assert_eq!(due(Some(&log), &v, at(1000), MIN5), None);
        // progress: within the interval it waits, after it a record
        let v = view(vec![tv(9, 9, 9)], vec![]);
        assert_eq!(due(Some(&log), &v, at(100), MIN5), None);
        assert_eq!(due(Some(&log), &v, at(300), MIN5), Some((false, false)));
        // the record names the tenant that advanced
        let r = record(Some(&log), &v, "d1", at(300), false);
        assert_eq!(r["tenants"][0]["shippedSeq"], 9);
        assert_eq!(r["full"], false);
        written(&mut log, &v, at(300), false, false);
        // contents of a foreign transaction arrive late: progress
        let late = view(vec![tv(9, 8, 9)], vec![]);
        let mut l2 = log.clone();
        written(&mut l2, &late, at(300), false, false);
        assert_eq!(due(Some(&l2), &v, at(1000), MIN5), Some((false, false)));
        // contents of records of runs only: none
        let own = view(vec![tv(12, 12, 9)], vec![]);
        assert_eq!(due(Some(&log), &own, at(1000), MIN5), None);
        // an alert: at once, also within the interval; a second change waits
        let a = view(vec![tv(9, 9, 9)], vec![al("backup.target_not_ready", "warn")]);
        assert_eq!(due(Some(&log), &a, at(310), MIN5), Some((false, true)));
        written(&mut log, &a, at(310), false, true);
        let b = view(vec![tv(9, 9, 9)], vec![]);
        assert_eq!(due(Some(&log), &b, at(320), MIN5), None, "a flapping alert waits");
        assert_eq!(due(Some(&log), &b, at(610), MIN5), Some((false, false)));
        let r = record(Some(&log), &a, "d1", at(310), false);
        assert_eq!(r["alerts"][0]["level"], "warning");
        written(&mut log, &b, at(610), false, false);
        // a day after the last full record: a full one, naming every tenant
        assert_eq!(due(Some(&log), &b, at(86400), MIN5), Some((true, false)));
        let r = record(Some(&log), &b, "d1", at(86400), true);
        assert_eq!(r["tenants"].as_array().unwrap().len(), 1);
        assert_eq!(r["full"], true);
        // a new set is an event
        let mut n = b.clone();
        n.set = Some("s2".into());
        assert_eq!(due(Some(&log), &n, at(1000), MIN5), Some((false, false)));
        assert_eq!(record(Some(&log), &n, "d1", at(1000), false)["events"][0]["kind"], "new_set");
    }

    #[test]
    fn retention_keeps_the_newest_full_record() {
        let f = |id: &str, t: &str, at: &str, full: bool| Found {
            id: id.into(),
            target: t.into(),
            at: at.into(),
            full,
        };
        let found = vec![
            f("1", "a", "2026-01-01T00:00:00Z", true),
            f("2", "a", "2026-01-02T00:00:00Z", true),
            f("3", "a", "2026-01-03T00:00:00Z", false),
            f("4", "b", "2026-01-01T00:00:00Z", true),
        ];
        let mut gone = to_delete(&found, &BTreeSet::new());
        gone.sort();
        assert_eq!(gone, vec!["1", "3"]);
        // a newer full record of b after the cut-off: its old one goes as well
        let mut gone = to_delete(&found, &BTreeSet::from(["b".to_string()]));
        gone.sort();
        assert_eq!(gone, vec!["1", "3", "4"]);
    }
}
