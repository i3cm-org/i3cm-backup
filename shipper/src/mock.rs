//! Stand-in for the kernel's three routes for backup readers, in memory and over HTTP, in the row
//! format of the kernel: heads `{"seq","txn":{..}}`, rows `{"seq","table","op","row"}` with
//! camel case columns, a content row with `download`, the end line `{"end","seq","more"}`, and
//! the tenant list with `lastSeqAt` and `lifeId`. It can also answer with the errors the shipper
//! must handle (missing end line, a gap, refusals, contents that are gone or differ), and it
//! counts what it was asked.

use axum::body::Body;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, SubsecRound, Utc};
use rand::RngCore;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

/// A row of a transaction, without its `seq` (given when served, so a tenant can be renumbered).
#[derive(Debug, Clone)]
pub struct MockRow {
    pub table: String,
    pub op: String,
    pub row: Value,
    /// Content rows that open carry the path of their bytes.
    pub download: bool,
}

#[derive(Debug, Clone)]
pub struct MockTxn {
    pub id: i64,
    pub at: String,
    pub rows: Vec<MockRow>,
}

#[derive(Debug, Clone)]
pub struct MockTenant {
    pub id: String,
    pub name: String,
    pub root_room: String,
    pub created_at: String,
    pub life_id: String,
    pub purged_at: Option<String>,
    pub in_scope: bool,
    pub contents_pending: bool,
    pub txns: Vec<MockTxn>,
    next_txn_id: i64,
}

/// How the mock misbehaves on purpose.
#[derive(Debug, Default)]
pub struct Faults {
    /// The next answers of `changes` end without the end line (after half of their lines), the
    /// last line cut short.
    pub truncate: u32,
    /// The next answers of `changes` break off: half of their lines, then a piece of the next
    /// line, then the body ends with an error (the connection drops).
    pub break_stream: u32,
    /// The next answers of `changes` end cleanly after half of their lines, without the end line.
    pub cut_at_line: u32,
    /// Content requests of these objects get more bytes than their row names.
    pub oversize: BTreeSet<String>,
    /// The next answer of `changes` leaves out its second transaction.
    pub gap: u32,
    /// Status and error id for the next answers of `tenants` and `changes`.
    pub refuse: Option<(u16, String)>,
    pub refuse_count: u32,
    /// Answer every content request with 429 this many times.
    pub too_many: u32,
    /// Answer `changes` with 429 this many times.
    pub too_many_changes: u32,
    /// Answer this many requests of `changes` (only) with the error of `refuse`.
    pub refuse_changes: u32,
    /// Objects whose content answers `404 object.not_found`.
    pub missing: BTreeSet<String>,
    /// Objects whose content answers `404 content.lost`.
    pub lost: BTreeSet<String>,
    /// Objects whose content answers `503 content.not_restored`.
    pub not_restored: BTreeSet<String>,
    /// Objects whose bytes differ from this range (0-based) on.
    pub differ_from_range: BTreeMap<String, u32>,
    /// Every request fails with 503 (kernel down).
    pub down: bool,
    /// Requests of `tenants` and `changes` get no answer while this is set (a kernel that hangs).
    pub hang: bool,
}

#[derive(Debug, Default, Clone)]
pub struct Counters {
    pub tenants: u32,
    pub changes: u32,
    /// Content requests per object id.
    pub content: BTreeMap<String, u32>,
    /// Range requests per object id, by range number.
    pub ranges: BTreeMap<String, Vec<u64>>,
    /// Every content request: object id and the version asked for (`at`).
    pub asked: Vec<(String, Option<i64>)>,
    /// Requests of `GET /v1/drones/me`, and the tokens they came with.
    pub me: Vec<String>,
}

impl Counters {
    pub fn backup_requests(&self) -> u32 {
        self.tenants + self.changes
    }
}

#[derive(Default)]
struct Inner {
    tenants: Vec<MockTenant>,
    /// Bytes per tenant, object and version (`validFrom`).
    contents: BTreeMap<(String, String, i64), Vec<u8>>,
    /// Bytes that replaced every version of an object (redaction).
    replaced: BTreeMap<(String, String), Vec<u8>>,
    /// Objects removed for good.
    purged: BTreeSet<(String, String)>,
    /// Commit times from now on (`None`: the real clock).
    clock: Option<DateTime<Utc>>,
    /// Last id of the purge log.
    purge_ids: i64,
}

pub struct MockKernel {
    inner: Mutex<Inner>,
    pub token: Mutex<String>,
    pub faults: Mutex<Faults>,
    pub counters: Mutex<Counters>,
    /// Size of the ranges the shipper asks for (to number them in the counters and faults).
    pub part_size: Mutex<u64>,
    /// Redactions with a replacement content carry the path of its bytes (`download`), as newer
    /// kernels write them; without, a reader takes the last link of the object.
    pub redaction_links: Mutex<bool>,
    /// The drone's own entry for `GET /v1/drones/me` (`name`, `config` with `settings`); `None`:
    /// `404 drone.not_a_drone`.
    pub drone: Mutex<Option<Value>>,
}

pub fn uuid() -> String {
    crate::keys::new_uuid()
}

fn time(t: DateTime<Utc>) -> String {
    t.trunc_subsecs(6).to_rfc3339_opts(chrono::SecondsFormat::Micros, false)
}

impl MockKernel {
    pub fn new(token: &str) -> Arc<MockKernel> {
        Arc::new(MockKernel {
            inner: Mutex::new(Inner::default()),
            token: Mutex::new(token.into()),
            faults: Mutex::new(Faults::default()),
            counters: Mutex::new(Counters::default()),
            part_size: Mutex::new(16 << 20),
            redaction_links: Mutex::new(false),
            drone: Mutex::new(None),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Make the account a drone named `name` whose `base:settings` are `settings`.
    pub fn set_drone(&self, name: &str, settings: Value) {
        *self.drone.lock().unwrap_or_else(|e| e.into_inner()) = Some(json!({
            "id": uuid(), "name": name, "profiles": ["base:backupReader", "backup:drone"], "state": "active",
            "config": {"filters": [], "worker": null, "concurrency": null, "pollSeconds": null, "settings": settings},
        }));
    }

    pub fn faults(&self) -> std::sync::MutexGuard<'_, Faults> {
        self.faults.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn counters(&self) -> Counters {
        self.counters.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Commit times from now on (for tests of lag and age); `None`: the real clock.
    pub fn set_clock(&self, t: Option<DateTime<Utc>>) {
        self.lock().clock = t;
    }

    pub fn add_tenant(&self, name: &str) -> String {
        self.add_tenant_with_id(&uuid(), name)
    }

    /// A tenant under an id of the caller's choosing (also one that is no UUID, to test readers).
    pub fn add_tenant_with_id(&self, id: &str, name: &str) -> String {
        let id = id.to_string();
        let now = self.lock().clock.unwrap_or_else(Utc::now);
        self.lock().tenants.push(MockTenant {
            id: id.clone(),
            name: name.into(),
            root_room: uuid(),
            created_at: time(now),
            life_id: uuid(),
            purged_at: None,
            in_scope: true,
            contents_pending: false,
            txns: vec![],
            next_txn_id: 1001,
        });
        id
    }

    pub fn tenant(&self, id: &str) -> MockTenant {
        self.lock().tenants.iter().find(|t| t.id == id).cloned().expect("tenant")
    }

    pub fn seq(&self, id: &str) -> i64 {
        self.tenant(id).txns.len() as i64
    }

    /// Append a transaction; returns its `seq`.
    pub fn txn(&self, tenant: &str, rows: Vec<MockRow>) -> i64 {
        let mut g = self.lock();
        let at = time(g.clock.unwrap_or_else(Utc::now));
        let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
        let id = t.next_txn_id;
        t.next_txn_id += 1;
        t.txns.push(MockTxn { id, at, rows });
        t.txns.len() as i64
    }

    /// The id the next transaction of a tenant gets (`validFrom` of its rows).
    pub fn next_txn_id(&self, tenant: &str) -> i64 {
        self.tenant(tenant).next_txn_id
    }

    fn row(table: &str, op: &str, row: Value) -> MockRow {
        MockRow {
            table: table.into(),
            op: op.into(),
            row,
            download: false,
        }
    }

    /// A new object of type `f:File` with a title and, if given, a content; returns its id and
    /// the `seq` of the transaction.
    pub fn put_object(&self, tenant: &str, title: &str, content: Option<Vec<u8>>) -> (String, i64) {
        let obj = uuid();
        let v = self.next_txn_id(tenant);
        let mut rows = vec![
            Self::row("object", "object", json!({"id": obj, "createdAt": time(Utc::now()), "createdBy": null, "createdTxn": v})),
            Self::row("object_change", "opened", json!({"txn": v, "kind": 0, "objectId": obj})),
            Self::row(
                "object_state",
                "opened",
                json!({"roomId": uuid(), "objectId": obj, "deletedAt": null, "validFrom": v, "validTo": null}),
            ),
            Self::row("t_f_file", "opened", json!({"title": title, "objectId": obj, "validFrom": v, "validTo": null})),
            // a text, whose column is also named content
            Self::row(
                "text_part",
                "opened",
                json!({"content": title, "objectId": obj, "textType": "note", "validFrom": v, "validTo": null}),
            ),
        ];
        if let Some(c) = content {
            rows.push(self.content_row(tenant, &obj, v, c));
        }
        let seq = self.txn(tenant, rows);
        (obj, seq)
    }

    fn content_row(&self, tenant: &str, obj: &str, v: i64, c: Vec<u8>) -> MockRow {
        let sha = crate::journal::sha256_hex(&c);
        let size = c.len();
        self.lock().contents.insert((tenant.into(), obj.into(), v), c);
        MockRow {
            table: "content".into(),
            op: "opened".into(),
            row: json!({"size": size, "sha256": sha, "filename": "file.bin", "objectId": obj, "mediaType": "application/octet-stream", "validFrom": v, "validTo": null}),
            download: true,
        }
    }

    /// A new version of an object: its title, and a new content if given.
    pub fn update_object(&self, tenant: &str, obj: &str, title: &str, content: Option<Vec<u8>>) -> i64 {
        let v = self.next_txn_id(tenant);
        let from = self.current_from(tenant, obj, "t_f_file");
        let mut rows = vec![
            Self::row("object_change", "opened", json!({"txn": v, "kind": 0, "objectId": obj})),
            Self::row("t_f_file", "closed", json!({"objectId": obj, "validFrom": from})),
            Self::row("t_f_file", "opened", json!({"title": title, "objectId": obj, "validFrom": v, "validTo": null})),
        ];
        if let Some(c) = content {
            if let Some(cf) = self.current_from(tenant, obj, "content").into() {
                rows.push(Self::row("content", "closed", json!({"objectId": obj, "validFrom": cf})));
            }
            rows.push(self.content_row(tenant, obj, v, c));
        }
        self.txn(tenant, rows)
    }

    fn current_from(&self, tenant: &str, obj: &str, table: &str) -> i64 {
        let t = self.tenant(tenant);
        let mut from = 0;
        for x in &t.txns {
            for r in &x.rows {
                if r.table == table && r.op == "opened" && r.row["objectId"] == obj {
                    from = r.row["validFrom"].as_i64().unwrap_or(0);
                }
            }
        }
        from
    }

    /// One transaction with `n` rows of a type table (an import, a large change).
    pub fn big_txn(&self, tenant: &str, n: usize, filler: usize) -> i64 {
        let v = self.next_txn_id(tenant);
        let pad = "x".repeat(filler);
        let rows = (0..n)
            .map(|i| {
                Self::row(
                    "t_f_file",
                    "opened",
                    json!({"title": format!("row {i} {pad}"), "objectId": uuid(), "validFrom": v, "validTo": null}),
                )
            })
            .collect();
        self.txn(tenant, rows)
    }

    /// Redact an object: its values replaced in place in every version, the content too if
    /// `replacement` is given; a transaction with a row `redacted`.
    pub fn redact(&self, tenant: &str, obj: &str, replacement: Option<Vec<u8>>) -> i64 {
        let mut values = json!({"t_f_file": {"title": "xxx"}});
        if let Some(c) = &replacement {
            values["content"] = json!({"sha256": crate::journal::sha256_hex(c), "size": c.len()});
            self.lock().replaced.insert((tenant.into(), obj.into()), c.clone());
        }
        // the rows of earlier versions change in place, the heads stay
        {
            let mut g = self.lock();
            let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
            for x in &mut t.txns {
                for r in &mut x.rows {
                    if r.table == "t_f_file" && r.op == "opened" && r.row["objectId"] == obj {
                        r.row["title"] = json!("xxx");
                    }
                    if r.table == "text_part" && r.op == "opened" && r.row["objectId"] == obj {
                        r.row["content"] = json!("xxx");
                    }
                    if let Some(c) = &replacement
                        && r.table == "content"
                        && r.op == "opened"
                        && r.row["objectId"] == obj
                    {
                        r.row["sha256"] = json!(crate::journal::sha256_hex(c));
                        r.row["size"] = json!(c.len());
                    }
                }
            }
        }
        let (id, txn) = (self.purge_id(), self.next_txn_id(tenant));
        let mut row = Self::row(
            "purge_log",
            "redacted",
            json!({"id": id, "at": time(Utc::now()), "kind": "redact", "target": obj, "who": "admin", "summary": {"values": values}, "txn": txn}),
        );
        row.download = replacement.is_some() && *self.redaction_links.lock().unwrap_or_else(|e| e.into_inner());
        self.txn(tenant, vec![row])
    }

    /// Remove an object for good: its rows are no longer served, its contents are gone.
    pub fn purge_object(&self, tenant: &str, obj: &str) -> i64 {
        let mut removed = 0usize;
        {
            let mut g = self.lock();
            g.purged.insert((tenant.into(), obj.into()));
            let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
            for x in &mut t.txns {
                let before = x.rows.len();
                x.rows.retain(|r| r.row["objectId"] != obj && r.row["id"] != obj);
                removed += before - x.rows.len();
            }
        }
        let (id, txn) = (self.purge_id(), self.next_txn_id(tenant));
        self.txn(
            tenant,
            vec![Self::row(
                "purge_log",
                "purged",
                json!({"id": id, "at": time(Utc::now()), "kind": "object", "target": obj, "who": "admin", "summary": {"tenant": tenant, "ids": [obj], "rows": removed}, "txn": txn}),
            )],
        )
    }

    /// The next id of the purge log (one sequence over the instance, as in the kernel).
    fn purge_id(&self) -> i64 {
        let mut g = self.lock();
        g.purge_ids += 1;
        g.purge_ids
    }

    /// A record of the tenant's modules as it is now (`op` `state`): it moves to the last
    /// transaction that wrote it, so reading a range again may give it elsewhere or not at all.
    pub fn module_state(&self, tenant: &str, name: &str, version: &str) -> i64 {
        let v = self.next_txn_id(tenant);
        {
            let mut g = self.lock();
            let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
            for x in &mut t.txns {
                x.rows.retain(|r| !(r.table == "module_version" && r.row["name"] == name));
            }
        }
        self.txn(tenant, vec![Self::row("module_version", "state", json!({"name": name, "txn": v, "version": version}))])
    }

    /// Remove a tenant for good.
    pub fn purge_tenant(&self, tenant: &str) {
        let mut g = self.lock();
        let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
        t.purged_at = Some(time(Utc::now()));
    }

    /// A tenant restored under the same id: a new life, its transactions only up to `keep`, then
    /// `more` new ones.
    pub fn restore_same_id(&self, tenant: &str, keep: usize, more: usize) {
        {
            let mut g = self.lock();
            let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
            t.txns.truncate(keep);
            t.life_id = uuid();
            t.purged_at = None;
            t.next_txn_id += 500;
        }
        for i in 0..more {
            self.put_object(tenant, &format!("after restore {i}"), None);
        }
    }

    /// The same transactions numbered anew: the first one is left out (as a numbering that starts
    /// elsewhere would), with or without a new life id.
    pub fn renumber(&self, tenant: &str, new_life: bool) {
        let mut g = self.lock();
        let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
        if !t.txns.is_empty() {
            t.txns.remove(0);
        }
        if new_life {
            t.life_id = uuid();
        }
    }

    /// Only the life id changes.
    pub fn new_life(&self, tenant: &str) {
        let mut g = self.lock();
        g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant").life_id = uuid();
    }

    /// Change a value in the rows of the transaction `seq` in place (a redaction), head unchanged.
    pub fn change_in_place(&self, tenant: &str, seq: i64) {
        let mut g = self.lock();
        let t = g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant");
        for r in &mut t.txns[(seq - 1) as usize].rows {
            if r.row.get("title").is_some() {
                r.row["title"] = json!("xxx");
            }
        }
    }

    /// Drop the last transactions without a new life (a rolled back source).
    pub fn truncate(&self, tenant: &str, keep: usize) {
        let mut g = self.lock();
        g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant").txns.truncate(keep);
    }

    pub fn set_scope(&self, tenant: &str, in_scope: bool) {
        let mut g = self.lock();
        g.tenants.iter_mut().find(|t| t.id == tenant).expect("tenant").in_scope = in_scope;
    }

    /// The lines of the transactions of a tenant after `after` as `changes` delivers them, without
    /// the end line (to compare with what a fetch returns).
    pub fn lines(&self, tenant: &str, after: i64) -> Vec<String> {
        let t = self.tenant(tenant);
        let mut out = vec![];
        for (i, x) in t.txns.iter().enumerate() {
            let seq = i as i64 + 1;
            if seq > after {
                out.extend(txn_lines(&t, seq, x));
            }
        }
        out
    }

    /// The rows of the tenant list as the route serves it now.
    pub fn tenants_rows(&self) -> Vec<Value> {
        self.tenants_json()["tenants"].as_array().cloned().unwrap_or_default()
    }

    fn tenants_json(&self) -> Value {
        let g = self.lock();
        let mut out = vec![];
        for t in g.tenants.iter().filter(|t| t.in_scope) {
            match &t.purged_at {
                Some(p) => out.push(json!({"id": t.id, "name": t.name, "purged": true, "purgedAt": p})),
                None => {
                    let mut v = json!({
                        "id": t.id, "name": t.name, "rootRoom": t.root_room, "createdAt": t.created_at, "development": false,
                        "developmentSince": null, "operator": false, "timeZone": null, "seq": t.txns.len(),
                        "lastSeqAt": t.txns.last().map(|x| x.at.clone()), "lifeId": t.life_id,
                    });
                    if t.contents_pending {
                        v["contentsPending"] = json!(true);
                    }
                    out.push(v);
                }
            }
        }
        json!({ "tenants": out })
    }

    /// Lines of one answer of `changes` (with the end line), or an error.
    fn answer(&self, tenant: &str, after: i64, max_rows: i64) -> Result<Vec<String>, (u16, &'static str)> {
        let t = {
            let g = self.lock();
            g.tenants.iter().find(|t| t.id == tenant && t.in_scope && t.purged_at.is_none()).cloned()
        };
        let Some(t) = t else { return Err((404, "backup.tenant_unknown")) };
        if !(1..=100_000).contains(&max_rows) {
            return Err((400, "backup.max_rows_invalid"));
        }
        let highest = t.txns.len() as i64;
        if after < 0 || after > highest {
            return Err((400, "backup.after_invalid"));
        }
        let mut out = vec![];
        let (mut seq, mut rows) = (after, 0i64);
        while seq < highest {
            let x = &t.txns[seq as usize];
            seq += 1;
            let ls = txn_lines(&t, seq, x);
            rows += ls.len() as i64;
            out.push(ls);
            if rows >= max_rows {
                break;
            }
        }
        {
            let mut f = self.faults();
            if f.gap > 0 && out.len() >= 3 {
                f.gap -= 1;
                out.remove(1);
            }
        }
        let mut lines: Vec<String> = out.into_iter().flatten().collect();
        lines.push(json!({"end": true, "seq": seq, "more": seq < highest}).to_string());
        Ok(lines)
    }
}

fn txn_lines(t: &MockTenant, seq: i64, x: &MockTxn) -> Vec<String> {
    // every column of the transaction in camel case, keys in the order PostgreSQL gives jsonb
    // (by length, then bytes)
    let mut out = vec![format!(
        "{{\"seq\":{seq},\"txn\":{{\"at\":{},\"id\":{},\"seq\":{seq},\"tool\":null,\"audit\":[],\"module\":\"base\",\"account\":null,\"tokenId\":null,\"function\":\"write\",\"onBehalfOf\":null,\"tokenLabel\":null}}}}",
        Value::String(x.at.clone()),
        x.id
    )];
    for r in &x.rows {
        let mut l = format!("{{\"seq\":{seq},\"table\":{},\"op\":\"{}\",\"row\":{}", Value::String(r.table.clone()), r.op, r.row);
        if r.download {
            // a content row names its version; a redaction its object and transaction
            let (object, at) = match r.row.get("objectId") {
                Some(o) => (o, &r.row["validFrom"]),
                None => (&r.row["target"], &r.row["txn"]),
            };
            let link = format!("/v1/objects/{}/content?at={}&tenant={}", object.as_str().unwrap_or_default(), at, t.id);
            l.push_str(&format!(",\"download\":{}", Value::String(link)));
        }
        l.push('}');
        out.push(l);
    }
    out
}

fn error(status: u16, id: &str, retry: Option<u64>) -> Response {
    let mut r = (
        StatusCode::from_u16(status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        axum::Json(json!({"error_id": id, "description": id, "params": {}})),
    )
        .into_response();
    if let Some(s) = retry {
        r.headers_mut().insert(header::RETRY_AFTER, header::HeaderValue::from(s));
    }
    r
}

impl MockKernel {
    fn check(&self, h: &HeaderMap, backup_route: bool) -> Option<Response> {
        if self.faults().down {
            return Some(error(503, "server.unavailable", None));
        }
        let want = format!("Bearer {}", self.token.lock().unwrap_or_else(|e| e.into_inner()));
        if h.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()) != Some(want.as_str()) {
            return Some(error(401, "auth.invalid_token", None));
        }
        if backup_route {
            let mut f = self.faults();
            if f.refuse_count > 0
                && let Some((s, id)) = f.refuse.clone()
            {
                f.refuse_count -= 1;
                return Some(error(s, &id, None));
            }
        }
        None
    }
}

async fn h_me(State(k): State<Arc<MockKernel>>, h: HeaderMap) -> Response {
    let token = h
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or_default()
        .to_string();
    k.counters.lock().unwrap_or_else(|e| e.into_inner()).me.push(token);
    if let Some(r) = k.check(&h, false) {
        return r;
    }
    match k.drone.lock().unwrap_or_else(|e| e.into_inner()).clone() {
        Some(v) => axum::Json(v).into_response(),
        None => error(404, "drone.not_a_drone", None),
    }
}

/// Waits while the kernel hangs.
async fn hang(k: &MockKernel) {
    while k.faults().hang {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

async fn h_tenants(State(k): State<Arc<MockKernel>>, h: HeaderMap) -> Response {
    k.counters.lock().unwrap_or_else(|e| e.into_inner()).tenants += 1;
    hang(&k).await;
    if let Some(r) = k.check(&h, true) {
        return r;
    }
    axum::Json(k.tenants_json()).into_response()
}

#[derive(Deserialize)]
struct ChangesQ {
    after: Option<i64>,
    #[serde(rename = "maxRows")]
    max_rows: Option<i64>,
}

async fn h_changes(State(k): State<Arc<MockKernel>>, h: HeaderMap, Path(id): Path<String>, Query(q): Query<ChangesQ>) -> Response {
    k.counters.lock().unwrap_or_else(|e| e.into_inner()).changes += 1;
    hang(&k).await;
    if let Some(r) = k.check(&h, true) {
        return r;
    }
    {
        let mut f = k.faults();
        if f.too_many_changes > 0 {
            f.too_many_changes -= 1;
            return error(429, "backup.too_many", Some(0));
        }
        if f.refuse_changes > 0
            && let Some((s, id)) = f.refuse.clone()
        {
            f.refuse_changes -= 1;
            return error(s, &id, None);
        }
    }
    match k.answer(&id, q.after.unwrap_or(0), q.max_rows.unwrap_or(10_000)) {
        Ok(mut lines) => {
            {
                let mut f = k.faults();
                if f.break_stream > 0 {
                    f.break_stream -= 1;
                    let keep = ((lines.len() - 1) / 2).max(1);
                    let next = lines.get(keep).cloned().unwrap_or_default();
                    let mut body = lines[..keep].join("\n");
                    body.push('\n');
                    body.push_str(&next[..next.len() / 2]);
                    use futures_util::StreamExt;
                    // the first piece goes out, then the connection drops
                    let first = futures_util::stream::iter([Ok::<axum::body::Bytes, std::io::Error>(body.into())]);
                    let broken = futures_util::stream::once(async {
                        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                        Err::<axum::body::Bytes, std::io::Error>(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "connection dropped"))
                    });
                    return ([(header::CONTENT_TYPE, "application/x-ndjson")], Body::from_stream(first.chain(broken))).into_response();
                }
                if f.cut_at_line > 0 {
                    f.cut_at_line -= 1;
                    let keep = ((lines.len() - 1) / 2).max(1);
                    let mut body = lines[..keep].join("\n");
                    body.push('\n');
                    return ([(header::CONTENT_TYPE, "application/x-ndjson")], body).into_response();
                }
                if f.truncate > 0 {
                    f.truncate -= 1;
                    let keep = (lines.len() - 1) / 2;
                    lines.truncate(keep.max(1));
                    // the connection drops: the last line ends without a line end
                    let mut body = lines.join("\n");
                    body.truncate(body.len().saturating_sub(3));
                    return ([(header::CONTENT_TYPE, "application/x-ndjson")], body).into_response();
                }
            }
            let mut body = lines.join("\n");
            body.push('\n');
            ([(header::CONTENT_TYPE, "application/x-ndjson")], Body::from(body)).into_response()
        }
        Err((s, e)) => error(s, e, None),
    }
}

#[derive(Deserialize)]
struct ContentQ {
    at: Option<i64>,
    tenant: Option<String>,
}

fn range_of(h: &HeaderMap) -> Option<(u64, u64)> {
    let v = h.get(header::RANGE)?.to_str().ok()?.strip_prefix("bytes=")?;
    let (a, b) = v.split_once('-')?;
    Some((a.parse().ok()?, b.parse().ok()?))
}

async fn h_content(State(k): State<Arc<MockKernel>>, h: HeaderMap, Path(id): Path<String>, Query(q): Query<ContentQ>) -> Response {
    let range = range_of(&h);
    let part_size = *k.part_size.lock().unwrap_or_else(|e| e.into_inner());
    {
        let mut c = k.counters.lock().unwrap_or_else(|e| e.into_inner());
        *c.content.entry(id.clone()).or_default() += 1;
        c.asked.push((id.clone(), q.at));
        if let Some((a, _)) = range {
            c.ranges.entry(id.clone()).or_default().push(a / part_size.max(1));
        }
    }
    if let Some(r) = k.check(&h, false) {
        return r;
    }
    {
        let mut f = k.faults();
        if f.too_many > 0 {
            f.too_many -= 1;
            return error(429, "backup.too_many", Some(0));
        }
        if f.missing.contains(&id) {
            return error(404, "object.not_found", None);
        }
        if f.lost.contains(&id) {
            return error(404, "content.lost", None);
        }
        if f.not_restored.contains(&id) {
            return error(503, "content.not_restored", Some(1));
        }
    }
    let tenant = q.tenant.unwrap_or_default();
    let data = {
        let g = k.lock();
        if g.purged.contains(&(tenant.clone(), id.clone())) {
            None
        } else if let Some(r) = g.replaced.get(&(tenant.clone(), id.clone())) {
            Some(r.clone())
        } else {
            g.contents.get(&(tenant.clone(), id.clone(), q.at.unwrap_or(0))).cloned()
        }
    };
    let Some(mut data) = data else { return error(404, "object.not_found", None) };
    if k.faults().oversize.contains(&id) {
        data.extend(std::iter::repeat_n(0u8, 4096));
    }
    if let Some(&from) = k.faults().differ_from_range.get(&id) {
        let start = (from as u64 * part_size) as usize;
        for b in data.iter_mut().skip(start) {
            *b ^= 0x5a;
        }
    }
    match range {
        Some((a, b)) => {
            let total = data.len() as u64;
            let end = b.min(total.saturating_sub(1));
            if a >= total {
                return error(416, "range.invalid", None);
            }
            let slice = data[a as usize..=end as usize].to_vec();
            let mut r = (StatusCode::PARTIAL_CONTENT, slice).into_response();
            r.headers_mut()
                .insert(header::CONTENT_RANGE, header::HeaderValue::from_str(&format!("bytes {a}-{end}/{total}")).expect("ascii"));
            r
        }
        None => (StatusCode::OK, data).into_response(),
    }
}

pub fn router(k: Arc<MockKernel>) -> axum::Router {
    axum::Router::new()
        .route("/v1/backup/tenants", axum::routing::get(h_tenants))
        .route("/v1/backup/tenants/{id}/changes", axum::routing::get(h_changes))
        .route("/v1/objects/{id}/content", axum::routing::get(h_content))
        .route("/v1/drones/me", axum::routing::get(h_me))
        .with_state(k)
}

/// Serve the routes on `addr` (`127.0.0.1:0` for a free port); returns the base address.
pub async fn serve(k: Arc<MockKernel>, addr: &str) -> anyhow::Result<String> {
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router(k)).await {
            tracing::error!("mock kernel: {e}");
        }
    });
    Ok(format!("http://{local}"))
}

/// Fill a kernel with tenants and transactions: each tenant gets `txns` transactions, every
/// `content_every`-th with a content of `content_size` bytes (0: none).
pub fn generate(k: &MockKernel, tenants: &[String], txns: usize, content_every: usize, content_size: usize) -> Vec<String> {
    let mut ids = vec![];
    for name in tenants {
        let id = k.add_tenant(name);
        for i in 1..=txns {
            let content = (content_every > 0 && i % content_every == 0).then(|| {
                let mut d = vec![0u8; content_size];
                rand::thread_rng().fill_bytes(&mut d);
                d
            });
            k.put_object(&id, &format!("{name} {i}"), content);
        }
        ids.push(id);
    }
    ids
}
