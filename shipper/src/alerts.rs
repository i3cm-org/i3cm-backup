//! Active alerts: raised and cleared on change, sent to a webhook, written to the log.

use crate::state::Alert;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Events not yet delivered to the webhook, kept in the state so none is lost across rounds or
/// restarts: sent in order, the first failure stops the delivery until its time comes again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Queued {
    pub event: serde_json::Value,
    pub tries: u32,
    pub next_at: DateTime<Utc>,
}

/// At most this many events wait; beyond it the oldest are dropped (and logged).
const OUTBOX_MAX: usize = 1000;
/// An event the webhook refused this many times is dropped (and logged): one the webhook never
/// takes must not hold up the others.
const TRIES_MAX: u32 = 20;

/// Wait after the `n`th failed try: 10 s, doubling, at most 15 min.
fn backoff(n: u32) -> chrono::Duration {
    chrono::Duration::seconds((10i64 << n.saturating_sub(1).min(7)).min(900))
}

pub struct Alerter {
    webhook: Option<String>,
    client: reqwest::Client,
    /// Every event raised or cleared since start, as sent (for `status` and tests).
    pub log: std::sync::Mutex<Vec<serde_json::Value>>,
}

pub fn key(a: &Alert) -> String {
    format!("{}/{}/{}", a.target, a.id, a.chain.as_deref().unwrap_or("-"))
}

pub fn alert(id: &str, level: &str, target: &str, chain: Option<&str>, since: DateTime<Utc>, detail: impl Into<String>) -> Alert {
    Alert {
        id: id.into(),
        level: level.into(),
        target: target.into(),
        chain: chain.map(String::from),
        since,
        detail: detail.into(),
    }
}

impl Alerter {
    pub fn new(webhook: Option<String>) -> Alerter {
        Self::with_ca(webhook, None)
    }

    /// An alerter whose webhook is also trusted with the certificates of `ca` (PEM), beside the
    /// built-in roots. Certificates that cannot be read are left out (the configuration checks
    /// them before).
    pub fn with_ca(webhook: Option<String>, ca: Option<&[u8]>) -> Alerter {
        let mut b = reqwest::Client::builder().timeout(std::time::Duration::from_secs(10));
        if let Some(pem) = ca {
            for c in reqwest::Certificate::from_pem_bundle(pem).unwrap_or_default() {
                b = b.add_root_certificate(c);
            }
        }
        Alerter {
            webhook,
            client: b.build().expect("http client"),
            log: std::sync::Mutex::new(vec![]),
        }
    }

    /// Replace the active alerts of the scope by `now_active`; send what was raised or cleared,
    /// after what still waits in `outbox`. An alert that stays keeps its first `since`.
    pub async fn sync(&self, active: &mut BTreeMap<String, Alert>, scope: &str, now_active: Vec<Alert>, outbox: &mut Vec<Queued>, now: DateTime<Utc>) {
        let mut next: BTreeMap<String, Alert> = BTreeMap::new();
        for a in now_active {
            let k = key(&a);
            let a = match active.get(&k) {
                Some(old) if old.level == a.level => Alert { since: old.since, ..a },
                _ => a,
            };
            next.insert(k, a);
        }
        let mut events = vec![];
        for (k, a) in &next {
            if active.get(k).is_none_or(|o| o.level != a.level) {
                if a.level == "info" {
                    tracing::info!(alert = %a.id, target = %a.target, chain = ?a.chain, "{}", a.detail);
                    events.push(serde_json::json!({"event": "raised", "alert": a}));
                    continue;
                }
                tracing::warn!(alert = %a.id, level = %a.level, target = %a.target, chain = ?a.chain, "{}", a.detail);
                events.push(serde_json::json!({"event": "raised", "alert": a}));
            }
        }
        let gone: Vec<String> = active.keys().filter(|k| k.starts_with(&format!("{scope}/")) && !next.contains_key(*k)).cloned().collect();
        for k in gone {
            if let Some(a) = active.remove(&k) {
                tracing::info!(alert = %a.id, target = %a.target, chain = ?a.chain, "cleared");
                events.push(serde_json::json!({"event": "cleared", "alert": a}));
            }
        }
        active.retain(|k, _| !k.starts_with(&format!("{scope}/")));
        active.extend(next);
        {
            let mut log = self.log.lock().unwrap_or_else(|e| e.into_inner());
            log.extend(events.iter().cloned());
            let n = log.len();
            if n > 1000 {
                log.drain(..n - 1000);
            }
        }
        let Some(url) = &self.webhook else {
            outbox.clear();
            return;
        };
        outbox.extend(events.into_iter().map(|event| Queued { event, tries: 0, next_at: now }));
        if outbox.len() > OUTBOX_MAX {
            let n = outbox.len() - OUTBOX_MAX;
            tracing::error!("webhook: {n} undelivered events dropped (more than {OUTBOX_MAX} waiting)");
            outbox.drain(..n);
        }
        let waiting = outbox.len();
        while let Some(q) = outbox.first_mut() {
            if q.next_at > now {
                break;
            }
            match self.client.post(url).json(&q.event).send().await.and_then(|r| r.error_for_status()) {
                Ok(_) => {
                    outbox.remove(0);
                }
                Err(err) if q.tries + 1 >= TRIES_MAX => {
                    tracing::error!("webhook: {}; event dropped after {TRIES_MAX} tries: {}", err.without_url(), q.event);
                    outbox.remove(0);
                }
                Err(err) => {
                    q.tries += 1;
                    q.next_at = now + backoff(q.tries);
                    tracing::error!("webhook: {} ({} events wait, try {} again at {})", err.without_url(), waiting, q.tries + 1, q.next_at);
                    break;
                }
            }
        }
    }
}
