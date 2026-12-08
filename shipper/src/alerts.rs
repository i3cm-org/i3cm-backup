//! Active alerts: raised and cleared on change, sent to a webhook, written to the log.

use crate::state::Alert;
use chrono::{DateTime, Utc};
use std::collections::BTreeMap;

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
        Alerter {
            webhook,
            client: reqwest::Client::builder().timeout(std::time::Duration::from_secs(10)).build().expect("http client"),
            log: std::sync::Mutex::new(vec![]),
        }
    }

    /// Replace the active alerts of the scope by `now_active`; send what was raised or cleared.
    /// An alert that stays keeps its first `since`.
    pub async fn sync(&self, active: &mut BTreeMap<String, Alert>, scope: &str, now_active: Vec<Alert>) {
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
        if let Some(url) = &self.webhook {
            for e in events {
                if let Err(err) = self.client.post(url).json(&e).send().await.and_then(|r| r.error_for_status()) {
                    tracing::error!("webhook: {}", err.without_url());
                }
            }
        }
    }
}
