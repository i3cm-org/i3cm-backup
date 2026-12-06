//! A consistent cut: the journal heads and every compared table in one REPEATABLE READ snapshot.
//! Because the journal entry is written in the same transaction as the rows (draft SPEC §2.2),
//! the snapshot holds exactly the effects of the entries up to the heads it reads.

use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use tokio_postgres::Client;

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Snapshot {
    /// Head seq per chain.
    pub heads: BTreeMap<String, i64>,
    /// Rows per table, as canonical JSON text, sorted.
    pub tables: BTreeMap<String, Vec<String>>,
    /// When the snapshot was taken (for a cut by time, `restore --until-time`).
    #[serde(default)]
    pub taken_at: Option<chrono::DateTime<chrono::Utc>>,
}

/// Rows of a table as canonical JSON (keys sorted by serde_json's map), sorted.
pub async fn rows(c: &impl tokio_postgres::GenericClient, table: &str) -> Result<Vec<String>> {
    let rs = c.query(&format!("SELECT to_jsonb(t) FROM {} t", crate::q(table)), &[]).await?;
    let mut out: Vec<String> = rs.iter().map(|r| canon_row(&r.get::<_, serde_json::Value>(0))).collect();
    out.sort();
    Ok(out)
}

pub async fn take(c: &mut Client) -> Result<Snapshot> {
    let tx = c
        .build_transaction()
        .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
        .read_only(true)
        .start()
        .await?;
    let mut s = Snapshot {
        taken_at: Some(tx.query_one("SELECT now()", &[]).await?.get(0)),
        ..Default::default()
    };
    for r in tx.query("SELECT chain, seq FROM journal_head", &[]).await? {
        s.heads.insert(r.get(0), r.get(1));
    }
    let cat = crate::catalog::Catalog::read(&tx).await?;
    for t in cat.tables.keys() {
        s.tables.insert(t.clone(), rows(&tx, t).await?);
    }
    tx.commit().await?;
    Ok(s)
}

/// The compared tables of a database now (no journal heads).
pub async fn tables(c: &Client) -> Result<Snapshot> {
    let mut s = Snapshot::default();
    for t in crate::catalog::Catalog::read(c).await?.tables.keys() {
        s.tables.insert(t.clone(), rows(c, t).await?);
    }
    Ok(s)
}

/// A row as JSON text with sorted keys, independent of serde_json's map order.
pub fn canon_row(v: &serde_json::Value) -> String {
    fn sort(v: &serde_json::Value) -> serde_json::Value {
        match v {
            serde_json::Value::Object(o) => {
                let m: std::collections::BTreeMap<String, serde_json::Value> = o.iter().map(|(k, v)| (k.clone(), sort(v))).collect();
                serde_json::to_value(m).unwrap_or_default()
            }
            serde_json::Value::Array(a) => serde_json::Value::Array(a.iter().map(sort).collect()),
            x => x.clone(),
        }
    }
    serde_json::to_string(&sort(v)).unwrap_or_default()
}
