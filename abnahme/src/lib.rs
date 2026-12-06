//! Acceptance bench for the i3cm backup journal (stage 1).
//!
//! * [`load`]: parallel orders on the stand-in's tables in the kernel's shape: new versions that
//!   close old ones, contents, texts, references, profiles (not versioned: delete and insert),
//!   tokens, purges, and several changes of one row in one transaction.
//! * [`snapshot`]: a consistent cut while the load runs (journal heads and all tables in one
//!   REPEATABLE READ snapshot).
//! * [`restore`]: the reference restore of the draft SPEC §6.3 (facts, no logic): entry by entry,
//!   one transaction each, up to a cut; erasures (purges) of the whole chain take precedence, also
//!   those after the cut.
//! * [`compare`]: table by table, all rows of all versions.

pub mod catalog;
pub mod compare;
pub mod load;
pub mod restore;
pub mod snapshot;

use anyhow::{Context, Result};

pub const SCHEMA_SQL: &str = include_str!("../sql/schema.sql");
pub const JOURNAL_SQL: &str = include_str!("../sql/journal.sql");

/// The tables the stand-in's schema should yield as catalog (checked by `check-catalog`), with
/// their keys. The bench itself reads the catalog from the database ([`catalog::Catalog`]), as it
/// will against the real kernel. `token` is journaled but never restored (SPEC §4.4, §6.5);
/// `tenant_clock`, `blob`, `idempotency` are exempt.
pub const TABLES: &[(&str, &[&str])] = &[
    ("tenant", &["id"]),
    ("txn", &["tenant_id", "id"]),
    ("txn_audit", &["tenant_id", "txn", "seq"]),
    ("object", &["tenant_id", "id"]),
    ("object_state", &["tenant_id", "object_id", "valid_from"]),
    ("t_tasks_task", &["tenant_id", "object_id", "valid_from"]),
    ("content", &["tenant_id", "object_id", "valid_from"]),
    ("text_part", &["tenant_id", "object_id", "text_type", "valid_from"]),
    ("r_tasks_task_related", &["tenant_id", "id", "valid_from"]),
    ("profile", &["tenant_id", "name"]),
    ("profile_right", &["tenant_id", "profile", "idx"]),
    ("purge_log", &["id"]),
];

/// An SQL identifier, quoted (kernel columns are camelCase, `"birthDate"`).
pub fn q(ident: &str) -> String {
    format!("\"{}\"", ident.replace('"', "\"\""))
}

/// The key of a row (as JSON object of the key columns), canonical text (keys sorted).
pub fn key_text(pk: &[String], row: &serde_json::Value) -> Option<String> {
    let mut m = std::collections::BTreeMap::new();
    for c in pk {
        m.insert(c.clone(), row.get(c)?.clone());
    }
    serde_json::to_string(&m).ok()
}

/// Canonical text of a flat JSON object (keys sorted), as `key_text` makes it.
pub fn canon(v: &serde_json::Value) -> String {
    match v.as_object() {
        Some(o) => serde_json::to_string(&o.iter().collect::<std::collections::BTreeMap<_, _>>()).unwrap_or_default(),
        None => v.to_string(),
    }
}

pub async fn connect(url_file: &std::path::Path) -> Result<tokio_postgres::Client> {
    let url = std::fs::read_to_string(url_file).with_context(|| format!("cannot read {}", url_file.display()))?;
    let (client, conn) = tokio_postgres::connect(url.trim(), tokio_postgres::NoTls).await.context("connect")?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    // rows are compared as JSON text: the same time zone on every side
    client.batch_execute("SET TIME ZONE 'UTC'").await?;
    Ok(client)
}
