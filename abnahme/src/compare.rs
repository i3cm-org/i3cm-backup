//! Table by table comparison of two states (all rows, all versions).

use crate::snapshot::Snapshot;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Debug, Clone, Serialize, PartialEq)]
pub struct TableDiff {
    pub table: String,
    pub expected: usize,
    pub actual: usize,
    pub missing: usize,
    pub extra: usize,
    /// A few examples of each.
    pub missing_examples: Vec<String>,
    pub extra_examples: Vec<String>,
}

/// Differences per table; empty if both hold the same rows.
pub fn diff(expected: &Snapshot, actual: &Snapshot) -> Vec<TableDiff> {
    let mut out = vec![];
    let names: BTreeSet<&String> = expected.tables.keys().chain(actual.tables.keys()).collect();
    for t in names {
        let e: BTreeSet<&String> = expected.tables.get(t).map(|v| v.iter().collect()).unwrap_or_default();
        let a: BTreeSet<&String> = actual.tables.get(t).map(|v| v.iter().collect()).unwrap_or_default();
        let missing: Vec<&String> = e.difference(&a).copied().collect();
        let extra: Vec<&String> = a.difference(&e).copied().collect();
        if !missing.is_empty() || !extra.is_empty() {
            out.push(TableDiff {
                table: t.clone(),
                expected: e.len(),
                actual: a.len(),
                missing: missing.len(),
                extra: extra.len(),
                missing_examples: missing.iter().take(3).map(|s| s.to_string()).collect(),
                extra_examples: extra.iter().take(3).map(|s| s.to_string()).collect(),
            });
        }
    }
    out
}

/// Remove from a snapshot every row of the objects purged after it (by tenant and object id,
/// as `purge_object` removes them).
pub fn subtract(s: &mut Snapshot, purged: &BTreeMap<String, BTreeSet<String>>, cat: &crate::catalog::Catalog) -> usize {
    // by tenant: a chain of a later epoch (`t-<id>-e<n>`) is the same tenant
    let mut by_tenant: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (chain, ids) in purged {
        let t = chain.strip_prefix("t-").unwrap_or(chain);
        let t = t.get(..36).filter(|x| x.parse::<uuid::Uuid>().is_ok()).unwrap_or(t);
        by_tenant.entry(t.to_string()).or_default().extend(ids.iter().cloned());
    }
    let row = |r: &String| serde_json::from_str::<serde_json::Value>(r).ok();
    // generators of a purged account go with it, and their templates (kernel `purge_object`)
    let mut gens: BTreeSet<(String, String)> = BTreeSet::new();
    if let Some(rows) = s.tables.get("generator") {
        for v in rows.iter().filter_map(row) {
            let t = v["tenant_id"].as_str().unwrap_or_default();
            if by_tenant
                .get(t)
                .is_some_and(|ids| ["owner", "identity"].iter().any(|c| v[*c].as_str().is_some_and(|id| ids.contains(id))))
            {
                gens.insert((t.to_string(), v["id"].as_str().unwrap_or_default().to_string()));
            }
        }
    }
    let mut n = 0;
    for (t, rows) in s.tables.iter_mut() {
        let idcols: Vec<&str> = match t.as_str() {
            "assignment" if cat.has(t, "carrier") => vec!["carrier"],
            "generator" => vec![],
            _ => cat.purge_columns(t),
        };
        let by_gen = t == "generator" || (t == "generator_template" && cat.has(t, "generator_id"));
        if idcols.is_empty() && !by_gen {
            continue;
        }
        rows.retain(|r| {
            let Some(v) = row(r) else { return true };
            let tenant = v["tenant_id"].as_str().unwrap_or_default();
            let gone = by_tenant.get(tenant).is_some_and(|ids| idcols.iter().any(|c| v[*c].as_str().is_some_and(|id| ids.contains(id))))
                || (t == "generator" && gens.contains(&(tenant.to_string(), v["id"].as_str().unwrap_or_default().to_string())))
                || (t == "generator_template" && gens.contains(&(tenant.to_string(), v["generator_id"].as_str().unwrap_or_default().to_string())));
            if gone {
                n += 1;
            }
            !gone
        });
    }
    n
}

/// Remove every row of these tenants (erased whole: the restore leaves them out).
pub fn drop_tenants(s: &mut Snapshot, chains: &[String]) -> usize {
    let ids: BTreeSet<String> = chains
        .iter()
        .filter_map(|c| c.strip_prefix("t-"))
        .map(|t| t.get(..36).unwrap_or(t).to_string())
        .collect();
    let mut n = 0;
    for (t, rows) in s.tables.iter_mut() {
        let col = if t == "tenant" { "id" } else { "tenant_id" };
        rows.retain(|r| {
            let gone = serde_json::from_str::<serde_json::Value>(r).ok().and_then(|v| v[col].as_str().map(|id| ids.contains(id))).unwrap_or(false);
            n += gone as usize;
            !gone
        });
    }
    n
}

/// Keep only the rows of these tenants (`t-<id>` chains).
pub fn only_tenants(s: &mut Snapshot, chains: &BTreeSet<String>) {
    for (t, rows) in s.tables.iter_mut() {
        let col = if t == "tenant" { "id" } else { "tenant_id" };
        rows.retain(|r| {
            serde_json::from_str::<serde_json::Value>(r)
                .ok()
                .and_then(|v| v[col].as_str().map(|id| chains.contains(&format!("t-{id}"))))
                .unwrap_or(false)
        });
    }
}

/// Row counts per table (for the report).
pub fn counts(s: &Snapshot) -> BTreeMap<String, usize> {
    s.tables.iter().map(|(t, r)| (t.clone(), r.len())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn snap(rows: &[(&str, &str)]) -> Snapshot {
        let mut s = Snapshot::default();
        for (t, r) in rows {
            s.tables.entry((*t).into()).or_default().push((*r).into());
        }
        s
    }

    #[test]
    fn finds_missing_and_extra() {
        let a = snap(&[("object", r#"{"id":"1","tenant_id":"t"}"#), ("object", r#"{"id":"2","tenant_id":"t"}"#)]);
        let b = snap(&[("object", r#"{"id":"1","tenant_id":"t"}"#), ("object", r#"{"id":"3","tenant_id":"t"}"#)]);
        let d = diff(&a, &b);
        assert_eq!(d.len(), 1);
        assert_eq!((d[0].missing, d[0].extra), (1, 1));
        assert!(diff(&a, &a).is_empty());
    }

    #[test]
    fn purged_objects_are_subtracted_under_every_key() {
        let mut a = snap(&[
            ("object", r#"{"id":"1","tenant_id":"t","last_txn":5}"#),
            ("object", r#"{"id":"2","tenant_id":"t"}"#),
            ("text_part", r#"{"object_id":"1","tenant_id":"t","text_type":"notes","valid_from":3}"#),
            ("text_part", r#"{"object_id":"1","tenant_id":"t","text_type":"notes2","valid_from":3}"#),
            ("r_tasks_task_related", r#"{"a_id":"2","b_id":"1","id":"r","tenant_id":"t","valid_from":4}"#),
            ("object", r#"{"id":"1","tenant_id":"u"}"#),
        ]);
        let purged = BTreeMap::from([("t-t".to_string(), BTreeSet::from(["1".to_string()]))]);
        let t = |cols: &[&str]| crate::catalog::Table {
            pk: vec![],
            columns: cols.iter().map(|s| s.to_string()).collect(),
        };
        let cat = crate::catalog::Catalog {
            tables: BTreeMap::from([
                ("object".to_string(), t(&["tenant_id", "id"])),
                ("text_part".to_string(), t(&["tenant_id", "object_id"])),
                ("r_tasks_task_related".to_string(), t(&["tenant_id", "id", "a_id", "b_id"])),
            ]),
        };
        assert_eq!(subtract(&mut a, &purged, &cat), 4);
        assert_eq!(a.tables["object"].len(), 2, "object 1 of another tenant stays");
    }

    #[test]
    fn tenant_filter() {
        let mut a = snap(&[
            ("tenant", r#"{"id":"t1"}"#),
            ("tenant", r#"{"id":"t2"}"#),
            ("object", r#"{"id":"1","tenant_id":"t1"}"#),
            ("object", r#"{"id":"2","tenant_id":"t2"}"#),
        ]);
        only_tenants(&mut a, &BTreeSet::from(["t-t2".to_string()]));
        assert_eq!(a.tables["tenant"], vec![r#"{"id":"t2"}"#.to_string()]);
        assert_eq!(a.tables["object"].len(), 1);
    }
}
