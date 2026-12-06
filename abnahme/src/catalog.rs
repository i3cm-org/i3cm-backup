//! The tables the bench restores and compares, read from the database instead of a fixed list:
//! every table of the current schema with a primary key, except the journal's own tables and
//! those exempt from the capture. Against the stand-in this gives
//! [`crate::TABLES`]; against the kernel it gives the kernel's tables after `migrate`.
//!
//! What `purge_object` removes follows from the columns, as in the kernel (`tables_with`): rows
//! with `object_id`, relation rows with `a_id`/`b_id`, and the `object` row itself.

use anyhow::{Result, ensure};
use std::collections::BTreeMap;

/// Exempt from capture (`JOURNAL_EXEMPT`), and `token` (captured, never restored:
/// tokens are issued anew).
pub const EXEMPT: &[&str] = &[
    "blob",
    "idempotency",
    "upload",
    "upload_part",
    "lease",
    "lease_break",
    "wopi_session",
    "wopi_buffer",
    "filter_event",
    "filter_event_pruned",
    "filter_event_gone",
    "schedule_run",
    "generator_run",
    "generator_notice",
    "drone_error",
    "tenant_clock",
    "invitation",
    "schema_state",
    "token",
];
pub const EXEMPT_PREFIXES: &[&str] = &["journal", "restore_"];

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Table {
    pub pk: Vec<String>,
    pub columns: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Catalog {
    pub tables: BTreeMap<String, Table>,
}

pub fn exempt(table: &str) -> bool {
    EXEMPT.contains(&table) || EXEMPT_PREFIXES.iter().any(|p| table.starts_with(p))
}

impl Catalog {
    pub async fn read(c: &impl tokio_postgres::GenericClient) -> Result<Catalog> {
        let rows = c
            .query(
                "SELECT t.relname::text, array_agg(a.attname::text ORDER BY k.ord) \
                 FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace \
                 JOIN pg_index i ON i.indrelid = t.oid AND i.indisprimary \
                 CROSS JOIN LATERAL unnest(i.indkey) WITH ORDINALITY AS k(attnum, ord) \
                 JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum \
                 WHERE n.nspname = current_schema() AND t.relkind IN ('r', 'p') AND NOT t.relispartition \
                 AND k.ord <= i.indnkeyatts GROUP BY t.relname ORDER BY 1",
                &[],
            )
            .await?;
        let mut cat = Catalog::default();
        for r in rows {
            let name: String = r.get(0);
            if exempt(&name) {
                continue;
            }
            let pk: Vec<String> = r.get(1);
            let columns: Vec<String> = c
                .query(
                    "SELECT column_name::text FROM information_schema.columns WHERE table_name = $1 AND table_schema = current_schema() ORDER BY ordinal_position",
                    &[&name],
                )
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect();
            // tenant data only: the instance chain (catalogue, packages) is not restored here
            if name != "tenant" && !columns.iter().any(|c| c == "tenant_id") {
                continue;
            }
            cat.tables.insert(name, Table { pk, columns });
        }
        ensure!(!cat.tables.is_empty(), "no tables found: load the schema first");
        // a business table without a primary key would be neither restored nor compared
        let nopk: Vec<String> = c
            .query(
                "SELECT t.relname::text FROM pg_class t JOIN pg_namespace n ON n.oid = t.relnamespace \
                 WHERE n.nspname = current_schema() AND t.relkind IN ('r', 'p') AND NOT t.relispartition \
                 AND NOT EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = t.oid AND i.indisprimary) ORDER BY 1",
                &[],
            )
            .await?
            .iter()
            .map(|r| r.get::<_, String>(0))
            .filter(|t| !exempt(t))
            .collect();
        ensure!(nopk.is_empty(), "tables without a primary key cannot be restored by key: {}", nopk.join(", "));
        Ok(cat)
    }

    pub fn pk(&self, table: &str) -> Option<&[String]> {
        self.tables.get(table).map(|t| t.pk.as_slice())
    }

    pub fn key_text(&self, table: &str, row: &serde_json::Value) -> Option<String> {
        crate::key_text(self.pk(table)?, row)
    }

    /// The columns by which `purge_object` finds the rows of an object in a table.
    pub fn purge_columns(&self, table: &str) -> Vec<&'static str> {
        let Some(t) = self.tables.get(table) else { return vec![] };
        let has = |c: &str| t.columns.iter().any(|x| x == c);
        // purge_object works within a tenant
        if !has("tenant_id") {
            return vec![];
        }
        if table == "object" && has("id") {
            vec!["id"]
        } else if has("object_id") {
            vec!["object_id"]
        } else if has("a_id") && has("b_id") {
            vec!["a_id", "b_id"]
        } else {
            vec![]
        }
    }

    /// `DELETE` statements that remove every row of the given objects of a tenant ($1 tenant,
    /// $2 ids), in the order of the kernel's `purge_object`: rows by `object_id`, relations,
    /// assignments to the account, the account's generators with their templates, the `object`
    /// row last.
    pub fn purge_sql(&self) -> Vec<String> {
        let q = crate::q;
        let mut out: Vec<(u8, String)> = vec![];
        for t in self.tables.keys() {
            let cols = self.purge_columns(t);
            if cols.is_empty() || t == "object" {
                continue;
            }
            let cond = cols.iter().map(|c| format!("{} = ANY($2)", q(c))).collect::<Vec<_>>().join(" OR ");
            out.push((0, format!("DELETE FROM {} WHERE tenant_id=$1 AND ({cond})", q(t))));
        }
        if self.has("assignment", "carrier") {
            out.push((1, "DELETE FROM assignment WHERE tenant_id=$1 AND carrier = ANY($2)".into()));
        }
        if self.has("generator", "owner") && self.has("generator", "identity") {
            let gens = "SELECT id FROM generator WHERE tenant_id=$1 AND (owner = ANY($2) OR identity = ANY($2))";
            if self.has("generator_template", "generator_id") {
                out.push((2, format!("DELETE FROM generator_template WHERE tenant_id=$1 AND generator_id IN ({gens})")));
            }
            out.push((3, "DELETE FROM generator WHERE tenant_id=$1 AND (owner = ANY($2) OR identity = ANY($2))".into()));
        }
        if self.has("object", "id") && self.has("object", "tenant_id") {
            out.push((9, "DELETE FROM object WHERE tenant_id=$1 AND id = ANY($2)".into()));
        }
        out.sort_by_key(|(o, _)| *o);
        out.into_iter().map(|(_, s)| s).collect()
    }

    pub fn has(&self, table: &str, column: &str) -> bool {
        self.tables.get(table).is_some_and(|t| t.columns.iter().any(|c| c == column))
    }

    /// Whether the catalog is the one expected (the stand-in's fixed list).
    pub fn matches(&self, expected: &[(&str, &[&str])]) -> Result<()> {
        let want: BTreeMap<String, Vec<String>> = expected.iter().map(|(t, k)| ((*t).to_string(), k.iter().map(|c| (*c).to_string()).collect())).collect();
        let have: BTreeMap<String, Vec<String>> = self.tables.iter().map(|(t, x)| (t.clone(), x.pk.clone())).collect();
        ensure!(want == have, "catalog differs from the expected tables:\n want {want:?}\n have {have:?}");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cat() -> Catalog {
        let t = |pk: &[&str], cols: &[&str]| Table {
            pk: pk.iter().map(|s| s.to_string()).collect(),
            columns: cols.iter().map(|s| s.to_string()).collect(),
        };
        Catalog {
            tables: BTreeMap::from([
                ("object".to_string(), t(&["tenant_id", "id"], &["tenant_id", "id"])),
                ("text_part".to_string(), t(&["tenant_id", "object_id"], &["tenant_id", "object_id"])),
                ("r_x".to_string(), t(&["tenant_id", "id"], &["tenant_id", "id", "a_id", "b_id"])),
                ("profile".to_string(), t(&["tenant_id", "name"], &["tenant_id", "name"])),
            ]),
        }
    }

    #[test]
    fn purge_follows_the_columns() {
        let s = cat().purge_sql();
        assert_eq!(s.len(), 3);
        assert!(s.last().unwrap().starts_with("DELETE FROM object "), "object last: {s:?}");
        assert!(s.iter().any(|x| x.contains(r#""a_id" = ANY($2) OR "b_id" = ANY($2)"#)));
        assert!(cat().purge_columns("profile").is_empty());
        // the kernel's extra rules, when the tables are there
        let mut c = cat();
        let t = |cols: &[&str]| Table {
            pk: vec!["tenant_id".into(), "id".into()],
            columns: cols.iter().map(|s| s.to_string()).collect(),
        };
        c.tables.insert("assignment".into(), t(&["tenant_id", "id", "carrier"]));
        c.tables.insert("generator".into(), t(&["tenant_id", "id", "owner", "identity"]));
        c.tables.insert("generator_template".into(), t(&["tenant_id", "id", "generator_id"]));
        let s = c.purge_sql();
        let pos = |p: &str| s.iter().position(|x| x.starts_with(p)).unwrap();
        assert!(pos("DELETE FROM generator_template") < pos("DELETE FROM generator WHERE"));
        assert!(pos("DELETE FROM assignment") < pos("DELETE FROM object "));
    }

    #[test]
    fn exempt_tables() {
        assert!(exempt("journal_head") && exempt("wopi_session") && exempt("token") && exempt("filter_event_gone") && !exempt("tenant"));
    }
}
