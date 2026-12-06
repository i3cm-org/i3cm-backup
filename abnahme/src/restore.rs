//! Reference restore (draft SPEC §6.3, steps 2 to 4) from a directory in the exchange format:
//! facts are written as they are, no logic. A chain with a base starts from its rows;
//! then each entry in one transaction, in seq order, up to a cut per chain. Erasures (entries
//! that write a `purge_log` row) of the whole chain are applied even beyond the cut: a purged
//! object never returns. A tenant filter restores only those tenants.
//!
//! Prepared for the kernel: the tables come from the database
//! ([`crate::catalog`]); the facts of the kernel are read (`genesis` in its three forms,
//! `erasure` with `ids` or `kind=tenant`, `token.*`, and facts of the instance or the journal);
//! the cut is by seq per chain (a snapshot) or by time (`--until-time`). The instance chain
//! (catalogue, packages) is not restored here: the reference restore checks tenant data; it is
//! listed in the report.

use anyhow::{Context, Result, bail, ensure};
use i3cm_shipper::journal::{Entry, GENESIS_PREV, verify_run};
use i3cm_shipper::source::{DirSource, Source};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use tokio_postgres::Client;

#[derive(Debug, Default, Serialize)]
pub struct RestoreReport {
    pub chains: BTreeMap<String, i64>,
    /// Chains started from a base, and its seq.
    pub bases: BTreeMap<String, i64>,
    pub base_rows: u64,
    pub entries: u64,
    pub events: u64,
    pub erased_events: u64,
    pub tokens_skipped: u64,
    /// `closed`/`deleted` facts on rows whose `put` was erased (payload blanked, SPEC §5): skipped.
    pub skipped_after_erasure: u64,
    /// Objects purged after the cut, by tenant: the restore removes every row of them (as
    /// `purge_object` does, by object id, so also rows under keys they had earlier), and the
    /// comparison removes them from a snapshot taken at the cut.
    pub purged_after_cut: BTreeMap<String, BTreeSet<String>>,
    /// Rows the restore removed for objects purged after the cut.
    pub erased_after_cut: u64,
    /// Earlier (or, at a cut, later) epochs of a chain left out: one epoch per lineage is restored.
    pub epochs_skipped: Vec<String>,
    /// Chains of tenants erased whole (`erasure kind=tenant`): not restored (SPEC §5).
    pub tenants_erased: Vec<String>,
    /// Instance chains (catalogue, packages, restore facts): not restored by the reference.
    pub instance_skipped: Vec<String>,
    /// `erasure kind=object` applied inside the cut, and the rows it removed.
    pub erasures_applied: u64,
    pub erasure_rows: u64,
    /// Objects of those erasures, by chain (compare removes them from the expected state).
    pub erased_in_cut: BTreeMap<String, BTreeSet<String>>,
    /// Tokens to issue anew (`token.issued`/`token.revoked`, SPEC §6.5).
    pub tokens_to_reissue: Vec<String>,
    /// Facts with nothing to write, by name.
    pub facts_skipped: BTreeMap<String, u64>,
    pub txn_seq: i64,
}

/// Where the restore stops.
#[derive(Debug, Clone)]
pub enum Cut {
    /// Last seq per chain (a snapshot's heads); chains it does not name are left out.
    Seq(BTreeMap<String, i64>),
    /// Every entry with `committed_at` up to this time.
    Time(chrono::DateTime<chrono::Utc>),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Fact {
    Put {
        table: String,
        key: serde_json::Value,
        row: serde_json::Value,
        raw: String,
    },
    Closed {
        table: String,
        key: serde_json::Value,
        valid_to: i64,
        raw: String,
    },
    Deleted {
        table: String,
        key: serde_json::Value,
        raw: String,
    },
    /// `{"fact":"erasure","kind":"object","ids":[…]}` or `"kind":"tenant"` (SPEC §5).
    Erasure { kind: String, ids: Vec<String> },
    /// `{"fact":"genesis",…}`: rows not in the journal unless `"empty": true` (SPEC §4.3).
    Genesis { needs_base: bool },
    /// `token.issued`/`token.revoked`: never restored, listed to be issued anew.
    Token { id: Option<String> },
    /// Facts of the instance or of the journal itself (`catalog.applied`, `package.installed`,
    /// `restored`, `digest.check`, `journal.gap`, `backup.off`).
    Other { fact: String },
}

impl Fact {
    pub fn parse(payload: &[u8]) -> Result<Fact> {
        // the SQL gets the payload text itself (no detour through f64 for numbers)
        let raw = std::str::from_utf8(payload).context("event is not UTF-8")?.to_string();
        let v: serde_json::Value = serde_json::from_slice(payload).context("event is not JSON")?;
        if let Some(f) = v["fact"].as_str() {
            return Ok(match f {
                "erasure" => Fact::Erasure {
                    kind: v["kind"].as_str().context("erasure without kind")?.to_string(),
                    ids: v["ids"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(String::from)).collect(),
                },
                "genesis" => Fact::Genesis {
                    needs_base: v["empty"] != serde_json::Value::Bool(true) || v.get("from").is_some(),
                },
                "token.issued" | "token.revoked" => Fact::Token {
                    id: v["id"].as_str().or(v["row"]["id"].as_str()).map(String::from),
                },
                other => Fact::Other { fact: other.to_string() },
            });
        }
        let table = v["t"].as_str().context("event without table")?.to_string();
        let key = v["k"].clone();
        ensure!(key.is_object(), "event without key");
        Ok(match v["op"].as_str() {
            Some("put") => Fact::Put {
                table,
                key,
                row: v["row"].clone(),
                raw,
            },
            Some("closed") => Fact::Closed {
                table,
                key,
                valid_to: v["valid_to"].as_i64().context("closed without valid_to")?,
                raw,
            },
            Some("deleted") => Fact::Deleted { table, key, raw },
            other => bail!("unknown event op {other:?}"),
        })
    }
    /// The table a row fact writes; `None` for the other facts.
    pub fn table(&self) -> Option<&str> {
        match self {
            Fact::Put { table, .. } | Fact::Closed { table, .. } | Fact::Deleted { table, .. } => Some(table),
            _ => None,
        }
    }
}

/// `WHERE (k1, k2) = (SELECT k1, k2 FROM jsonb_populate_record(NULL::t, ($n::text::jsonb)->'k'))`;
/// parameter `$n` is the event's payload text.
pub fn key_match(table: &str, pk: &[String], param: usize) -> String {
    let q = crate::q;
    let cols = pk.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    format!("({cols}) = (SELECT {cols} FROM jsonb_populate_record(NULL::{}, (${param}::text::jsonb)->'k'))", q(table))
}

/// Insert or replace a row from the payload text `$1`, with exactly the columns the row carries
/// (`cols`: those of the table present in the row); others keep their defaults.
pub fn put_sql(table: &str, pk: &[String], cols: &[String]) -> String {
    let q = crate::q;
    let list = cols.iter().map(|c| q(c)).collect::<Vec<_>>().join(", ");
    let rest: Vec<&String> = cols.iter().filter(|c| !pk.contains(c)).collect();
    let set = if rest.is_empty() {
        "NOTHING".to_string()
    } else {
        format!(
            "UPDATE SET ({}) = ROW({})",
            rest.iter().map(|c| q(c)).collect::<Vec<_>>().join(", "),
            rest.iter().map(|c| format!("EXCLUDED.{}", q(c))).collect::<Vec<_>>().join(", ")
        )
    };
    format!(
        "INSERT INTO {t} ({list}) SELECT {list} FROM jsonb_populate_record(NULL::{t}, ($1::text::jsonb)->'row') ON CONFLICT ({}) DO {set}",
        pk.iter().map(|c| q(c)).collect::<Vec<_>>().join(", "),
        t = q(table)
    )
}

fn facts(e: &Entry) -> Result<(Vec<Fact>, u64)> {
    let mut out = vec![];
    let mut erased = 0;
    for ev in &e.events {
        match &ev.payload {
            Some(p) => out.push(Fact::parse(p).with_context(|| format!("{}#{}", e.chain, e.seq))?),
            None => erased += 1,
        }
    }
    Ok((out, erased))
}

#[cfg(test)]
fn is_erasure(fs: &[Fact]) -> bool {
    fs.iter().any(|f| matches!(f, Fact::Put { table, .. } if table == "purge_log"))
}

/// Restore into an empty database holding the schema. `cut`: last seq per chain (None: all);
/// `tenants`: only these chains (and `instance`).
pub async fn restore(dir: &std::path::Path, c: &mut Client, cut: Option<&Cut>, tenants: Option<&BTreeSet<String>>) -> Result<RestoreReport> {
    let verify = dir.join("verify.json");
    if verify.exists() {
        let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&verify)?)?;
        ensure!(
            v["ok"] == serde_json::Value::Bool(true),
            "verify.json says the export is not ok: refusing (draft SPEC §13 Nr. 6)"
        );
    }
    let src = DirSource::new(dir);
    let cat = crate::catalog::Catalog::read(&*c).await?;
    let purge_sql = cat.purge_sql();
    let mut cols: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for t in cat.tables.keys() {
        let rs = c
            .query(
                // generated columns and identities GENERATED ALWAYS are never written (SPEC §14 Nr. 7)
                "SELECT column_name::text FROM information_schema.columns WHERE table_name=$1 AND table_schema = current_schema() \
                 AND is_generated = 'NEVER' AND coalesce(identity_generation, '') <> 'ALWAYS' ORDER BY ordinal_position",
                &[t],
            )
            .await?;
        ensure!(!rs.is_empty(), "table {t} missing in the target: load the schema first");
        cols.insert(t.clone(), rs.iter().map(|r| r.get(0)).collect());
        let n: i64 = c.query_one(&format!("SELECT count(*) FROM {}", crate::q(t)), &[]).await?.get(0);
        ensure!(n == 0, "target table {t} is not empty");
    }
    let mut rep = RestoreReport::default();
    let mut max_txn = 0i64;
    // one epoch per lineage (`<chain>-e<n>`): the newest, at a cut the newest the
    // cut names; an older epoch's branch would come back otherwise
    let all = src.chains()?;
    let lineage = |c: &str| -> (String, u64) {
        match c.rsplit_once("-e") {
            Some((name, n)) if i3cm_shipper::keys::is_epoch(n) => (name.to_string(), n.parse().unwrap_or(0)),
            _ => (c.to_string(), 1),
        }
    };
    // when a chain begins: its base, or its first entry
    let mut starts: BTreeMap<String, chrono::DateTime<chrono::Utc>> = BTreeMap::new();
    for c in &all {
        let t = match src.base(c)? {
            Some(b) => Some(b.committed_at),
            None => src.read(c, -1, 1).await?.first().map(|e| e.committed_at),
        };
        if let Some(t) = t {
            starts.insert(c.clone(), t);
        }
    }
    let mut pick: BTreeMap<String, (u64, String)> = BTreeMap::new();
    for c in &all {
        let inside = match cut {
            None => true,
            Some(Cut::Seq(m)) => m.contains_key(c),
            Some(Cut::Time(t)) => starts.get(c).is_some_and(|s| s <= t),
        };
        if !inside {
            continue;
        }
        let (name, e) = lineage(c);
        if pick.get(&name).is_none_or(|(pe, _)| e > *pe) {
            pick.insert(name, (e, c.clone()));
        }
    }
    if let Some(Cut::Time(t)) = cut {
        // a chain that begins after the time is left out; one that begins from a base after it
        // lies in a later set: that is an error, as with the cut by seq
        for c in &all {
            if !pick.contains_key(&lineage(c).0)
                && let Some(b) = src.base(c)?
            {
                bail!("chain {c}: the point in time {t} lies before its base ({}): restore from the set before", b.committed_at);
            }
        }
    }
    let chosen: BTreeSet<String> = pick.into_values().map(|(_, c)| c).collect();
    rep.epochs_skipped = all.iter().filter(|c| !chosen.contains(*c)).cloned().collect();
    for chain in all.into_iter().filter(|c| chosen.contains(c)) {
        if let Some(t) = tenants
            && chain != "instance"
            && !t.iter().any(|x| i3cm_shipper::keys::same_lineage(&chain, x))
        {
            continue;
        }
        // the instance chain carries the catalogue and packages: not the reference's business
        if i3cm_shipper::keys::same_lineage(&chain, i3cm_shipper::keys::INSTANCE_CHAIN) {
            rep.instance_skipped.push(chain.clone());
            continue;
        }
        let base = src.base(&chain)?;
        let (after, prev) = base.as_ref().map_or((-1, GENESIS_PREV.to_string()), |b| (b.seq, b.hash.clone()));
        let entries = src.read(&chain, after, i64::MAX).await?;
        verify_run(&entries, after, &prev).with_context(|| format!("chain {chain}"))?;
        // a tenant erased whole is not restored (SPEC §5)
        let mut erased_whole = false;
        for e in &entries {
            if facts(e)?.0.iter().any(|f| matches!(f, Fact::Erasure { kind, .. } if kind == "tenant")) {
                erased_whole = true;
            }
        }
        if erased_whole {
            rep.tenants_erased.push(chain.clone());
            continue;
        }
        if base.is_none()
            && let Some(e0) = entries.first().filter(|e| e.seq == 0)
            && facts(e0)?.0.iter().any(|f| matches!(f, Fact::Genesis { needs_base: true }))
        {
            bail!("chain {chain} begins with a genesis whose rows are not in the journal: the export needs its base");
        }
        let limit = match cut {
            Some(Cut::Seq(m)) => *m.get(&chain).unwrap_or(&-1),
            Some(Cut::Time(t)) => {
                ensure!(base.as_ref().is_none_or(|b| b.committed_at <= *t), "chain {chain}: the point in time lies before the base of this set: restore from the set before");
                entries.iter().filter(|e| e.committed_at <= *t).map(|e| e.seq).max().unwrap_or(after)
            }
            None => i64::MAX,
        };
        ensure!(
            limit >= after,
            "chain {chain}: the point in time ({limit}) lies before the base of this set ({after}): restore from the set before"
        );
        let mut purged: BTreeSet<String> = BTreeSet::new();
        // keys this restore has written: a closing or deletion of a key never written is allowed
        // only in a chain with erased payloads (its put was erased)
        let chain_has_erased = entries.iter().any(|e| e.events.iter().any(|x| x.erased));
        let mut seen: BTreeSet<(String, String)> = BTreeSet::new();
        if let Some(b) = &base {
            // the base: rows as they are, one transaction (draft SPEC §15)
            let tx = c.transaction().await?;
            for r in &b.rows {
                let pk = cat.pk(&r.table).with_context(|| format!("base of {chain}: unknown table {}", r.table))?;
                let row: serde_json::Value = serde_json::from_str(&r.row).with_context(|| format!("base of {chain}: row of {} is not JSON", r.table))?;
                let present: Vec<String> = cols[r.table.as_str()].iter().filter(|c| row.get(c.as_str()).is_some()).cloned().collect();
                let raw = format!("{{\"row\":{}}}", r.row);
                tx.execute(&put_sql(&r.table, pk, &present), &[&raw])
                    .await
                    .with_context(|| format!("base of {chain}: {}", r.table))?;
                if r.table == "txn" {
                    max_txn = max_txn.max(row["id"].as_i64().unwrap_or(0));
                }
                if let Some(k) = cat.key_text(&r.table, &row) {
                    seen.insert((r.table.clone(), k));
                }
                rep.base_rows += 1;
            }
            tx.commit().await?;
            rep.bases.insert(chain.clone(), b.seq);
            rep.chains.insert(chain.clone(), b.seq);
        }
        for e in &entries {
            let (mut fs, erased) = facts(e)?;
            // within an entry: deletions, then closings, then puts (no secondary unique key can
            // clash; one key appears only once per entry)
            fs.sort_by_key(|f| match f {
                Fact::Erasure { .. } | Fact::Deleted { .. } => 0,
                Fact::Closed { .. } => 1,
                Fact::Put { .. } => 2,
                _ => 3,
            });
            for f in &fs {
                if let Fact::Put { table, row, .. } = f
                    && table == "txn"
                {
                    max_txn = max_txn.max(row["id"].as_i64().unwrap_or(0));
                }
            }
            if e.seq > limit {
                for f in &fs {
                    match f {
                        Fact::Put { table, row, .. } if table == "purge_log" => {
                            for id in row["summary"]["ids"].as_array().into_iter().flatten().filter_map(|v| v.as_str()) {
                                purged.insert(id.to_string());
                            }
                        }
                        Fact::Erasure { kind, ids } if kind == "object" => {
                            // checked and canonical, as inside the cut
                            for i in ids {
                                let u: uuid::Uuid = i.parse().with_context(|| format!("{}#{}: erasure id {i:?} is no uuid", e.chain, e.seq))?;
                                purged.insert(u.to_string());
                            }
                        }
                        _ => {}
                    }
                }
                continue;
            }
            let tx = c.transaction().await?;
            let tenant: Option<uuid::Uuid> = chain.strip_prefix("t-").and_then(|t| t.get(..36)).and_then(|t| t.parse().ok());
            for f in &fs {
                match f {
                    Fact::Erasure { kind, ids } if kind == "object" => {
                        let tenant = tenant.with_context(|| format!("{}#{}: erasure in a chain without a tenant", e.chain, e.seq))?;
                        let ids: Vec<uuid::Uuid> = ids
                            .iter()
                            .map(|i| i.parse().with_context(|| format!("{}#{}: erasure id {i:?} is no uuid", e.chain, e.seq)))
                            .collect::<Result<_>>()?;
                        for sql in &purge_sql {
                            rep.erasure_rows += tx.execute(sql.as_str(), &[&Some(tenant), &ids]).await?;
                        }
                        rep.erasures_applied += 1;
                        rep.erased_in_cut.entry(chain.clone()).or_default().extend(ids.iter().map(|i| i.to_string()));
                        continue;
                    }
                    Fact::Erasure { kind, .. } if kind == "tenant" => continue,
                    Fact::Erasure { kind, .. } => bail!("{}#{}: unknown erasure kind {kind:?}", e.chain, e.seq),
                    Fact::Genesis { .. } => continue,
                    Fact::Token { id } => {
                        rep.tokens_to_reissue.extend(id.clone());
                        continue;
                    }
                    Fact::Other { fact } => {
                        *rep.facts_skipped.entry(fact.clone()).or_default() += 1;
                        continue;
                    }
                    _ => {}
                }
                let table = f.table().expect("row fact");
                if table == "token" {
                    rep.tokens_skipped += 1;
                    continue;
                }
                let pk = cat.pk(table).with_context(|| format!("{}#{}: unknown table {table}", e.chain, e.seq))?;
                match f {
                    Fact::Put { table, row, key, raw } => {
                        let present: Vec<String> = cols[table.as_str()].iter().filter(|c| row.get(c.as_str()).is_some()).cloned().collect();
                        tx.execute(&put_sql(table, pk, &present), &[raw])
                            .await
                            .with_context(|| format!("{}#{} put {table}", e.chain, e.seq))?;
                        seen.insert((table.clone(), crate::canon(key)));
                    }
                    Fact::Closed { table, key, valid_to, raw } => {
                        let n = tx
                            .execute(&format!("UPDATE {} SET valid_to=$1 WHERE {}", crate::q(table), key_match(table, pk, 2)), &[valid_to, raw])
                            .await?;
                        if n == 0 && chain_has_erased && !seen.contains(&(table.clone(), crate::canon(key))) {
                            rep.skipped_after_erasure += 1;
                            continue;
                        }
                        ensure!(n == 1, "{}#{}: closing {table} {key} found {n} rows", e.chain, e.seq);
                    }
                    Fact::Deleted { table, key, raw } => {
                        let n = tx.execute(&format!("DELETE FROM {} WHERE {}", crate::q(table), key_match(table, pk, 1)), &[raw]).await?;
                        if n == 0 && chain_has_erased && !seen.contains(&(table.clone(), crate::canon(key))) {
                            rep.skipped_after_erasure += 1;
                            continue;
                        }
                        ensure!(n == 1, "{}#{}: deleting {table} {key} found {n} rows", e.chain, e.seq);
                        seen.remove(&(table.clone(), crate::canon(key)));
                    }
                    _ => unreachable!("handled above"),
                }
                rep.events += 1;
            }
            tx.commit().await?;
            rep.entries += 1;
            rep.erased_events += erased;
            rep.chains.insert(chain.clone(), e.seq);
        }
        // erasures after the cut take precedence (draft SPEC §5): by object id, like purge_object
        if !purged.is_empty() {
            let ids: Vec<uuid::Uuid> = purged.iter().filter_map(|i| i.parse().ok()).collect();
            let tenant: Option<uuid::Uuid> = chain.strip_prefix("t-").and_then(|t| t.get(..36)).and_then(|t| t.parse().ok());
            for sql in &purge_sql {
                rep.erased_after_cut += c.execute(sql.as_str(), &[&tenant, &ids]).await?;
            }
            rep.purged_after_cut.insert(chain.clone(), purged);
        }
    }
    // sequences: txn_seq to the head of the source (not the cut), serials to what was restored
    let has_txn_seq: bool = c.query_one("SELECT to_regclass('txn_seq') IS NOT NULL", &[]).await?.get(0);
    if max_txn > 0 && has_txn_seq {
        c.execute("SELECT setval('txn_seq', $1)", &[&max_txn]).await?;
    }
    // every serial column of the restored tables to what was restored (never lowered below 1)
    for (t, tab) in &cat.tables {
        for col in &tab.columns {
            let qt = crate::q(t);
            let seq: Option<String> = c.query_one("SELECT pg_get_serial_sequence($1::text, $2::text)", &[&qt, col]).await?.get(0);
            if let Some(seq) = seq {
                c.execute(
                    &format!("SELECT setval($1::text::regclass, coalesce((SELECT max({c}) FROM {qt}), 1), (SELECT max({c}) FROM {qt}) IS NOT NULL)", c = crate::q(col)),
                    &[&seq],
                )
                .await?;
            }
        }
    }
    // the commit counters per tenant (SPEC §6.3 step 4)
    c.batch_execute(
        "INSERT INTO tenant_clock (tenant_id, seq) SELECT t.id, coalesce((SELECT max(seq) FROM txn WHERE tenant_id = t.id), 0) FROM tenant t
         ON CONFLICT (tenant_id) DO UPDATE SET seq = EXCLUDED.seq;",
    )
    .await?;
    rep.txn_seq = max_txn;
    Ok(rep)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sql_shapes() {
        assert_eq!(
            key_match("t", &["a".to_string(), "b".to_string()], 2),
            r#"("a", "b") = (SELECT "a", "b" FROM jsonb_populate_record(NULL::"t", ($2::text::jsonb)->'k'))"#
        );
        let pk = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let s = put_sql("profile", &pk(&["tenant_id", "name"]), &["tenant_id".into(), "name".into(), "guardian".into()]);
        assert!(s.ends_with(r#"ON CONFLICT ("tenant_id", "name") DO UPDATE SET ("guardian") = ROW(EXCLUDED."guardian")"#), "{s}");
        // kernel attribute columns are camelCase: quoted, or PostgreSQL folds them
        assert!(put_sql("t_person", &pk(&["id"]), &["id".into(), "birthDate".into()]).contains(r#""birthDate""#));
        assert!(put_sql("x", &pk(&["a"]), &["a".into()]).ends_with("DO NOTHING"));
    }

    #[test]
    fn facts_parse() {
        let f = Fact::parse(br#"{"op":"closed","t":"object_state","k":{"tenant_id":"x","object_id":"y","valid_from":3},"valid_to":7}"#).unwrap();
        assert!(matches!(f, Fact::Closed { valid_to: 7, .. }));
        assert!(Fact::parse(br#"{"op":"zap","t":"x","k":{}}"#).is_err());
        assert!(Fact::parse(br#"{"op":"put","t":"x"}"#).is_err());
        let fs = vec![Fact::Put {
            table: "purge_log".into(),
            key: serde_json::json!({"id": 1}),
            row: serde_json::json!({}),
            raw: String::new(),
        }];
        assert!(is_erasure(&fs));
    }

    #[test]
    fn kernel_facts_parse() {
        let f = |s: &str| Fact::parse(s.as_bytes()).unwrap();
        assert_eq!(f(r#"{"fact":"erasure","kind":"object","ids":["a","b"],"rows":{"object":2}}"#), Fact::Erasure { kind: "object".into(), ids: vec!["a".into(), "b".into()] });
        assert!(matches!(f(r#"{"fact":"erasure","kind":"tenant","log":{}}"#), Fact::Erasure { kind, .. } if kind == "tenant"));
        assert_eq!(f(r#"{"fact":"genesis","empty":true}"#), Fact::Genesis { needs_base: false });
        assert_eq!(f(r#"{"fact":"genesis","rows":{"object":3},"digest":"x"}"#), Fact::Genesis { needs_base: true });
        assert_eq!(f(r#"{"fact":"genesis","empty":true,"from":{"chain":"t-x","seq":1,"hash":"h"}}"#), Fact::Genesis { needs_base: true });
        assert_eq!(f(r#"{"op":"fact","fact":"token.issued","id":"t1","account":"a"}"#), Fact::Token { id: Some("t1".into()) });
        assert_eq!(f(r#"{"op":"fact","fact":"catalog.applied","hash":"h"}"#), Fact::Other { fact: "catalog.applied".into() });
        assert!(f(r#"{"fact":"digest.check","seq":9}"#).table().is_none());
    }
}
