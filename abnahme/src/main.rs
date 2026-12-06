use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use i3cm_abnahme::*;
use i3cm_shipper::source::{DirSource, PgSource, Source};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "i3cm-abnahme", about = "Acceptance bench for the i3cm backup journal")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Load the schema; without --restore-target also the journal stand-in (triggers).
    Setup {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        restore_target: bool,
    },
    /// Parallel orders.
    Load {
        #[arg(long)]
        db: PathBuf,
        #[arg(long, default_value_t = 3)]
        tenants: usize,
        #[arg(long, default_value_t = 8)]
        workers: usize,
        #[arg(long, default_value_t = 200)]
        orders: usize,
        #[arg(long, default_value_t = 50)]
        purge_every: usize,
        /// Do not number commits through tenant_clock (only the journal head serialises).
        #[arg(long)]
        no_clock: bool,
        /// At most this many objects per tenant, short lock timeout: orders collide.
        #[arg(long, default_value_t = 0)]
        hot: usize,
        #[arg(long, default_value_t = 0)]
        first_tenant: usize,
    },
    /// A consistent cut (journal heads and tables) into a JSON file.
    Snapshot {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// The journal tables into the exchange format (stand-in for `i3cm-server journal export`).
    Export {
        #[arg(long)]
        db: PathBuf,
        #[arg(long)]
        out: PathBuf,
        /// Start every chain from a base cut, entries only after it.
        #[arg(long)]
        base: bool,
    },
    /// Reference restore from an exchange directory into an empty database with the schema.
    Restore {
        #[arg(long)]
        from: PathBuf,
        #[arg(long)]
        db: PathBuf,
        /// Cut at the heads of this snapshot (point in time); default: everything.
        #[arg(long)]
        until: Option<PathBuf>,
        /// Cut by time: every entry committed up to it (RFC 3339).
        #[arg(long, conflicts_with = "until")]
        until_time: Option<chrono::DateTime<chrono::Utc>>,
        #[arg(long)]
        report: Option<PathBuf>,
        /// Only these tenants (id), with the instance chain.
        #[arg(long, value_delimiter = ',')]
        tenant: Vec<String>,
    },
    /// Compare a database (or a snapshot) with a restored database, table by table.
    Compare {
        #[arg(long)]
        expected_db: Option<PathBuf>,
        #[arg(long)]
        expected_snapshot: Option<PathBuf>,
        /// Restore report: rows erased after the cut are removed from the expected state.
        #[arg(long)]
        restore_report: Option<PathBuf>,
        #[arg(long)]
        actual_db: PathBuf,
        /// Compare only these tenants (id).
        #[arg(long, value_delimiter = ',')]
        tenant: Vec<String>,
    },
    /// Append an entry with one kernel fact to a chain of an exchange directory (tests of the
    /// reference restore with facts the stand-in does not write).
    AddFact {
        #[arg(long)]
        dir: PathBuf,
        #[arg(long)]
        chain: String,
        #[arg(long)]
        payload: String,
    },
    /// The tables read from the database must be the stand-in's expected list (and print them).
    CheckCatalog {
        #[arg(long)]
        db: PathBuf,
    },
    /// Check the journal itself: every chain verifies, seq gap-free, one entry per committed
    /// writing transaction (txn.seq numbering), no buffer left.
    CheckJournal {
        #[arg(long)]
        db: PathBuf,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().cmd {
        Cmd::Setup { db, restore_target } => {
            let c = connect(&db).await?;
            c.batch_execute(SCHEMA_SQL).await.context("schema")?;
            if !restore_target {
                c.batch_execute(JOURNAL_SQL).await.context("journal stand-in")?;
            }
            println!("ok");
        }
        Cmd::Load {
            db,
            tenants,
            workers,
            orders,
            purge_every,
            no_clock,
            hot,
            first_tenant,
        } => {
            let rep = load::run(
                &db,
                &load::LoadSpec {
                    tenants,
                    workers,
                    orders,
                    purge_every,
                    clock: !no_clock,
                    hot,
                    first_tenant,
                },
            )
            .await?;
            println!("{}", serde_json::to_string(&rep)?);
        }
        Cmd::Snapshot { db, out } => {
            let mut c = connect(&db).await?;
            let s = snapshot::take(&mut c).await?;
            std::fs::write(&out, serde_json::to_vec(&s)?)?;
            println!("{}", serde_json::json!({"heads": s.heads, "rows": compare::counts(&s)}));
        }
        Cmd::Export { db, out, base } => {
            let url = std::fs::read_to_string(&db)?;
            let pg = PgSource::connect(url.trim(), None).await?;
            let dir = DirSource::new(&out);
            let mut n = 0;
            let heads = pg.heads().await?;
            let mut starts = std::collections::BTreeMap::new();
            if base {
                let chains: Vec<String> = heads.iter().map(|h| h.chain.clone()).collect();
                let mut rows = 0;
                for b in pg.base_cut(&chains).await?.context("no base cut")? {
                    for r in &b.refs {
                        dir.put_blob(&pg.blob(r).await?.with_context(|| format!("content {r} of the base missing"))?)?;
                    }
                    rows += b.rows.len();
                    starts.insert(b.chain.clone(), b.seq);
                    dir.put_base(&b)?;
                }
                eprintln!("{} bases, {rows} rows", starts.len());
            }
            for h in heads {
                let mut after = starts.get(&h.chain).copied().unwrap_or(-1);
                loop {
                    let es = pg.read(&h.chain, after, 500).await?;
                    let Some(l) = es.last().map(|e| e.seq) else { break };
                    for e in &es {
                        dir.append(e)?;
                        for r in e.body()?.refs {
                            if let Some(b) = pg.blob(&r).await? {
                                dir.put_blob(&b)?;
                            }
                        }
                        n += 1;
                    }
                    after = l;
                }
            }
            println!("{n} entries");
        }
        Cmd::Restore {
            from,
            db,
            until,
            until_time,
            report,
            tenant,
        } => {
            let mut c = connect(&db).await?;
            let cut = match (until, until_time) {
                (Some(f), _) => Some(restore::Cut::Seq(serde_json::from_slice::<snapshot::Snapshot>(&std::fs::read(&f)?)?.heads)),
                (None, Some(t)) => Some(restore::Cut::Time(t)),
                (None, None) => None,
            };
            let only: Option<std::collections::BTreeSet<String>> = (!tenant.is_empty()).then(|| tenant.iter().map(|t| format!("t-{t}")).collect());
            let rep = restore::restore(&from, &mut c, cut.as_ref(), only.as_ref()).await?;
            let text = serde_json::to_string_pretty(&rep)?;
            if let Some(r) = report {
                std::fs::write(r, &text)?;
            }
            println!(
                "{}",
                serde_json::json!({"entries": rep.entries, "events": rep.events, "chains": rep.chains, "bases": rep.bases, "base_rows": rep.base_rows, "erased_after_cut": rep.erased_after_cut, "purged_after_cut": rep.purged_after_cut.values().map(|v| v.len()).sum::<usize>(), "tokens_skipped": rep.tokens_skipped})
            );
        }
        Cmd::Compare {
            expected_db,
            expected_snapshot,
            restore_report,
            actual_db,
            tenant,
        } => {
            let mut expected = match (expected_db, expected_snapshot) {
                (Some(d), None) => snapshot::tables(&connect(&d).await?).await?,
                (None, Some(f)) => serde_json::from_slice(&std::fs::read(&f)?)?,
                _ => anyhow::bail!("give exactly one of --expected-db and --expected-snapshot"),
            };
            if let Some(r) = restore_report {
                let v: serde_json::Value = serde_json::from_slice(&std::fs::read(&r)?)?;
                let mut erased: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> = serde_json::from_value(v["purged_after_cut"].clone())?;
                // objects of kernel erasures applied inside the cut are gone as well
                // missing in older reports; present but malformed is an error
                let inside: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> = match v.get("erased_in_cut") {
                    Some(x) => serde_json::from_value(x.clone()).context("erased_in_cut in the restore report")?,
                    None => Default::default(),
                };
                for (c, ids) in inside {
                    erased.entry(c).or_default().extend(ids);
                }
                let cat = catalog::Catalog::read(&connect(&actual_db).await?).await?;
                let n = compare::subtract(&mut expected, &erased, &cat);
                let gone: Vec<String> = match v.get("tenants_erased") {
                    Some(x) => serde_json::from_value(x.clone()).context("tenants_erased in the restore report")?,
                    None => vec![],
                };
                let m = compare::drop_tenants(&mut expected, &gone);
                if m > 0 {
                    eprintln!("{m} rows of tenants erased whole removed from the expected state");
                }
                eprintln!("{n} rows of objects purged after the cut removed from the expected state");
            }
            let mut actual = snapshot::tables(&connect(&actual_db).await?).await?;
            if !tenant.is_empty() {
                let only: std::collections::BTreeSet<String> = tenant.iter().map(|t| format!("t-{t}")).collect();
                compare::only_tenants(&mut expected, &only);
                let before = compare::counts(&actual);
                compare::only_tenants(&mut actual, &only);
                anyhow::ensure!(before == compare::counts(&actual), "the restore holds rows of other tenants");
            }
            let d = compare::diff(&expected, &actual);
            println!("{}", serde_json::json!({"equal": d.is_empty(), "rows": compare::counts(&actual), "diffs": d}));
            if !d.is_empty() {
                std::process::exit(1);
            }
        }
        Cmd::AddFact { dir, chain, payload } => {
            let _: serde_json::Value = serde_json::from_str(&payload).context("payload is not JSON")?;
            let src = DirSource::new(&dir);
            let last = src.read(&chain, -1, i64::MAX).await?.pop();
            let base = src.base(&chain)?;
            // an entry at or below the base is covered by it
            let last = last.filter(|e| base.as_ref().is_none_or(|b| e.seq > b.seq));
            let epoch0 = chain.rsplit_once("-e").filter(|(_, n)| i3cm_shipper::keys::is_epoch(n)).and_then(|(_, n)| n.parse().ok()).unwrap_or(1);
            let (seq, epoch, prev, at) = match (last, base) {
                (Some(e), _) => (e.seq + 1, e.epoch, e.hash, e.committed_at),
                (None, Some(b)) => (b.seq + 1, b.epoch, b.hash, b.committed_at),
                (None, None) => (0, epoch0, i3cm_shipper::journal::GENESIS_PREV.to_string(), chrono::Utc::now() - chrono::Duration::hours(1)),
            };
            let e = i3cm_shipper::journal::build_entry(&chain, seq, epoch, &prev, at + chrono::Duration::milliseconds(1), &[payload.into_bytes()], &[]);
            src.append(&e)?;
            println!("{chain}#{seq}");
        }
        Cmd::CheckCatalog { db } => {
            let cat = catalog::Catalog::read(&connect(&db).await?).await?;
            println!("{}", cat.tables.keys().cloned().collect::<Vec<_>>().join(" "));
            cat.matches(TABLES)?;
        }
        Cmd::CheckJournal { db } => {
            let c = connect(&db).await?;
            let url = std::fs::read_to_string(&db)?;
            let pg = PgSource::connect(url.trim(), None).await?;
            let mut problems = vec![];
            let buf: i64 = c.query_one("SELECT count(*) FROM journal_buf", &[]).await?.get(0);
            if buf != 0 {
                problems.push(format!("{buf} rows left in journal_buf"));
            }
            let mut entries = 0;
            for h in pg.heads().await? {
                let es = pg.read(&h.chain, -1, i64::MAX).await?;
                entries += es.len();
                if let Err(e) = i3cm_shipper::journal::verify_run(&es, -1, i3cm_shipper::journal::GENESIS_PREV) {
                    problems.push(format!("{}: {e:#}", h.chain));
                }
                if es.last().map(|e| e.seq) != Some(h.seq) {
                    problems.push(format!("{}: head {} but last entry {:?}", h.chain, h.seq, es.last().map(|e| e.seq)));
                }
                // every numbered writing transaction (txn.seq) is in exactly one entry
                if let Some(t) = h.chain.strip_prefix("t-") {
                    let tid: uuid::Uuid = t.parse()?;
                    let numbered: i64 = c.query_one("SELECT count(*) FROM txn WHERE tenant_id=$1", &[&tid]).await?.get(0);
                    let mut in_journal = 0i64;
                    let mut ids = std::collections::BTreeSet::new();
                    for e in &es {
                        let b: serde_json::Value = serde_json::from_slice(&e.body)?;
                        for id in b["txn"].as_array().into_iter().flatten().filter_map(|v| v.as_i64()) {
                            in_journal += 1;
                            // a transaction in two entries would be split in the restore
                            if !ids.insert(id) {
                                problems.push(format!("{}: txn {id} in more than one entry", h.chain));
                            }
                        }
                        if b["txn"].as_array().is_some_and(|a| a.len() > 1) {
                            problems.push(format!("{}#{}: several transactions in one entry", h.chain, e.seq));
                        }
                    }
                    // the journal's order is the commit order the kernel numbers (txn.seq)
                    let seqs: std::collections::BTreeMap<i64, i64> = c
                        .query("SELECT id, seq FROM txn WHERE tenant_id=$1 AND seq IS NOT NULL", &[&tid])
                        .await?
                        .iter()
                        .map(|r| (r.get(0), r.get(1)))
                        .collect();
                    let mut last = 0i64;
                    for e in &es {
                        let b: serde_json::Value = serde_json::from_slice(&e.body)?;
                        for id in b["txn"].as_array().into_iter().flatten().filter_map(|v| v.as_i64()) {
                            if let Some(&s) = seqs.get(&id) {
                                if s <= last {
                                    problems.push(format!("{}#{}: txn {id} has commit number {s}, not after {last}", h.chain, e.seq));
                                }
                                last = s;
                            }
                        }
                    }
                    if numbered != in_journal {
                        problems.push(format!("{}: {numbered} numbered transactions, {in_journal} in the journal", h.chain));
                    }
                }
            }
            println!("{}", serde_json::json!({"entries": entries, "problems": problems}));
            if !problems.is_empty() {
                std::process::exit(1);
            }
        }
    }
    Ok(())
}
