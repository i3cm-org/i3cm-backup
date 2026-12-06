//! Parallel orders on the stand-in, in the kernel's manner: lock the objects (in id order), take
//! the transaction number, close old versions, write new ones, number the commit per tenant.

use anyhow::{Context, Result};
use rand::{Rng, SeedableRng};
use serde::Serialize;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio_postgres::Client;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct LoadSpec {
    pub tenants: usize,
    pub workers: usize,
    pub orders: usize,
    /// Every n-th order of a worker purges an object (0: never).
    pub purge_every: usize,
    /// Number commits per tenant through `tenant_clock` as the kernel does. Without it only the
    /// journal head serialises the commits of a tenant (tests the journal's own ordering).
    pub clock: bool,
    /// At most this many objects per tenant (0: no limit) and a short lock timeout: orders collide.
    pub hot: usize,
    /// Number of the first tenant (a second load on fresh tenants).
    pub first_tenant: usize,
}

#[derive(Debug, Default, Serialize)]
pub struct LoadReport {
    pub committed: u64,
    pub retried: u64,
    pub purged: u64,
    pub kinds: std::collections::BTreeMap<String, u64>,
}

#[derive(Default)]
struct Counters {
    committed: AtomicU64,
    retried: AtomicU64,
    purged: AtomicU64,
    kinds: std::sync::Mutex<std::collections::BTreeMap<String, u64>>,
}

pub fn tenant_id(i: usize) -> Uuid {
    Uuid::from_u128(0x7e5a_0000_0000_4000_8000_0000_0000_0000 + i as u128)
}

fn room_of(t: Uuid) -> Uuid {
    Uuid::from_u128(t.as_u128() ^ 0x0000_0000_0000_0000_0000_0000_0000_ffff)
}

/// Create the tenants (one transaction each, as `init_tenant` would).
pub async fn init_tenants(c: &mut Client, first: usize, n: usize) -> Result<()> {
    for i in first..first + n {
        let t = tenant_id(i);
        let tx = c.transaction().await?;
        let exists = tx.query_opt("SELECT 1 FROM tenant WHERE id=$1", &[&t]).await?.is_some();
        if !exists {
            tx.execute("INSERT INTO tenant (id, name) VALUES ($1, $2)", &[&t, &format!("tenant-{i}")]).await?;
            tx.execute("INSERT INTO tenant_clock (tenant_id, seq) VALUES ($1, 0) ON CONFLICT DO NOTHING", &[&t]).await?;
        }
        tx.commit().await?;
    }
    Ok(())
}

fn retryable(e: &tokio_postgres::Error) -> bool {
    e.code().is_some_and(|c| ["40P01", "40001", "55P03", "23505"].contains(&c.code()))
}

async fn commit_seq(tx: &tokio_postgres::Transaction<'_>, t: Uuid, txn: Option<i64>) -> Result<(), tokio_postgres::Error> {
    let seq: i64 = tx.query_one("UPDATE tenant_clock SET seq = seq + 1 WHERE tenant_id=$1 RETURNING seq", &[&t]).await?.get(0);
    if let Some(txn) = txn {
        tx.execute("UPDATE txn SET seq=$3 WHERE tenant_id=$1 AND id=$2", &[&t, &txn, &seq]).await?;
    }
    Ok(())
}

/// Close the open version of `table` for the object (if any) with `txn`.
async fn close(tx: &tokio_postgres::Transaction<'_>, table: &str, t: Uuid, o: Uuid, txn: i64) -> Result<u64, tokio_postgres::Error> {
    tx.execute(
        &format!("UPDATE {table} SET valid_to=$3 WHERE tenant_id=$1 AND object_id=$2 AND valid_to IS NULL"),
        &[&t, &o, &txn],
    )
    .await
}

/// One order; returns its kind.
async fn order(c: &mut Client, t: Uuid, purge: bool, spec: &LoadSpec) -> Result<String, tokio_postgres::Error> {
    let mut rng = rand::rngs::StdRng::from_entropy();
    let roll: u32 = rng.gen_range(0..100);
    let tx = c.transaction().await?;
    tx.batch_execute(if spec.hot > 0 {
        "SET LOCAL lock_timeout = '50ms'"
    } else {
        "SET LOCAL lock_timeout = '5s'"
    })
    .await?;
    let existing: Option<Uuid> = tx
        .query_opt("SELECT id FROM object WHERE tenant_id=$1 ORDER BY random() LIMIT 1", &[&t])
        .await?
        .map(|r| r.get(0));
    if purge {
        let Some(o) = existing else {
            tx.commit().await?;
            return Ok("purge-none".into());
        };
        if tx.query_opt("SELECT 1 FROM object WHERE tenant_id=$1 AND id=$2 FOR UPDATE", &[&t, &o]).await?.is_none() {
            tx.commit().await?;
            return Ok("purge-gone".into());
        }
        for table in ["object_state", "t_tasks_task", "content", "text_part"] {
            tx.execute(&format!("DELETE FROM {table} WHERE tenant_id=$1 AND object_id=$2"), &[&t, &o]).await?;
        }
        tx.execute("DELETE FROM r_tasks_task_related WHERE tenant_id=$1 AND (a_id=$2 OR b_id=$2)", &[&t, &o])
            .await?;
        tx.execute("DELETE FROM object WHERE tenant_id=$1 AND id=$2", &[&t, &o]).await?;
        let summary = serde_json::json!({"ids": [o.to_string()]});
        tx.execute(
            "INSERT INTO purge_log (tenant_id, kind, target, summary) VALUES ($1, 'object', $2, $3)",
            &[&t, &o.to_string(), &summary],
        )
        .await?;
        if spec.clock {
            commit_seq(&tx, t, None).await?;
        }
        tx.commit().await?;
        return Ok("purge".into());
    }
    if roll < 8 {
        // module sync: profiles are not versioned (delete and insert, update)
        tx.execute("SELECT pg_advisory_xact_lock(hashtext('sync:' || $1::text))", &[&t.to_string()]).await?;
        let p = format!("tasks:p{}", rng.gen_range(0..3));
        tx.execute(
            "INSERT INTO profile (tenant_id, name, guardian) VALUES ($1, $2, false) ON CONFLICT (tenant_id, name) DO UPDATE SET guardian = NOT profile.guardian",
            &[&t, &p],
        )
        .await?;
        tx.execute("DELETE FROM profile_right WHERE tenant_id=$1 AND profile=$2", &[&t, &p]).await?;
        for i in 0..rng.gen_range(1..4) {
            let arts = vec!["read".to_string(), if rng.gen_bool(0.5) { "write".into() } else { "grant".into() }];
            let cond: Option<String> = rng.gen_bool(0.3).then(|| "@me".into());
            tx.execute(
                "INSERT INTO profile_right (tenant_id, profile, idx, sign, arts, cond) VALUES ($1,$2,$3,'+',$4,$5)",
                &[&t, &p, &i, &arts, &cond],
            )
            .await?;
        }
        if spec.clock {
            commit_seq(&tx, t, None).await?;
        }
        tx.commit().await?;
        return Ok("profile".into());
    }
    if roll < 13 {
        let tok: Option<Uuid> = tx
            .query_opt("SELECT id FROM token WHERE tenant_id=$1 ORDER BY random() LIMIT 1", &[&t])
            .await?
            .map(|r| r.get(0));
        let kind = match tok {
            Some(id) if rng.gen_bool(0.4) => {
                tx.execute("DELETE FROM token WHERE id=$1", &[&id]).await?;
                "token-revoke"
            }
            _ => {
                let hash = hex::encode(rand::random::<[u8; 32]>());
                tx.execute(
                    "INSERT INTO token (hash, id, tenant_id, account, label) VALUES ($1,$2,$3,$4,'bench')",
                    &[&hash, &Uuid::new_v4(), &t, &Uuid::new_v4()],
                )
                .await?;
                "token-issue"
            }
        };
        if spec.clock {
            commit_seq(&tx, t, None).await?;
        }
        tx.commit().await?;
        return Ok(kind.into());
    }
    let count: i64 = if spec.hot > 0 {
        tx.query_one("SELECT count(*) FROM object WHERE tenant_id=$1", &[&t]).await?.get(0)
    } else {
        0
    };
    let new = existing.is_none() || (roll < 30 && (spec.hot == 0 || (count as usize) < spec.hot));
    let (o, other) = if new {
        (Uuid::new_v4(), existing)
    } else {
        let o = existing.expect("checked");
        let other: Option<Uuid> = if roll >= 80 {
            tx.query_opt("SELECT id FROM object WHERE tenant_id=$1 AND id<>$2 ORDER BY random() LIMIT 1", &[&t, &o])
                .await?
                .map(|r| r.get(0))
        } else {
            None
        };
        // lock the objects in id order, then check they are still there
        let mut ids = vec![o];
        ids.extend(other);
        ids.sort();
        let n = tx
            .query("SELECT id FROM object WHERE tenant_id=$1 AND id = ANY($2) ORDER BY id FOR UPDATE", &[&t, &ids])
            .await?
            .len();
        if n < ids.len() {
            tx.commit().await?;
            return Ok("gone".into());
        }
        (o, other)
    };
    // the transaction number after the locks: versions of one object rise in commit order
    let txn: i64 = tx.query_one("SELECT nextval('txn_seq')", &[]).await?.get(0);
    tx.execute("INSERT INTO txn (tenant_id, id) VALUES ($1, $2)", &[&t, &txn]).await?;
    let kind;
    if new {
        tx.execute("INSERT INTO object (tenant_id, id, created_txn) VALUES ($1,$2,$3)", &[&t, &o, &txn]).await?;
        tx.execute(
            "INSERT INTO object_state (tenant_id, object_id, room_id, valid_from) VALUES ($1,$2,$3,$4)",
            &[&t, &o, &room_of(t), &txn],
        )
        .await?;
        tx.execute(
            "INSERT INTO t_tasks_task (tenant_id, object_id, valid_from, title, done) VALUES ($1,$2,$3,'draft',false)",
            &[&t, &o, &txn],
        )
        .await?;
        // a second change of the same row in the same transaction: only the end state counts
        tx.execute(
            "UPDATE t_tasks_task SET title=$4 WHERE tenant_id=$1 AND object_id=$2 AND valid_from=$3",
            &[&t, &o, &txn, &format!("task {txn}")],
        )
        .await?;
        kind = "create";
    } else if roll < 40 {
        close(&tx, "object_state", t, o, txn).await?;
        close(&tx, "t_tasks_task", t, o, txn).await?;
        tx.execute(
            "INSERT INTO object_state (tenant_id, object_id, room_id, deleted_at, valid_from) VALUES ($1,$2,$3,now(),$4)",
            &[&t, &o, &room_of(t), &txn],
        )
        .await?;
        tx.execute(
            "INSERT INTO t_tasks_task (tenant_id, object_id, valid_from, deleted_at, title, done) VALUES ($1,$2,$3,now(),'deleted',true)",
            &[&t, &o, &txn],
        )
        .await?;
        kind = "delete";
    } else if roll < 60 {
        close(&tx, "content", t, o, txn).await?;
        let data: Vec<u8> = (0..rng.gen_range(100..4000)).map(|_| rng.r#gen()).collect();
        let sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&data));
        tx.execute("INSERT INTO blob (sha256, data) VALUES ($1,$2) ON CONFLICT DO NOTHING", &[&sha, &data]).await?;
        tx.execute(
            "INSERT INTO content (tenant_id, object_id, sha256, media_type, size, valid_from) VALUES ($1,$2,$3,'application/octet-stream',$4,$5)",
            &[&t, &o, &sha, &(data.len() as i64), &txn],
        )
        .await?;
        kind = "content";
    } else if roll < 70 {
        tx.execute(
            "UPDATE text_part SET valid_to=$4 WHERE tenant_id=$1 AND object_id=$2 AND text_type=$3 AND valid_to IS NULL",
            &[&t, &o, &"notes", &txn],
        )
        .await?;
        tx.execute(
            "INSERT INTO text_part (tenant_id, object_id, text_type, content, valid_from) VALUES ($1,$2,'notes',$3,$4)",
            &[&t, &o, &format!("note ümlaut \"quoted\" {txn}"), &txn],
        )
        .await?;
        kind = "text";
    } else if roll < 76 {
        // several changes of rows in one transaction: the journal keeps the end states
        // insert then delete: nothing of it remains
        tx.execute(
            "INSERT INTO text_part (tenant_id, object_id, text_type, content, valid_from) VALUES ($1,$2,'scratch','tmp',$3)",
            &[&t, &o, &txn],
        )
        .await?;
        tx.execute(
            "DELETE FROM text_part WHERE tenant_id=$1 AND object_id=$2 AND text_type='scratch' AND valid_from=$3",
            &[&t, &o, &txn],
        )
        .await?;
        // a change undone by a savepoint
        tx.batch_execute("SAVEPOINT s1").await?;
        tx.execute(
            "INSERT INTO text_part (tenant_id, object_id, text_type, content, valid_from) VALUES ($1,$2,'undone','x',$3)",
            &[&t, &o, &txn],
        )
        .await?;
        tx.batch_execute("ROLLBACK TO SAVEPOINT s1").await?;
        // update the open version in place, then close it, then a new version
        tx.execute(
            "UPDATE t_tasks_task SET done = NOT coalesce(done, false) WHERE tenant_id=$1 AND object_id=$2 AND valid_to IS NULL",
            &[&t, &o],
        )
        .await?;
        close(&tx, "t_tasks_task", t, o, txn).await?;
        tx.execute(
            "INSERT INTO t_tasks_task (tenant_id, object_id, valid_from, title, done) VALUES ($1,$2,$3,$4,false)",
            &[&t, &o, &txn, &format!("mixed {txn}")],
        )
        .await?;
        // a key change: the open note moves to another text type (old key goes, new key comes)
        tx.execute(
            "UPDATE text_part SET text_type = CASE text_type WHEN 'notes' THEN 'notes2' ELSE 'notes' END WHERE tenant_id=$1 AND object_id=$2 AND valid_to IS NULL AND text_type IN ('notes','notes2')
             AND NOT EXISTS (SELECT 1 FROM text_part x WHERE x.tenant_id=$1 AND x.object_id=$2 AND x.valid_to IS NULL AND x.text_type IN ('notes','notes2') AND x.text_type <> text_part.text_type)",
            &[&t, &o],
        )
        .await?;
        kind = "mixed";
    } else if let Some(b) = other {
        let open: Option<Uuid> = tx
            .query_opt(
                "SELECT id FROM r_tasks_task_related WHERE tenant_id=$1 AND a_id=$2 AND b_id=$3 AND valid_to IS NULL",
                &[&t, &o, &b],
            )
            .await?
            .map(|r| r.get(0));
        match open {
            Some(id) => {
                tx.execute(
                    "UPDATE r_tasks_task_related SET valid_to=$3 WHERE tenant_id=$1 AND id=$2 AND valid_to IS NULL",
                    &[&t, &id, &txn],
                )
                .await?;
                kind = "unlink";
            }
            None => {
                tx.execute(
                    "INSERT INTO r_tasks_task_related (tenant_id, id, a_id, b_id, rank, valid_from) VALUES ($1,$2,$3,$4,0,$5)",
                    &[&t, &Uuid::new_v4(), &o, &b, &txn],
                )
                .await?;
                kind = "link";
            }
        }
    } else {
        close(&tx, "t_tasks_task", t, o, txn).await?;
        tx.execute(
            "INSERT INTO t_tasks_task (tenant_id, object_id, valid_from, title, done) VALUES ($1,$2,$3,$4,$5)",
            &[&t, &o, &txn, &format!("task {txn}"), &rng.gen_bool(0.5)],
        )
        .await?;
        kind = "update";
    }
    tx.execute(
        "INSERT INTO txn_audit (tenant_id, txn, seq, action, target) VALUES ($1,$2,0,$3,$4)",
        &[&t, &txn, &kind, &o.to_string()],
    )
    .await?;
    tx.execute("UPDATE object SET last_txn=$3 WHERE tenant_id=$1 AND id=$2", &[&t, &o, &txn]).await?;
    if spec.clock {
        commit_seq(&tx, t, Some(txn)).await?;
    }
    tx.commit().await?;
    Ok(kind.into())
}

pub async fn run(url_file: &std::path::Path, spec: &LoadSpec) -> Result<LoadReport> {
    let mut c = crate::connect(url_file).await?;
    init_tenants(&mut c, spec.first_tenant, spec.tenants).await?;
    let counters = Arc::new(Counters::default());
    let mut handles = vec![];
    for w in 0..spec.workers {
        let counters = counters.clone();
        let spec = spec.clone();
        let url_file = url_file.to_path_buf();
        handles.push(tokio::spawn(async move {
            let mut c = crate::connect(&url_file).await?;
            let mut rng = rand::rngs::StdRng::from_entropy();
            for i in 0..spec.orders {
                // half of the workers share tenant 0: overlapping orders on the same objects
                let f = spec.first_tenant;
                let t = if w % 2 == 0 { tenant_id(f) } else { tenant_id(f + rng.gen_range(0..spec.tenants)) };
                let purge = spec.purge_every > 0 && i % spec.purge_every == spec.purge_every - 1;
                let mut tries = 0;
                loop {
                    match order(&mut c, t, purge, &spec).await {
                        Ok(kind) => {
                            counters.committed.fetch_add(1, Ordering::Relaxed);
                            if kind == "purge" {
                                counters.purged.fetch_add(1, Ordering::Relaxed);
                            }
                            *counters.kinds.lock().unwrap().entry(kind).or_insert(0) += 1;
                            break;
                        }
                        Err(e) if retryable(&e) && tries < 20 => {
                            tries += 1;
                            counters.retried.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) => return Err(anyhow::Error::from(e)).context(format!("worker {w}, order {i}")),
                    }
                }
            }
            Ok::<_, anyhow::Error>(())
        }));
    }
    for h in handles {
        h.await??;
    }
    Ok(LoadReport {
        committed: counters.committed.load(Ordering::Relaxed),
        retried: counters.retried.load(Ordering::Relaxed),
        purged: counters.purged.load(Ordering::Relaxed),
        kinds: counters.kinds.lock().unwrap().clone(),
    })
}
