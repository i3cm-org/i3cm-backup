//! Stand-in for the kernel's journal until 0.12 has it: writes chains as `journal_close()` would
//! into a directory in the exchange format or into PostgreSQL tables
//! of the same shape as the kernel's ([`PG_SCHEMA`]).

use crate::journal::{Entry, GENESIS_PREV, build_entry, sha256_hex};
use crate::source::DirSource;
use anyhow::Result;
use chrono::{DateTime, SubsecRound, Utc};
use rand::{Rng, RngCore};
use serde_json::json;

/// Tables of the journal as in the draft (only what the shipper reads and writes).
pub const PG_SCHEMA: &str = r#"
CREATE TABLE IF NOT EXISTS journal_head (chain text PRIMARY KEY, seq bigint NOT NULL, epoch bigint NOT NULL DEFAULT 1, hash text NOT NULL, committed_at timestamptz NOT NULL, closed boolean NOT NULL DEFAULT false);
CREATE TABLE IF NOT EXISTS journal (chain text NOT NULL, seq bigint NOT NULL, epoch bigint NOT NULL, prev text NOT NULL, committed_at timestamptz NOT NULL, body bytea NOT NULL, hash text NOT NULL, bytes bigint NOT NULL, PRIMARY KEY (chain, seq));
CREATE TABLE IF NOT EXISTS journal_event (chain text NOT NULL, seq bigint NOT NULL, idx int NOT NULL, nonce bytea NOT NULL, payload bytea, erased boolean NOT NULL DEFAULT false, PRIMARY KEY (chain, seq, idx));
CREATE TABLE IF NOT EXISTS blob (sha256 text PRIMARY KEY, data bytea NOT NULL);
CREATE TABLE IF NOT EXISTS journal_target (name text PRIMARY KEY, mandatory boolean NOT NULL, kind text NOT NULL, location text NOT NULL, avv text NOT NULL, heartbeat_at timestamptz NOT NULL, cert_expires_at timestamptz, config_hash text NOT NULL);
CREATE TABLE IF NOT EXISTS journal_ack (target text NOT NULL, chain text NOT NULL, shipped_seq bigint NOT NULL, complete_seq bigint NOT NULL, acked_at timestamptz NOT NULL, receipt text NOT NULL, PRIMARY KEY (target, chain));
"#;

/// The base cut functions (`init-pg --base`); without them a source makes no base.
pub const PG_BASE: &str = r#"
-- base cut: the stand-in has no business tables; its "rows" are the chain's position,
-- its contents all the chain ever referred to
CREATE OR REPLACE FUNCTION journal_base_rows(ch text) RETURNS TABLE(tbl text, data jsonb) LANGUAGE sql STABLE AS $$
  SELECT 'mock_state'::text, jsonb_build_object('chain', h.chain, 'seq', h.seq, 'hash', h.hash) FROM journal_head h WHERE h.chain = ch $$;
CREATE OR REPLACE FUNCTION journal_base_refs(ch text) RETURNS TABLE(sha256 text) LANGUAGE sql STABLE AS $$
  SELECT DISTINCT r FROM journal j, jsonb_array_elements_text(convert_from(j.body, 'UTF8')::jsonb -> 'refs') r WHERE j.chain = ch $$;
"#;

pub enum Sink<'a> {
    Dir(&'a DirSource),
    Pg(&'a tokio_postgres::Client),
}

impl Sink<'_> {
    async fn head(&self, chain: &str) -> Result<Option<(i64, String, DateTime<Utc>)>> {
        match self {
            Sink::Dir(d) => {
                let es = crate::source::Source::read(*d, chain, -1, i64::MAX).await.unwrap_or_default();
                Ok(es.last().map(|e| (e.seq, e.hash.clone(), e.committed_at)))
            }
            Sink::Pg(c) => Ok(c
                .query_opt("SELECT seq, hash, committed_at FROM journal_head WHERE chain=$1", &[&chain])
                .await?
                .map(|r| (r.get(0), r.get(1), r.get(2)))),
        }
    }

    async fn append(&self, e: &Entry) -> Result<()> {
        match self {
            Sink::Dir(d) => d.append(e),
            Sink::Pg(c) => {
                c.execute(
                    "INSERT INTO journal (chain, seq, epoch, prev, committed_at, body, hash, bytes) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
                    &[&e.chain, &e.seq, &e.epoch, &e.prev, &e.committed_at, &e.body, &e.hash, &(e.size() as i64)],
                )
                .await?;
                for (i, ev) in e.events.iter().enumerate() {
                    c.execute(
                        "INSERT INTO journal_event (chain, seq, idx, nonce, payload, erased) VALUES ($1,$2,$3,$4,$5,$6)",
                        &[&e.chain, &e.seq, &(i as i32), &ev.nonce, &ev.payload, &ev.erased],
                    )
                    .await?;
                }
                c.execute(
                    "INSERT INTO journal_head (chain, seq, epoch, hash, committed_at) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (chain) DO UPDATE SET seq=EXCLUDED.seq, epoch=EXCLUDED.epoch, hash=EXCLUDED.hash, committed_at=EXCLUDED.committed_at",
                    &[&e.chain, &e.seq, &e.epoch, &e.hash, &e.committed_at],
                )
                .await?;
                Ok(())
            }
        }
    }

    async fn put_blob(&self, data: &[u8]) -> Result<String> {
        match self {
            Sink::Dir(d) => d.put_blob(data),
            Sink::Pg(c) => {
                let sha = sha256_hex(data);
                c.execute("INSERT INTO blob (sha256, data) VALUES ($1,$2) ON CONFLICT DO NOTHING", &[&sha, &data]).await?;
                Ok(sha)
            }
        }
    }

    async fn close(&self, chain: &str) -> Result<()> {
        match self {
            Sink::Dir(d) => d.close_chain(chain),
            Sink::Pg(c) => {
                c.execute("UPDATE journal_head SET closed=true WHERE chain=$1", &[&chain]).await?;
                Ok(())
            }
        }
    }
}

pub struct MockSpec {
    pub tenants: Vec<String>,
    pub entries: usize,
    /// Every n-th entry carries a content (0: none).
    pub blob_every: usize,
    pub blob_size: usize,
}

/// Append to the chains (instance chain first). Returns the number of entries written.
pub async fn generate(sink: &Sink<'_>, spec: &MockSpec) -> Result<usize> {
    let mut n = 0;
    let mut rng = rand::thread_rng();
    let mut chains = vec![crate::keys::INSTANCE_CHAIN.to_string()];
    chains.extend(spec.tenants.iter().map(|t| format!("t-{t}")));
    for chain in chains {
        let (mut seq, mut prev, mut at) = match sink.head(&chain).await? {
            Some((s, h, t)) => (s + 1, h, t),
            None => (0, GENESIS_PREV.to_string(), Utc::now() - chrono::Duration::seconds(spec.entries as i64 + 10)),
        };
        // like journal_close(): the commit time, at least one microsecond after the head (an old
        // chain does not drift into the future)
        let start = Utc::now() - chrono::Duration::milliseconds(spec.entries as i64 + 10);
        if at < start {
            at = start;
        }
        let count = if chain == crate::keys::INSTANCE_CHAIN { 2.min(spec.entries) } else { spec.entries };
        for i in 0..count {
            at += chrono::Duration::microseconds(rng.gen_range(1..1_000));
            let mut refs = vec![];
            let mut payloads = vec![];
            if seq == 0 {
                payloads.push(serde_json::to_vec(&json!({"op": "fact", "fact": "genesis", "empty": true}))?);
            } else if chain == crate::keys::INSTANCE_CHAIN {
                let mut pkg = vec![0u8; spec.blob_size.max(64)];
                rng.fill_bytes(&mut pkg);
                let sha = sink.put_blob(&pkg).await?;
                refs.push(sha.clone());
                payloads.push(serde_json::to_vec(&json!({"op": "put", "t": "module_install", "k": {"name": format!("mod{i}")}, "row": {"name": format!("mod{i}"), "version": "1.0.0", "sha256": sha, "pkg_sha256": sha, "key_id": "unsigned", "bundled": false}}))?);
            } else {
                let obj = uuid_like(&mut rng);
                let tenant = chain.trim_start_matches("t-");
                payloads.push(serde_json::to_vec(&json!({"op": "put", "t": "t_tasks_task", "k": {"tenant_id": tenant, "object_id": obj, "valid_from": 1000 + seq}, "row": {"title": format!("Task {seq}"), "done": false}}))?);
                if seq > 1 {
                    payloads.push(serde_json::to_vec(
                        &json!({"op": "closed", "t": "object_state", "k": {"tenant_id": tenant, "object_id": obj, "valid_from": 999 + seq}, "valid_to": 1000 + seq}),
                    )?);
                }
                if spec.blob_every > 0 && seq % spec.blob_every as i64 == 0 {
                    let mut data = vec![0u8; spec.blob_size];
                    rng.fill_bytes(&mut data);
                    let sha = sink.put_blob(&data).await?;
                    payloads.push(serde_json::to_vec(&json!({"op": "put", "t": "content", "k": {"tenant_id": tenant, "object_id": obj, "valid_from": 1000 + seq}, "row": {"sha256": sha, "media_type": "application/octet-stream", "size": data.len()}}))?);
                    refs.push(sha);
                }
            }
            let e = build_entry(&chain, seq, 1, &prev, at, &payloads, &refs);
            sink.append(&e).await?;
            prev = e.hash.clone();
            at = e.committed_at;
            seq += 1;
            n += 1;
        }
    }
    Ok(n)
}

pub async fn close(sink: &Sink<'_>, chain: &str) -> Result<()> {
    let (seq, prev, at) = sink.head(chain).await?.ok_or_else(|| anyhow::anyhow!("no chain {chain}"))?;
    let e = build_entry(
        chain,
        seq + 1,
        1,
        &prev,
        (at + chrono::Duration::microseconds(1)).max(Utc::now().trunc_subsecs(6)),
        &[serde_json::to_vec(&json!({"op": "fact", "fact": "erasure", "kind": "tenant"}))?],
        &[],
    );
    sink.append(&e).await?;
    sink.close(chain).await
}

fn uuid_like(rng: &mut impl RngCore) -> String {
    let mut b = [0u8; 16];
    rng.fill_bytes(&mut b);
    let h = hex::encode(b);
    format!("{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])
}
