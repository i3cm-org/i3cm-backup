//! Where the journal comes from.
//!
//! * [`PgSource`]: the kernel's journal tables (role `i3cm_shipper`),
//!   blobs from the file store (`<data dir>/blobs/<aa>/<bb>/<sha256>`, as `i3cm-store/src/files.rs`)
//!   or the table `blob`.
//! * [`DirSource`]: a directory in the exchange format. It stands in for the kernel until
//!   0.12 has the journal, and it is what `fetch` writes, so a round trip can be compared.
//!
//! A source can also make a base cut: the rows of chains at one consistent point,
//! without what was purged. The kernel makes it in PostgreSQL (`journal_base_rows`,
//! `journal_base_refs`, read in one REPEATABLE READ snapshot with `journal_head`); a directory
//! offers the bases that lie in it (`base/<chain>.json`).

use crate::journal::{Base, BaseRow, Entry, Event};
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Head {
    pub chain: String,
    pub seq: i64,
    pub committed_at: DateTime<Utc>,
    #[serde(default)]
    pub closed: bool,
}

/// Entries of a chain the kernel discarded unsent (full journal in the mode "discard"):
/// `from_seq..=to_seq` are gone. A set holding the chain only up to before `to_seq` cannot be
/// continued; the shipper starts a new set from a base.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gap {
    pub chain: String,
    pub from_seq: i64,
    pub to_seq: i64,
    pub at: DateTime<Utc>,
}

/// What a target reports back (`journal_target`, `journal_ack`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct TargetReport {
    pub name: String,
    pub mandatory: bool,
    pub kind: String,
    pub location: String,
    pub avv: String,
    pub heartbeat_at: DateTime<Utc>,
    pub config_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ack {
    pub target: String,
    pub chain: String,
    pub shipped_seq: i64,
    pub complete_seq: i64,
    pub acked_at: DateTime<Utc>,
    pub receipt: String,
}

#[async_trait]
pub trait Source: Send + Sync {
    async fn heads(&self) -> Result<Vec<Head>>;
    /// Entries of `chain` with `seq > after`, at most `limit`, in order.
    async fn read(&self, chain: &str, after: i64, limit: i64) -> Result<Vec<Entry>>;
    async fn blob(&self, sha256: &str) -> Result<Option<Vec<u8>>>;
    async fn report(&self, target: &TargetReport, acks: &[Ack]) -> Result<()>;
    /// Bases of these chains at one consistent cut (chains without entries are left out);
    /// `None` if the source cannot make one.
    async fn base_cut(&self, chains: &[String]) -> Result<Option<Vec<Base>>> {
        let _ = chains;
        Ok(None)
    }
    /// Gaps the kernel recorded (discarded entries).
    async fn gaps(&self) -> Result<Vec<Gap>> {
        Ok(vec![])
    }
}

pub fn blob_path(root: &Path, sha: &str) -> PathBuf {
    root.join("blobs").join(&sha[..2]).join(&sha[2..4]).join(sha)
}

pub fn base_path(root: &Path, chain: &str) -> PathBuf {
    root.join("base").join(format!("{chain}.json"))
}

pub fn entry_path(root: &Path, chain: &str, seq: i64) -> PathBuf {
    root.join("chains").join(chain).join(format!("{seq:020}.json"))
}

/// Write a file through a temporary name, so it appears whole or not at all.
pub fn write_atomic(path: &Path, data: &[u8]) -> Result<()> {
    let dir = path.parent().context("path without parent")?;
    std::fs::create_dir_all(dir)?;
    let tmp = dir.join(format!(".{}.tmp", path.file_name().and_then(|f| f.to_str()).unwrap_or("x")));
    {
        use std::io::Write;
        use std::os::unix::fs::OpenOptionsExt;
        let mut f = std::fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&tmp)?;
        f.write_all(data)?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, path)?;
    if let Ok(d) = std::fs::File::open(dir) {
        let _ = d.sync_all();
    }
    Ok(())
}

pub struct DirSource {
    pub root: PathBuf,
}

impl DirSource {
    pub fn new(root: impl Into<PathBuf>) -> DirSource {
        DirSource { root: root.into() }
    }

    pub fn append(&self, e: &Entry) -> Result<()> {
        anyhow::ensure!(crate::keys::valid_chain(&e.chain), "invalid chain name {:?}", e.chain);
        write_atomic(&entry_path(&self.root, &e.chain, e.seq), &serde_json::to_vec(e)?)
    }

    pub fn put_blob(&self, data: &[u8]) -> Result<String> {
        let sha = crate::journal::sha256_hex(data);
        let p = blob_path(&self.root, &sha);
        // a file already there counts only if it holds what its name says
        if std::fs::read(&p).map(|d| crate::journal::sha256_hex(&d) != sha).unwrap_or(true) {
            write_atomic(&p, data)?;
        }
        Ok(sha)
    }

    /// Record a gap (`gaps.json`), as the kernel does when it discards entries.
    pub fn put_gap(&self, g: &Gap) -> Result<()> {
        let p = self.root.join("gaps.json");
        let mut all: Vec<Gap> = match std::fs::read(&p) {
            Ok(d) => serde_json::from_slice(&d)?,
            Err(_) => vec![],
        };
        all.push(g.clone());
        write_atomic(&p, &serde_json::to_vec_pretty(&all)?)
    }

    pub fn put_base(&self, b: &Base) -> Result<()> {
        anyhow::ensure!(crate::keys::valid_chain(&b.chain), "invalid chain name {:?}", b.chain);
        b.check()?;
        write_atomic(&base_path(&self.root, &b.chain), &serde_json::to_vec(b)?)
    }

    pub fn base(&self, chain: &str) -> Result<Option<Base>> {
        let p = base_path(&self.root, chain);
        match std::fs::read(&p) {
            Ok(d) => {
                let b: Base = serde_json::from_slice(&d).with_context(|| format!("{} is not a base", p.display()))?;
                anyhow::ensure!(b.chain == chain, "{} holds the base of {}", p.display(), b.chain);
                b.check()?;
                Ok(Some(b))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub fn close_chain(&self, chain: &str) -> Result<()> {
        write_atomic(&self.root.join("chains").join(chain).join("CLOSED"), b"")
    }

    fn seqs(&self, chain: &str) -> Result<Vec<i64>> {
        let dir = self.root.join("chains").join(chain);
        let mut out = vec![];
        for f in std::fs::read_dir(&dir).with_context(|| format!("cannot list {}", dir.display()))? {
            let name = f?.file_name().into_string().unwrap_or_default();
            if let Some(n) = name.strip_suffix(".json")
                && !name.starts_with('.')
                && let Ok(s) = n.parse::<i64>()
            {
                out.push(s);
            }
        }
        out.sort();
        Ok(out)
    }

    pub fn load(&self, chain: &str, seq: i64) -> Result<Entry> {
        let p = entry_path(&self.root, chain, seq);
        serde_json::from_slice(&std::fs::read(&p).with_context(|| format!("cannot read {}", p.display()))?).with_context(|| format!("{} is not an entry", p.display()))
    }

    /// Chains with entries or a base.
    pub fn chains(&self) -> Result<Vec<String>> {
        let mut out = std::collections::BTreeSet::new();
        let dir = self.root.join("chains");
        if dir.exists() {
            for f in std::fs::read_dir(&dir)? {
                let f = f?;
                if f.file_type()?.is_dir() {
                    out.insert(f.file_name().into_string().unwrap_or_default());
                }
            }
        }
        let dir = self.root.join("base");
        if dir.exists() {
            for f in std::fs::read_dir(&dir)? {
                let name = f?.file_name().into_string().unwrap_or_default();
                if let Some(c) = name.strip_suffix(".json")
                    && !name.starts_with('.')
                {
                    out.insert(c.to_string());
                }
            }
        }
        Ok(out.into_iter().collect())
    }

    pub fn acks(&self, target: &str) -> Result<Vec<Ack>> {
        let p = self.root.join("acks").join(format!("{target}.json"));
        if !p.exists() {
            return Ok(vec![]);
        }
        Ok(serde_json::from_slice(&std::fs::read(p)?)?)
    }
}

#[async_trait]
impl Source for DirSource {
    async fn heads(&self) -> Result<Vec<Head>> {
        let mut out = vec![];
        for c in self.chains()? {
            // a tenant chain being erased is not handed out until the kernel has blanked it
            if self.root.join("chains").join(&c).join("ERASING").exists() {
                continue;
            }
            let closed = self.root.join("chains").join(&c).join("CLOSED").exists();
            let base = self.base(&c)?;
            let last = if self.root.join("chains").join(&c).exists() { self.seqs(&c)?.last().copied() } else { None };
            match (last, base) {
                (Some(last), b) if b.as_ref().is_none_or(|b| last > b.seq) || b.is_none() => {
                    let e = self.load(&c, last)?;
                    out.push(Head {
                        chain: c,
                        seq: last,
                        committed_at: e.committed_at,
                        closed,
                    });
                }
                (_, Some(b)) => out.push(Head {
                    chain: c,
                    seq: b.seq,
                    committed_at: b.committed_at,
                    closed,
                }),
                _ => {}
            }
        }
        Ok(out)
    }

    async fn read(&self, chain: &str, after: i64, limit: i64) -> Result<Vec<Entry>> {
        if !self.root.join("chains").join(chain).exists() {
            return Ok(vec![]);
        }
        self.seqs(chain)?
            .into_iter()
            .filter(|s| *s > after)
            .take(limit as usize)
            .map(|s| self.load(chain, s))
            .collect()
    }

    async fn blob(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        let p = blob_path(&self.root, sha256);
        match std::fs::read(&p) {
            Ok(d) => Ok(Some(d)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e).with_context(|| format!("cannot read {}", p.display())),
        }
    }

    async fn report(&self, target: &TargetReport, acks: &[Ack]) -> Result<()> {
        write_atomic(&self.root.join("targets").join(format!("{}.json", target.name)), &serde_json::to_vec_pretty(target)?)?;
        let mut all = self.acks(&target.name)?;
        for a in acks {
            all.retain(|x| x.chain != a.chain);
            all.push(a.clone());
        }
        all.sort_by(|a, b| a.chain.cmp(&b.chain));
        write_atomic(&self.root.join("acks").join(format!("{}.json", target.name)), &serde_json::to_vec_pretty(&all)?)
    }

    async fn gaps(&self) -> Result<Vec<Gap>> {
        match std::fs::read(self.root.join("gaps.json")) {
            Ok(d) => Ok(serde_json::from_slice(&d)?),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(vec![]),
            Err(e) => Err(e.into()),
        }
    }

    /// The bases lying in the directory, if there is one for every chain asked for.
    async fn base_cut(&self, chains: &[String]) -> Result<Option<Vec<Base>>> {
        let mut out = vec![];
        for c in chains {
            match self.base(c)? {
                Some(b) => out.push(b),
                None => return Ok(None),
            }
        }
        Ok(Some(out))
    }
}

pub struct PgSource {
    client: tokio_postgres::Client,
    data_dir: Option<PathBuf>,
    url: String,
    /// Whether `journal_head` has the column `erasing` (checked once per connection).
    has_erasing: std::sync::OnceLock<bool>,
}

async fn pg_connect(url: &str) -> Result<tokio_postgres::Client> {
    let (client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.context("connect to the journal database")?;
    tokio::spawn(async move {
        if let Err(e) = conn.await {
            tracing::error!("journal database connection: {e}");
        }
    });
    Ok(client)
}

impl PgSource {
    pub async fn connect(url: &str, data_dir: Option<PathBuf>) -> Result<PgSource> {
        Ok(PgSource {
            client: pg_connect(url).await?,
            data_dir,
            url: url.into(),
            has_erasing: std::sync::OnceLock::new(),
        })
    }

    pub fn client(&self) -> &tokio_postgres::Client {
        &self.client
    }

    /// Whether `journal_head` has the column `erasing` (once per connection, through the search path).
    async fn has_erasing(&self) -> Result<bool> {
        if let Some(b) = self.has_erasing.get() {
            return Ok(*b);
        }
        let b: bool = self
            .client
            .query_one(
                "SELECT EXISTS (SELECT 1 FROM pg_attribute WHERE attrelid = to_regclass('journal_head') AND attname = 'erasing' AND NOT attisdropped)",
                &[],
            )
            .await?
            .get(0);
        Ok(*self.has_erasing.get_or_init(|| b))
    }
}

#[async_trait]
impl Source for PgSource {
    async fn heads(&self) -> Result<Vec<Head>> {
        // `erasing`: a tenant chain whose payloads the kernel is still blanking after
        // erasure kind=tenant is left out until it is done; kernels without the column have none
        let has_erasing = self.has_erasing().await?;
        let sql = if has_erasing {
            "SELECT chain, seq, committed_at, closed FROM journal_head WHERE seq >= 0 AND NOT erasing ORDER BY chain"
        } else {
            "SELECT chain, seq, committed_at, closed FROM journal_head WHERE seq >= 0 ORDER BY chain"
        };
        let rows = self.client.query(sql, &[]).await?;
        Ok(rows
            .iter()
            .map(|r| Head {
                chain: r.get(0),
                seq: r.get(1),
                committed_at: r.get(2),
                closed: r.get(3),
            })
            .collect())
    }

    async fn read(&self, chain: &str, after: i64, limit: i64) -> Result<Vec<Entry>> {
        // also here, not only in heads(): a purge that commits after the heads were read must not
        // let its unblanked entries through
        let sql = if self.has_erasing().await? {
            "SELECT seq, epoch, prev, committed_at, body, hash FROM journal WHERE chain=$1 AND seq>$2 \
             AND NOT EXISTS (SELECT 1 FROM journal_head h WHERE h.chain = $1 AND h.erasing) ORDER BY seq LIMIT $3"
        } else {
            "SELECT seq, epoch, prev, committed_at, body, hash FROM journal WHERE chain=$1 AND seq>$2 ORDER BY seq LIMIT $3"
        };
        let rows = self.client.query(sql, &[&chain, &after, &limit]).await?;
        let mut out: Vec<Entry> = rows
            .iter()
            .map(|r| Entry {
                chain: chain.into(),
                seq: r.get(0),
                epoch: r.get(1),
                prev: r.get(2),
                committed_at: r.get(3),
                body: r.get(4),
                hash: r.get(5),
                events: vec![],
            })
            .collect();
        if let (Some(first), Some(last)) = (out.first().map(|e| e.seq), out.last().map(|e| e.seq)) {
            let ev = self
                .client
                .query(
                    "SELECT seq, nonce, payload, erased FROM journal_event WHERE chain=$1 AND seq BETWEEN $2 AND $3 ORDER BY seq, idx",
                    &[&chain, &first, &last],
                )
                .await?;
            let mut i = 0;
            for r in &ev {
                let seq: i64 = r.get(0);
                while i < out.len() && out[i].seq < seq {
                    i += 1;
                }
                anyhow::ensure!(i < out.len() && out[i].seq == seq, "journal_event of {chain}#{seq} without its journal row");
                out[i].events.push(Event {
                    nonce: r.get(1),
                    payload: r.get(2),
                    erased: r.get(3),
                });
            }
        }
        Ok(out)
    }

    async fn blob(&self, sha256: &str) -> Result<Option<Vec<u8>>> {
        if let Some(dir) = &self.data_dir {
            match std::fs::read(blob_path(dir, sha256)) {
                Ok(d) => return Ok(Some(d)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(self.client.query_opt("SELECT data FROM blob WHERE sha256=$1", &[&sha256]).await?.map(|r| r.get(0)))
    }

    async fn report(&self, t: &TargetReport, acks: &[Ack]) -> Result<()> {
        self.client
            .execute(
                "INSERT INTO journal_target (name, mandatory, kind, location, avv, heartbeat_at, config_hash) VALUES ($1,$2,$3,$4,$5,$6,$7) \
                 ON CONFLICT (name) DO UPDATE SET mandatory=EXCLUDED.mandatory, kind=EXCLUDED.kind, location=EXCLUDED.location, avv=EXCLUDED.avv, heartbeat_at=EXCLUDED.heartbeat_at, config_hash=EXCLUDED.config_hash",
                &[&t.name, &t.mandatory, &t.kind, &t.location, &t.avv, &t.heartbeat_at, &t.config_hash],
            )
            .await?;
        for a in acks {
            self.client
                .execute(
                    "INSERT INTO journal_ack (target, chain, shipped_seq, complete_seq, acked_at, receipt) VALUES ($1,$2,$3,$4,$5,$6) \
                     ON CONFLICT (target, chain) DO UPDATE SET shipped_seq=EXCLUDED.shipped_seq, complete_seq=EXCLUDED.complete_seq, acked_at=EXCLUDED.acked_at, receipt=EXCLUDED.receipt",
                    &[&a.target, &a.chain, &a.shipped_seq, &a.complete_seq, &a.acked_at, &a.receipt],
                )
                .await?;
        }
        Ok(())
    }

    async fn gaps(&self) -> Result<Vec<Gap>> {
        let has: bool = self.client.query_one("SELECT to_regclass('journal_gap') IS NOT NULL", &[]).await?.get(0);
        if !has {
            return Ok(vec![]);
        }
        Ok(self
            .client
            .query("SELECT chain, from_seq, to_seq, at FROM journal_gap ORDER BY at", &[])
            .await?
            .iter()
            .map(|r| Gap {
                chain: r.get(0),
                from_seq: r.get(1),
                to_seq: r.get(2),
                at: r.get(3),
            })
            .collect())
    }

    /// One REPEATABLE READ snapshot on its own connection: heads, rows and contents agree.
    async fn base_cut(&self, chains: &[String]) -> Result<Option<Vec<Base>>> {
        let mut c = pg_connect(&self.url).await?;
        let has: bool = c
            .query_one(
                "SELECT to_regproc('journal_base_rows') IS NOT NULL AND to_regproc('journal_base_refs') IS NOT NULL",
                &[],
            )
            .await?
            .get(0);
        if !has {
            return Ok(None);
        }
        // optional: the kernel's digest of the base rows
        let has_digest: bool = c.query_one("SELECT to_regproc('journal_base_digest') IS NOT NULL", &[]).await?.get(0);
        let tx = c
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let mut out = vec![];
        for ch in chains {
            let Some(h) = tx
                .query_opt("SELECT seq, epoch, hash, committed_at FROM journal_head WHERE chain=$1 AND seq >= 0", &[ch])
                .await?
            else {
                continue;
            };
            let rows = tx
                .query("SELECT tbl, data::text FROM journal_base_rows($1) ORDER BY 1, 2", &[ch])
                .await
                .with_context(|| format!("journal_base_rows({ch})"))?
                .iter()
                .map(|r| BaseRow { table: r.get(0), row: r.get(1) })
                .collect();
            let refs = tx
                .query("SELECT DISTINCT sha256 FROM journal_base_refs($1) WHERE sha256 IS NOT NULL ORDER BY 1", &[ch])
                .await
                .with_context(|| format!("journal_base_refs({ch})"))?
                .iter()
                .map(|r| r.get(0))
                .collect();
            let digest = if has_digest {
                tx.query_one("SELECT journal_base_digest($1)", &[ch])
                    .await
                    .with_context(|| format!("journal_base_digest({ch})"))?
                    .try_get(0)
                    .with_context(|| format!("journal_base_digest({ch}) must return text"))?
            } else {
                None
            };
            let b = Base {
                chain: ch.clone(),
                seq: h.get(0),
                epoch: h.get(1),
                hash: h.get(2),
                committed_at: h.get(3),
                rows,
                refs,
                digest,
            };
            b.check()?;
            out.push(b);
        }
        tx.commit().await?;
        Ok(Some(out))
    }
}
