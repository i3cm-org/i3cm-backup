use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use i3cm_shipper::config::{Config, SourceConfig};
use i3cm_shipper::source::{DirSource, PgSource, Source};
use i3cm_shipper::store::{ObjectStore, S3Store};
use i3cm_shipper::*;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(name = "i3cm-shipper", version, about = "Ships the i3cm backup journal to S3-compatible targets with Object Lock")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Ship continuously to every target of the configuration.
    Run {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
    },
    /// One pass over every target, then exit (non-zero if a target had errors).
    Once {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        /// Act as if this much time had passed (tests of the flush rules), e.g. `2m`.
        #[arg(long)]
        advance: Option<String>,
    },
    /// Copy from one target to a replica (pull out of house); `--loop` keeps going.
    Replicate {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        from: String,
        #[arg(long)]
        to: String,
        #[arg(long = "loop")]
        keep: bool,
    },
    /// Dead man's switch at a target: exit 2 if the newest valid signed head state is too old or missing,
    /// or if invalid head states lie on the target.
    Watch {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
    },
    /// Fetch one set from a target into the exchange format for `i3cm-server restore --from`.
    Fetch {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        /// A holder's age identity file (not needed for a plain set).
        #[arg(long)]
        identities: Option<PathBuf>,
        #[arg(long)]
        out: PathBuf,
        /// The set (default: the newest with a valid head state).
        #[arg(long)]
        set: Option<String>,
        /// Only these chains (name or pseudonym).
        #[arg(long)]
        chain: Vec<String>,
        /// Only these tenants (id), together with the instance chain they need.
        #[arg(long, value_delimiter = ',')]
        tenant: Vec<String>,
    },
    /// Check the chains of a directory in the exchange format.
    VerifyExport { dir: PathBuf },
    /// Create a holder's key (age); prints its recipient for `holders` of a target. Keep the file
    /// away from the instance.
    HolderKeygen {
        #[arg(long)]
        out: PathBuf,
    },
    /// Start a new set on a target: base of every chain without what was purged; the
    /// old set stays until it is retired.
    NewSet {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        /// Switch even if the old set is not complete up to the cut, or cannot be continued.
        #[arg(long)]
        force: bool,
    },
    /// Wrap the current set's data key for another holder (later sets: add it to `holders`).
    HolderAdd {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        #[arg(long)]
        recipient: String,
    },
    /// List the sets on a target.
    Sets {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
    },
    /// Take a set's data key back from the target with a holder's identity (new instance host
    /// that continues the set).
    SetKey {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        #[arg(long)]
        set: String,
        #[arg(long)]
        identities: PathBuf,
    },
    /// Delete a replaced set from a target once its retention has passed (Object Lock refuses
    /// earlier); never the current set.
    RetireSet {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        #[arg(long)]
        set: String,
    },
    /// Stand-in for `i3cm-server journal export`: the journal tables into the exchange format.
    ExportPg {
        #[arg(long)]
        url_file: PathBuf,
        #[arg(long)]
        data_dir: Option<PathBuf>,
        #[arg(long)]
        out: PathBuf,
        /// Also a base cut of every chain (`base/`), entries only after it.
        #[arg(long)]
        base: bool,
    },
    /// Write a probe object under retention, then try to delete that version and to overwrite it:
    /// the target must refuse both. Run it with credentials that may delete, or the delete check
    /// proves nothing (it then fails as inconclusive).
    ProbeLock {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
    },
    /// Create a signing key (head states, acknowledgements); prints the public key.
    SigningKeygen {
        #[arg(long)]
        out: PathBuf,
    },
    /// Create the bucket of a target with Object Lock.
    InitBucket {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
    },
    /// Stand-in for the kernel: create the journal tables in PostgreSQL.
    InitPg {
        #[arg(long)]
        url_file: PathBuf,
        /// Also the base cut functions.
        #[arg(long)]
        base: bool,
    },
    /// Stand-in for the kernel: append entries to chains (directory or PostgreSQL).
    Mock {
        #[arg(long)]
        dir: Option<PathBuf>,
        #[arg(long)]
        pg_url_file: Option<PathBuf>,
        #[arg(long, value_delimiter = ',')]
        tenants: Vec<String>,
        #[arg(long, default_value_t = 20)]
        entries: usize,
        #[arg(long, default_value_t = 5)]
        blob_every: usize,
        #[arg(long, default_value_t = 4096)]
        blob_size: usize,
        /// Close this chain (purged tenant) instead.
        #[arg(long)]
        close: Option<String>,
    },
    /// Print the state of every target.
    Status {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
    },
}

async fn open_source(cfg: &Config) -> Result<Arc<dyn Source>> {
    match cfg.source.as_ref().context("configuration has no [source]")? {
        SourceConfig::Dir { path } => Ok(Arc::new(DirSource::new(path))),
        SourceConfig::Pg { url_file, data_dir } => {
            let url = std::fs::read_to_string(url_file).with_context(|| format!("cannot read {}", url_file.display()))?;
            Ok(Arc::new(PgSource::connect(url.trim(), data_dir.clone()).await?))
        }
    }
}

fn store_of(cfg: &Config, name: &str) -> Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(S3Store::new(&cfg.target(name)?.s3)?))
}

/// The shipper of one target only (locks only that target).
/// A copier from a target to a replica (pull on the replica's host, push in house), with its
/// process lock.
fn replicator(cfg: &Config, from: &str, to: &str, signing_key_file: &std::path::Path) -> Result<(replicate::Replicator, std::fs::File)> {
    let dst_t = cfg.target(to)?;
    std::fs::create_dir_all(&cfg.state_dir)?;
    let state_path = cfg.state_dir.join(format!("replica-{to}.json"));
    let lock_path = cfg.state_dir.join(format!("replica-{to}.lock"));
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path)?;
    lock.try_lock().map_err(|_| anyhow::anyhow!("another process replicates to {to} ({} is locked)", lock_path.display()))?;
    let signer = Arc::new(crypto::SigningKey::read(signing_key_file)?);
    let mut trusted = cfg.trusted_heads_keys.clone();
    if cfg.source.is_some() {
        // pushing from the instance's own configuration: its head states are trusted
        let k = crypto::SigningKey::read(&cfg.signing_key_file).context("the instance's signing key")?;
        anyhow::ensure!(k.public_hex() != signer.public_hex(), "replica {to}: the acknowledgement key must not be the instance's key");
        trusted.push(k.public_hex());
    }
    Ok((
        replicate::Replicator {
            name: to.into(),
            from_name: from.into(),
            src: store_of(cfg, from)?,
            dst: store_of(cfg, to)?,
            policy: dst_t.policy.clone(),
            signer,
            trusted,
            alerts: cfg.alerts.clone(),
            alerter: alerts::Alerter::new(cfg.alerts.webhook.clone()),
            state: replicate::Replicator::load_state(&state_path)?,
            state_path,
        },
        lock,
    ))
}

/// The push replicas of a configuration.
fn pushers(cfg: &Config) -> Result<Vec<(replicate::Replicator, std::fs::File)>> {
    cfg.replicas
        .iter()
        .filter(|r| r.mode == config::ReplicaMode::Push)
        .map(|r| {
            let f = r.signing_key_file.as_deref().expect("checked in Config::load");
            let k = crypto::SigningKey::read(f)?;
            // its acknowledgements must count where they arrive
            anyhow::ensure!(
                cfg.trusted_ack_keys.contains(&k.public_hex()),
                "push replica {}: the public key of {} is not in trusted_ack_keys",
                r.name,
                f.display()
            );
            replicator(cfg, &r.via, &r.name, f)
        })
        .collect()
}

async fn shipper(config: &PathBuf, name: &str) -> Result<ship::Shipper> {
    let cfg = Config::load(config)?;
    let text = std::fs::read_to_string(config)?;
    let t = cfg.target(name)?;
    anyhow::ensure!(!cfg.replicas.iter().any(|r| r.name == name), "{name} is a replica, not a target the shipper writes to");
    let source = open_source(&cfg).await?;
    let keys = Arc::new(keys::Keys::open(&cfg.keys_dir)?);
    let signer = Arc::new(crypto::SigningKey::read(&cfg.signing_key_file)?);
    ship::Shipper::new(t, store_of(&cfg, name)?, source, keys, signer, &cfg, Config::hash(&text))
}

async fn shippers(config: &PathBuf) -> Result<Vec<ship::Shipper>> {
    let cfg = Config::load(config)?;
    let text = std::fs::read_to_string(config)?;
    let source = open_source(&cfg).await?;
    let keys = Arc::new(keys::Keys::open(&cfg.keys_dir)?);
    let signer = Arc::new(crypto::SigningKey::read(&cfg.signing_key_file)?);
    std::fs::create_dir_all(&cfg.state_dir)?;
    cfg.targets
        .iter()
        .filter(|t| !cfg.replicas.iter().any(|r| r.name == t.name))
        .map(|t| ship::Shipper::new(t, store_of(&cfg, &t.name)?, source.clone(), keys.clone(), signer.clone(), &cfg, Config::hash(&text)))
        .collect()
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    match cli.cmd {
        Cmd::Run { config } => {
            let cfg = Config::load(&config)?;
            let mut ships = shippers(&config).await?;
            // each push replica in its own task: a slow off-site store never holds up shipping
            let every = cfg.heads_interval.clamp(std::time::Duration::from_secs(10), std::time::Duration::from_secs(60));
            for (mut r, lock) in pushers(&cfg)? {
                tokio::spawn(async move {
                    let _lock = lock;
                    loop {
                        if let Err(e) = r.round(chrono::Utc::now()).await {
                            tracing::error!(replica = %r.name, "{e:#}");
                        }
                        tokio::time::sleep(every).await;
                    }
                });
            }
            loop {
                for s in &mut ships {
                    if let Err(e) = s.round(chrono::Utc::now()).await {
                        tracing::error!(target = %s.name, "{e:#}");
                    }
                }
                tokio::time::sleep(cfg.poll_interval).await;
            }
        }
        Cmd::Once { config, advance } => {
            let mut now = chrono::Utc::now();
            if let Some(a) = advance {
                now += chrono::Duration::from_std(config::parse_duration(&a)?)?;
            }
            let mut failed = false;
            for s in &mut shippers(&config).await? {
                match s.round(now).await {
                    Ok(r) => {
                        println!(
                            "{}",
                            serde_json::json!({"target": s.name, "set": s.state.set, "new_set": r.new_set, "gap": r.gap, "bases": r.bases, "segments": r.segments, "blobs": r.blobs, "heads": r.heads, "errors": r.errors})
                        );
                        failed |= !r.errors.is_empty();
                    }
                    Err(e) => {
                        println!("{}", serde_json::json!({"target": s.name, "error": format!("{e:#}")}));
                        failed = true;
                    }
                }
            }
            let cfg = Config::load(&config)?;
            for (r, _) in &mut pushers(&cfg)? {
                match r.round(now).await {
                    Ok(rep) => {
                        println!(
                            "{}",
                            serde_json::json!({"push": r.name, "manifests": rep.manifests, "objects": rep.objects, "errors": rep.errors})
                        );
                        failed |= !rep.errors.is_empty();
                    }
                    Err(e) => {
                        println!("{}", serde_json::json!({"push": r.name, "error": format!("{e:#}")}));
                        failed = true;
                    }
                }
            }
            if failed {
                std::process::exit(1);
            }
        }
        Cmd::Replicate { config, from, to, keep } => {
            let cfg = Config::load(&config)?;
            let key = match cfg.replicas.iter().find(|r| r.name == to) {
                Some(r) if r.mode == config::ReplicaMode::Push => {
                    let f = r.signing_key_file.clone().expect("checked");
                    let k = crypto::SigningKey::read(&f)?;
                    anyhow::ensure!(cfg.trusted_ack_keys.contains(&k.public_hex()), "push replica {to}: the public key of {} is not in trusted_ack_keys", f.display());
                    f
                }
                _ => cfg.signing_key_file.clone(),
            };
            let (mut r, _lock) = replicator(&cfg, &from, &to, &key)?;
            loop {
                match r.round(chrono::Utc::now()).await {
                    Ok(rep) => {
                        println!(
                            "{}",
                            serde_json::json!({"replica": to, "manifests": rep.manifests, "objects": rep.objects, "errors": rep.errors})
                        );
                        // a single run reports chain errors in its exit code too
                        if !keep && !rep.errors.is_empty() {
                            std::process::exit(1);
                        }
                    }
                    Err(e) => {
                        tracing::error!("{e:#}");
                        if !keep {
                            std::process::exit(1);
                        }
                    }
                }
                if !keep {
                    break;
                }
                tokio::time::sleep(cfg.poll_interval.max(std::time::Duration::from_secs(10))).await;
            }
        }
        Cmd::Watch { config, target } => {
            let cfg = Config::load(&config)?;
            let store = store_of(&cfg, &target)?;
            let now = chrono::Utc::now();
            let (h, invalid) = match fetch::newest_set(store.clone(), &cfg.trusted_heads_keys, now).await? {
                Some(set) => {
                    let sub = store::Sub::new(store.clone(), layout::set_prefix(&set));
                    replicate::latest_heads(&sub, &set, &cfg.trusted_heads_keys, now).await?
                }
                None => (None, vec![]),
            };
            let mut found: Vec<state::Alert> = replicate::deadman(&target, h.as_ref().map(|x| &x.body), &cfg.alerts, now).into_iter().collect();
            for i in &invalid {
                found.push(alerts::alert("backup.heads_invalid", "alarm", &target, None, now, i.clone()));
            }
            let dead = !found.is_empty();
            // active alerts persist between runs, so raised and cleared are each sent once
            std::fs::create_dir_all(&cfg.state_dir)?;
            let path = cfg.state_dir.join(format!("watch-{target}.json"));
            let mut active: std::collections::BTreeMap<String, state::Alert> = std::fs::read(&path).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default();
            alerts::Alerter::new(cfg.alerts.webhook.clone()).sync(&mut active, &target, found).await;
            source::write_atomic(&path, &serde_json::to_vec_pretty(&active)?)?;
            println!(
                "{}",
                serde_json::json!({"target": target, "heads_at": h.as_ref().map(|x| x.body.at), "dead": dead, "invalid": invalid.len()})
            );
            if dead {
                std::process::exit(2);
            }
        }
        Cmd::Fetch {
            config,
            target,
            identities,
            out,
            set,
            mut chain,
            tenant,
        } => {
            let cfg = Config::load(&config)?;
            let store = store_of(&cfg, &target)?;
            let ids = match identities {
                Some(p) => crypto::read_identities(&p)?,
                None => vec![],
            };
            if out.exists() && std::fs::read_dir(&out)?.next().is_some() {
                bail!("{} is not empty", out.display());
            }
            // a tenant comes with the instance chain it needs (catalogue, module packages), from an
            // instance backup; a tenant backup has none
            for t in &tenant {
                chain.push(format!("t-{t}"));
            }
            let instance_scope = cfg.target(&target)?.scope == config::ScopeKind::Instance;
            if !tenant.is_empty() && instance_scope && !chain.iter().any(|c| c == keys::INSTANCE_CHAIN) {
                chain.push(keys::INSTANCE_CHAIN.into());
            }
            let rep = fetch::fetch(store, &target, &cfg.trusted_heads_keys, &ids, &out, &chain, set.as_deref(), chrono::Utc::now()).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(&serde_json::json!({"ok": rep.ok, "set": rep.set, "encrypted": rep.encrypted, "heads_ok": rep.heads_ok, "heads_invalid": rep.heads_invalid, "chains": rep.chains})).unwrap_or_default()
            );
            if !rep.ok {
                std::process::exit(1);
            }
        }
        Cmd::VerifyExport { dir } => {
            let src = DirSource::new(&dir);
            let mut ok = true;
            for c in src.chains()? {
                let base = src.base(&c)?;
                let (after, prev) = base.as_ref().map_or((-1, journal::GENESIS_PREV.to_string()), |b| (b.seq, b.hash.clone()));
                if let Some(b) = &base {
                    for r in &b.refs {
                        if src.blob(r).await?.is_none() {
                            ok = false;
                            println!("{c} base: content {r} missing");
                        }
                    }
                }
                let es = src.read(&c, after, i64::MAX).await?;
                match journal::verify_run(&es, after, &prev) {
                    Ok(h) => println!("{c}: base {after}, {} entries, head {h}", es.len()),
                    Err(e) => {
                        ok = false;
                        println!("{c}: {e:#}");
                    }
                }
                for e in &es {
                    for r in e.body()?.refs {
                        if src.blob(&r).await?.is_none() && !e.events.iter().any(|x| x.erased) {
                            ok = false;
                            println!("{c}#{}: content {r} missing", e.seq);
                        }
                    }
                }
            }
            if !ok {
                std::process::exit(1);
            }
        }
        Cmd::HolderKeygen { out } => {
            let id = crypto::Identity::generate();
            crypto::write_secret(&out, format!("# i3cm backup holder key, keep away from the instance\n{}\n", crypto::identity_string(&id)).as_bytes())?;
            println!("{}", id.to_public());
        }
        Cmd::NewSet { config, target, force } => {
            let mut s = shipper(&config, &target).await?;
            let r = s.new_set(chrono::Utc::now(), force).await?;
            println!(
                "{}",
                serde_json::json!({"target": target, "set": r.new_set, "bases": r.bases, "segments": r.segments, "errors": r.errors})
            );
            if !r.errors.is_empty() {
                std::process::exit(1);
            }
        }
        Cmd::HolderAdd { config, target, recipient } => {
            let mut s = shipper(&config, &target).await?;
            let id = s.add_holder(&crypto::parse_recipient(&recipient)?, chrono::Utc::now()).await?;
            println!("{}", serde_json::json!({"target": target, "set": s.state.set, "holder": id}));
        }
        Cmd::Sets { config, target } => {
            let cfg = Config::load(&config)?;
            let mut trusted = cfg.trusted_heads_keys.clone();
            if let Ok(k) = crypto::SigningKey::read(&cfg.signing_key_file) {
                trusted.push(k.public_hex());
            }
            let info = sets::info(store_of(&cfg, &target)?, &trusted, chrono::Utc::now()).await?;
            println!("{}", serde_json::to_string_pretty(&info)?);
        }
        Cmd::SetKey {
            config,
            target,
            set,
            identities,
        } => {
            let cfg = Config::load(&config)?;
            let root = store_of(&cfg, &target)?;
            let mut trusted = cfg.trusted_heads_keys.clone();
            if let Ok(k) = crypto::SigningKey::read(&cfg.signing_key_file) {
                trusted.push(k.public_hex());
            }
            let d = sets::descriptor(&*root, &set, &trusted).await?.with_context(|| format!("set {set} has no descriptor"))?;
            anyhow::ensure!(d.target == target, "set {set} belongs to target {}", d.target);
            let k = if d.encrypted {
                sets::reader(&*root, &d, &crypto::read_identities(&identities)?).await?
            } else {
                bail!("set {set} is plain: its key cannot be taken back from the target; start a new set")
            };
            keys::Keys::open(&cfg.keys_dir)?.save(&target, &k)?;
            println!("key of set {set} kept in {}", cfg.keys_dir.display());
        }
        Cmd::RetireSet { config, target, set } => {
            let cfg = Config::load(&config)?;
            let st = state::StateFile::new(&cfg.state_dir, &target).load()?;
            anyhow::ensure!(st.set.as_deref() != Some(set.as_str()), "set {set} is the current set of {target}");
            let root = store_of(&cfg, &target)?;
            let mut trusted = cfg.trusted_heads_keys.clone();
            if let Ok(k) = crypto::SigningKey::read(&cfg.signing_key_file) {
                trusted.push(k.public_hex());
            }
            // only a set a newer one replaced: a valid set with a head state names it as predecessor
            let succ = sets::successor(root.clone(), &set, &trusted, chrono::Utc::now()).await?;
            anyhow::ensure!(succ.is_some(), "set {set} was not replaced: no valid set with a head state names it as predecessor");
            let r = sets::retire(&*root, &set).await?;
            if r.refused == 0 {
                let _ = keys::Keys::open(&cfg.keys_dir)?.remove(&target, &set);
                let mut st = st;
                for o in st.old_sets.iter_mut().filter(|o| o.set == set) {
                    o.retired = true;
                }
                std::fs::create_dir_all(&cfg.state_dir)?;
                state::StateFile::new(&cfg.state_dir, &target).save(&st)?;
            }
            println!("{}", serde_json::json!({"target": target, "set": set, "successor": succ, "deleted": r.deleted, "refused": r.refused, "first_refusal": r.first_refusal}));
            if r.refused > 0 {
                std::process::exit(1);
            }
        }
        Cmd::ExportPg { url_file, data_dir, out, base } => {
            let pg = PgSource::connect(std::fs::read_to_string(&url_file)?.trim(), data_dir).await?;
            let dir = DirSource::new(&out);
            let mut n = 0;
            let heads = pg.heads().await?;
            let mut starts = std::collections::BTreeMap::new();
            if base {
                let chains: Vec<String> = heads.iter().map(|h| h.chain.clone()).collect();
                for b in pg.base_cut(&chains).await?.context("the database makes no base cut")? {
                    for r in &b.refs {
                        dir.put_blob(&pg.blob(r).await?.with_context(|| format!("content {r} of the base missing"))?)?;
                    }
                    starts.insert(b.chain.clone(), b.seq);
                    dir.put_base(&b)?;
                }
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
                if h.closed {
                    dir.close_chain(&h.chain)?;
                }
            }
            println!("{n} entries");
        }
        Cmd::ProbeLock { config, target } => {
            let cfg = Config::load(&config)?;
            let t = cfg.target(&target)?;
            let store = store_of(&cfg, &target)?;
            let now = chrono::Utc::now();
            let key = format!("probe/{}.txt", now.format("%Y%m%dT%H%M%S%.6fZ"));
            let lock = t.policy.retain_until(now).context("target has no retention configured")?;
            let r = store.put(&key, b"i3cm-shipper lock probe".to_vec(), Some(lock)).await?;
            let meta = store.head(&key).await?.context("probe not found after writing")?;
            let version = r.version_id.context("target returned no version id (bucket not versioned)")?;
            let refused = match store.delete_version(&key, &version).await {
                Ok(()) => false,
                Err(e) if e.to_string().contains("AccessDenied") => {
                    bail!("delete refused for lack of permission, not by the lock: run probe-lock with credentials that may delete")
                }
                Err(_) => true,
            };
            // put only new: a second, different object under the same name must be refused
            let no_overwrite = store.put(&key, b"i3cm-shipper lock probe, overwritten".to_vec(), None).await.is_err();
            println!(
                "{}",
                serde_json::json!({"target": target, "key": key, "version": version, "retain_until": meta.retain_until, "delete_refused": refused, "overwrite_refused": no_overwrite})
            );
            if meta.retain_until.is_none() || !refused || !no_overwrite {
                std::process::exit(1);
            }
        }
        Cmd::SigningKeygen { out } => {
            let k = crypto::SigningKey::generate();
            crypto::write_secret(&out, hex::encode(k.key.to_bytes()).as_bytes())?;
            println!("{}", k.public_hex());
        }
        Cmd::InitBucket { config, target } => {
            let cfg = Config::load(&config)?;
            let s = S3Store::new(&cfg.target(&target)?.s3)?;
            s.create_bucket_with_lock().await?;
            if !s.lock_enabled().await? {
                bail!("bucket created, but Object Lock is not enabled");
            }
            println!("bucket of {target} created with Object Lock");
        }
        Cmd::InitPg { url_file, base } => {
            let url = std::fs::read_to_string(&url_file)?;
            let pg = PgSource::connect(url.trim(), None).await?;
            pg.client().batch_execute(mock::PG_SCHEMA).await?;
            if base {
                pg.client().batch_execute(mock::PG_BASE).await?;
            }
        }
        Cmd::Mock {
            dir,
            pg_url_file,
            tenants,
            entries,
            blob_every,
            blob_size,
            close,
        } => {
            let spec = mock::MockSpec {
                tenants,
                entries,
                blob_every,
                blob_size,
            };
            let (d, pg);
            let sink = match (&dir, &pg_url_file) {
                (Some(p), None) => {
                    d = DirSource::new(p);
                    mock::Sink::Dir(&d)
                }
                (None, Some(f)) => {
                    pg = PgSource::connect(std::fs::read_to_string(f)?.trim(), None).await?;
                    mock::Sink::Pg(pg.client())
                }
                _ => bail!("give exactly one of --dir and --pg-url-file"),
            };
            match close {
                Some(c) => mock::close(&sink, &c).await?,
                None => println!("{} entries", mock::generate(&sink, &spec).await?),
            }
        }
        Cmd::Status { config } => {
            let cfg = Config::load(&config)?;
            for t in &cfg.targets {
                let s = state::StateFile::new(&cfg.state_dir, &t.name).load()?;
                println!("{}", serde_json::to_string_pretty(&serde_json::json!({"target": t.name, "state": s}))?);
            }
        }
    }
    Ok(())
}
