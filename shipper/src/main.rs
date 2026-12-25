use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use i3cm_shipper::config::Config;
use i3cm_shipper::deploy::ConfigSource;
use i3cm_shipper::source::{HttpSource, Source};
use i3cm_shipper::store::{ObjectStore, S3Store};
use i3cm_shipper::*;
use std::path::PathBuf;
use std::sync::Arc;

#[derive(Parser)]
#[command(
    name = "i3cm-shipper",
    version,
    about = "Backup drone of i3cm: ships the kernel's backup routes to S3-compatible targets with Object Lock",
    long_about = "Backup drone of i3cm: ships the kernel's backup routes to S3-compatible targets with Object Lock.\n\n\
                  Without a command it runs like `run`. Started with --token-file and without --config it runs as a \
                  drone in its deployment: configuration from base:DroneConfig, keys from /run/secrets, data in /data."
)]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Cmd>,
    #[command(flatten)]
    run: RunArgs,
}

/// How `run` is started: by hand with `--config`, or as a drone with `--token-file` alone.
#[derive(Args, Clone, Default)]
struct RunArgs {
    /// Configuration file (by hand). Without it the drone takes its configuration from the kernel.
    #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
    config: Option<PathBuf>,
    /// Address of the instance, e.g. `https://erp.example.org`; in the drone `http://kern:8480`.
    #[arg(long, env = "I3CM_SHIPPER_SERVER")]
    server: Option<String>,
    /// File holding the drone account's token; read again at every 401 and every minute.
    #[arg(long, env = "I3CM_SHIPPER_TOKEN_FILE")]
    token_file: Option<PathBuf>,
    /// Allow a plain `http://` address by hand (tests against `mock`). The drone always may: its
    /// way to the kernel is the relay inside its deployment.
    #[arg(long, env = "I3CM_SHIPPER_INSECURE_HTTP")]
    insecure_http: bool,
    /// After a stop signal, the longest the current round may go on (e.g. `20s`): then it is cut
    /// off and the program ends with exit 0 (the state survives that like a crash). Keep it below
    /// the time the deployment waits before it kills the container (30 s).
    #[arg(long, env = "I3CM_SHIPPER_STOP_GRACE", default_value = "20s")]
    stop_grace: String,
    /// The drone's volume.
    #[arg(long, env = "I3CM_SHIPPER_DATA_DIR", default_value = "/data", hide = true)]
    data_dir: PathBuf,
    /// Where the drone finds its secrets (`secret.<name>`).
    #[arg(long, env = "I3CM_SHIPPER_SECRETS_DIR", default_value = "/run/secrets", hide = true)]
    secrets_dir: PathBuf,
}

/// Where the kernel is, and the drone account's token.
#[derive(Args, Clone)]
struct Kernel {
    /// Address of the instance, e.g. `https://erp.example.org`.
    #[arg(long, env = "I3CM_SHIPPER_SERVER")]
    server: String,
    /// File holding the drone account's token; read again at every 401 and every minute.
    #[arg(long, env = "I3CM_SHIPPER_TOKEN_FILE")]
    token_file: PathBuf,
    /// Allow a plain `http://` address: the token then crosses the network unencrypted. For
    /// tests against `mock` only.
    #[arg(long, env = "I3CM_SHIPPER_INSECURE_HTTP")]
    insecure_http: bool,
}

#[derive(Subcommand)]
enum Cmd {
    /// Ship continuously to every target of the configuration (the default command).
    Run(RunArgs),
    /// One round over every target, then exit (non-zero if a target had errors or the kernel's
    /// tenant list could not be read). Prints a line per target; `pending` counts the contents
    /// that still wait.
    Once {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[command(flatten)]
        kernel: Kernel,
        /// Act as if this much time had passed (tests of the flush rules), e.g. `2m`.
        #[arg(long)]
        advance: Option<String>,
    },
    /// Copy from one target to a replica (pull out of house, or push beside the in-house
    /// target); `--loop` keeps going.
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
    /// Dead man's switch at a target: exit 2 if the newest valid signed head state is too old or
    /// missing, or if invalid head states lie on the target.
    Watch {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
    },
    /// Fetch one set from a target into the exchange format for a restore.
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
        /// The set (default: the current one).
        #[arg(long)]
        set: Option<String>,
        /// Only these tenants (id or name); repeatable or comma separated.
        #[arg(long, value_delimiter = ',')]
        tenant: Vec<String>,
        /// The state: the rows up to this seq (one tenant only).
        #[arg(long, conflicts_with = "until_time")]
        until: Option<i64>,
        /// The state per tenant: the largest seq up to which every transaction is no later than
        /// this time (RFC 3339).
        #[arg(long)]
        until_time: Option<chrono::DateTime<chrono::Utc>>,
        /// rows (tenant list and rows, no contents), contents (the contents still pending, into
        /// a directory of phase rows) or all.
        #[arg(long, default_value = "all")]
        phase: fetch::Phase,
    },
    /// Check a directory in the exchange format.
    VerifyExport {
        dir: PathBuf,
        /// A pending content is an error.
        #[arg(long)]
        complete: bool,
    },
    /// Create a holder's key (age); prints its recipient for `holders` of a target. Keep the file
    /// away from the instance.
    HolderKeygen {
        #[arg(long)]
        out: PathBuf,
    },
    /// Begin a new set on a target beside the current one; the drone switches once it has
    /// caught up. Refused while the current set is not complete, unless `--force`.
    NewSet {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[command(flatten)]
        kernel: Kernel,
        #[arg(long)]
        target: String,
        /// Begin even if the current set is not complete, and switch at once. If a set is being
        /// built already, let that one take over now, however little it holds yet.
        #[arg(long)]
        force: bool,
    },
    /// Wrap the current set's data key for another holder (later sets: add it to `holders`).
    HolderAdd {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        /// age recipient (`age1…`).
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
    /// Take a set's data key back from the target with a holder's identity (a new host that
    /// continues the set).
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
    /// earlier); never a running set.
    RetireSet {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: PathBuf,
        #[arg(long)]
        target: String,
        #[arg(long)]
        set: String,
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
    /// Create a signing key (head states, descriptors, acknowledgements); prints the public key.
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
    /// Stand-in for the kernel's backup routes, in memory, for tests without a kernel.
    Mock {
        /// Address to listen on.
        #[arg(long, default_value = "127.0.0.1:8099")]
        listen: String,
        /// File with the token the stand-in accepts.
        #[arg(long)]
        token_file: PathBuf,
        /// Tenants to create (names).
        #[arg(long, value_delimiter = ',')]
        tenants: Vec<String>,
        /// Transactions per tenant at start.
        #[arg(long, default_value_t = 20)]
        txns: usize,
        /// Every n-th transaction carries a content (0: none).
        #[arg(long, default_value_t = 5)]
        content_every: usize,
        #[arg(long, default_value_t = 4096)]
        content_size: usize,
        /// One new transaction per tenant this often (`0s`: none), e.g. `5s`.
        #[arg(long, default_value = "0s")]
        every: String,
    },
    /// Print the state of every target; without --config the drone's, from its volume.
    Status {
        #[arg(long, env = "I3CM_SHIPPER_CONFIG")]
        config: Option<PathBuf>,
        #[arg(long, env = "I3CM_SHIPPER_DATA_DIR", default_value = "/data", hide = true)]
        data_dir: PathBuf,
    },
}

fn store_of(cfg: &Config, name: &str) -> Result<Arc<dyn ObjectStore>> {
    Ok(Arc::new(S3Store::new(&cfg.target(name)?.s3, cfg.ca_pem.as_deref())?))
}

fn drone(cfg: &Config, kernel: &Kernel) -> Result<ship::Drone> {
    Ok(drone_with(cfg, kernel)?.0)
}

fn drone_with(cfg: &Config, kernel: &Kernel) -> Result<(ship::Drone, Arc<HttpSource>)> {
    let http = Arc::new(HttpSource::new(&kernel.server, &kernel.token_file, kernel.insecure_http)?.with_line_max(cfg.buffer_budget / 2));
    let source: Arc<dyn Source> = http.clone();
    Ok((ship::Drone::new(cfg, source, &|name| store_of(cfg, name))?, http))
}

/// How much longer than the grace a round that does not even give way to the cut-off (a step that
/// blocks its thread) may take before the process ends regardless.
const HARD_STOP_AFTER_GRACE: std::time::Duration = std::time::Duration::from_secs(5);

/// A flag raised by `SIGTERM` or `SIGINT`: the drone is PID 1 of its container and ends at the
/// next safe point (between two rounds) with exit 0. A round still running `grace` after the
/// signal is cut off ([`deploy::within_grace`]); should even that not come through, the process
/// ends with exit 0 a few seconds later all the same (the state survives it like a crash).
fn stop_signal(grace: std::time::Duration) -> Result<tokio::sync::watch::Receiver<bool>> {
    use tokio::signal::unix::{SignalKind, signal};
    let (tx, rx) = tokio::sync::watch::channel(false);
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    tokio::spawn(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
        tracing::info!("stop signal: ending after the current step, at most {} s from now", grace.as_secs_f64());
        let _ = tx.send(true);
        std::thread::spawn(move || {
            std::thread::sleep(grace + HARD_STOP_AFTER_GRACE);
            tracing::warn!("the round could not be cut off in time; ending at once (exit 0)");
            std::process::exit(0);
        });
        // the sender stays: a closed channel would end every pause at once
        std::future::pending::<()>().await;
    });
    Ok(rx)
}

/// A pause that ends early when the stop signal comes.
fn sleep_or_stop(stop: &tokio::sync::watch::Receiver<bool>) -> impl FnMut(std::time::Duration) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + use<> {
    let stop = stop.clone();
    move |d| {
        let mut stop = stop.clone();
        Box::pin(async move {
            tokio::select! {
                _ = tokio::time::sleep(d) => {}
                _ = stop.wait_for(|v| *v) => {}
            }
        })
    }
}

/// `run`: by hand with `--config`, else as a drone in its deployment. A stop signal ends it at the
/// next safe point (exit 0); a refused token or account ends the process (exit 4 or 3).
async fn run(a: RunArgs) -> Result<()> {
    let grace = config::parse_duration(&a.stop_grace).context("--stop-grace")?;
    if grace + HARD_STOP_AFTER_GRACE > std::time::Duration::from_secs(30) {
        tracing::warn!(
            "--stop-grace {} s: with the 5 s after it this is above the 30 s a deployment waits before it kills the container; keep it at 25 s or below",
            grace.as_secs_f64()
        );
    }
    let stop = stop_signal(grace)?;
    let stopped = {
        let stop = stop.clone();
        move || *stop.borrow()
    };
    let server = a.server.context("--server is needed (in the drone: http://kern:8480)")?;
    let token_file = a.token_file.context("--token-file is needed")?;
    let Some(config) = a.config else {
        let layout = deploy::Layout {
            data_dir: a.data_dir,
            secrets_dir: a.secrets_dir,
        };
        // plain http only to the relay inside the deployment (or by hand with --insecure-http)
        let source = Arc::new(HttpSource::new(&server, &token_file, a.insecure_http || deploy::plain_http_allowed(&server))?);
        let configs = Box::new(deploy::KernelConfig::new(source.clone(), layout.clone()));
        tracing::info!("running as a drone: configuration from the kernel, data in {}", layout.data_dir.display());
        let mut r = deploy::Runner::new(layout, source, configs, deploy::s3_stores())?;
        let code = deploy::within_grace(deploy::run(&mut r, chrono::Utc::now, sleep_or_stop(&stop), None, &stopped), stop.clone(), grace)
            .await
            .unwrap_or(Some(0));
        // the targets are let go (their locks) before the process ends
        drop(r);
        if let Some(code) = code.filter(|c| *c != 0) {
            std::process::exit(code);
        }
        return Ok(());
    };
    let cfg = match deploy::FileConfig(config).load().await {
        Ok(l) => l.config,
        Err(deploy::ConfigError::Invalid(m)) => bail!("{m}"),
        Err(e) => bail!("{e:?}"),
    };
    let kernel = Kernel {
        server,
        token_file,
        insecure_http: a.insecure_http,
    };
    let (mut d, source) = drone_with(&cfg, &kernel)?;
    let rounds = async {
        loop {
            match ship::run_rounds(&mut d, cfg.poll(), chrono::Utc::now, sleep_or_stop(&stop), None, &stopped).await {
                Err(e) => match source::unauthorized_in(&e) {
                    Some(u) if u.token_refused() => {
                        tracing::error!("{e:#}");
                        if !deploy::wait_for_token(&source, &mut sleep_or_stop(&stop), &stopped).await {
                            if stopped() {
                                return Ok(());
                            }
                            tracing::error!("no new token within 120 s; ending (exit 4)");
                            std::process::exit(deploy::EXIT_TOKEN_REFUSED);
                        }
                    }
                    Some(_) => {
                        tracing::error!("{e:#}; the account is refused, ending (exit 3)");
                        std::process::exit(deploy::EXIT_AUTH_REFUSED);
                    }
                    None => return Err(e),
                },
                Ok(()) => return Ok(()),
            }
        }
    };
    let out = deploy::within_grace(rounds, stop.clone(), grace).await.unwrap_or(Ok(()));
    // the targets are let go (their locks) before the process ends
    drop(d);
    out
}

/// A copier from a target to a replica, with its process lock.
fn replicator(cfg: &Config, from: &str, to: &str, signing_key_file: &std::path::Path) -> Result<(replicate::Replicator, std::fs::File)> {
    anyhow::ensure!(keys::valid_target(to), "invalid replica name {to:?}");
    let signer = Arc::new(crypto::SigningKey::read(signing_key_file)?);
    let state_path = cfg.state_dir.join(format!("replica-{}.json", keys::target_hash(to)));
    std::fs::create_dir_all(&cfg.state_dir)?;
    let lock_path = cfg.state_dir.join(format!("replica-{}.lock", keys::target_hash(to)));
    let lock = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock_path)?;
    lock.try_lock()
        .map_err(|_| anyhow::anyhow!("another process copies to {to} ({} is locked)", lock_path.display()))?;
    let r = replicate::Replicator {
        name: to.into(),
        from_name: from.into(),
        src: store_of(cfg, from)?,
        dst: store_of(cfg, to)?,
        policy: cfg.target(to)?.policy.clone(),
        signer,
        trusted: cfg.trusted_heads_keys.clone(),
        alerts: cfg.alerts.clone(),
        alerter: alerts::Alerter::with_ca(cfg.alerts.webhook.clone(), cfg.ca_pem.as_deref()),
        state: replicate::Replicator::load_state(&state_path)?,
        state_path,
    };
    Ok((r, lock))
}

fn unauthorized(e: &anyhow::Error) -> Option<i32> {
    source::unauthorized_in(e).map(|u| deploy::exit_code(&u))
}

/// Keys trusted for the drone's own head states and descriptors.
fn trusted(cfg: &Config) -> Vec<String> {
    let mut t = cfg.trusted_heads_keys.clone();
    if let Ok(k) = crypto::SigningKey::read(&cfg.signing_key_file) {
        t.push(k.public_hex());
    }
    t
}

fn print_reports(reps: &[ship::RoundReport]) -> bool {
    let mut failed = false;
    for r in reps {
        println!("{}", serde_json::to_string(r).unwrap_or_default());
        failed |= !r.errors.is_empty();
    }
    failed
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .with_writer(std::io::stderr)
        .init();
    let cli = Cli::parse();
    let Some(cmd) = cli.cmd else {
        return run(cli.run).await;
    };
    match cmd {
        Cmd::Run(a) => run(a).await?,
        Cmd::Once { config, kernel, advance } => {
            let cfg = Config::load(&config)?;
            let mut now = chrono::Utc::now();
            if let Some(a) = advance {
                now += chrono::Duration::from_std(config::parse_duration(&a)?)?;
            }
            let mut d = drone(&cfg, &kernel)?;
            match d.round(now).await {
                Ok(reps) => {
                    let failed = print_reports(&reps);
                    if let Some(why) = &d.unread {
                        eprintln!("the kernel's tenant list could not be read, nothing was backed up: {why}");
                    }
                    if failed || d.unread.is_some() {
                        std::process::exit(1);
                    }
                }
                Err(e) if unauthorized(&e).is_some() => {
                    eprintln!("{e:#}");
                    std::process::exit(unauthorized(&e).unwrap_or(deploy::EXIT_TOKEN_REFUSED));
                }
                Err(e) => return Err(e),
            }
        }
        Cmd::Replicate { config, from, to, keep } => {
            let cfg = Config::load(&config)?;
            let key = match cfg.replicas.iter().find(|r| r.name == to) {
                Some(r) if r.mode == config::ReplicaMode::Push => {
                    let f = r.signing_key_file.clone().context("a push replica needs signing_key_file in the copier's configuration")?;
                    let k = crypto::SigningKey::read(&f)?;
                    anyhow::ensure!(
                        cfg.trusted_ack_keys.contains(&k.public_hex()),
                        "push replica {to}: the public key of {} is not in trusted_ack_keys",
                        f.display()
                    );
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
                tokio::time::sleep(cfg.poll().max(std::time::Duration::from_secs(10))).await;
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
            let path = cfg.state_dir.join(format!("watch-{}.json", keys::target_hash(&target)));
            let mut active: std::collections::BTreeMap<String, state::Alert> = std::fs::read(&path).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default();
            let opath = cfg.state_dir.join(format!("watch-{}.outbox.json", keys::target_hash(&target)));
            let mut outbox: Vec<alerts::Queued> = std::fs::read(&opath).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default();
            alerts::Alerter::with_ca(cfg.alerts.webhook.clone(), cfg.ca_pem.as_deref())
                .sync(&mut active, &target, found, &mut outbox, now)
                .await;
            state::write_atomic(&path, &serde_json::to_vec_pretty(&active)?)?;
            state::write_atomic(&opath, &serde_json::to_vec(&outbox)?)?;
            println!(
                "{}",
                serde_json::json!({"target": target, "heads_at": h.as_ref().map(|x| x.body.at), "sealed": h.as_ref().map(|x| x.body.sealed), "dead": dead, "invalid": invalid.len()})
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
            tenant,
            until,
            until_time,
            phase,
        } => {
            let cfg = Config::load(&config)?;
            let store = store_of(&cfg, &target)?;
            let ids = match identities {
                Some(p) => crypto::read_identities(&p)?,
                None => vec![],
            };
            if phase != fetch::Phase::Contents && out.exists() && std::fs::read_dir(&out)?.next().is_some() {
                if out.join("export.json").exists() {
                    bail!("{} holds a finished fetch: use a new directory, or --phase contents to go on", out.display());
                }
                bail!("{} holds an unfinished fetch (no export.json): delete the directory and run again", out.display());
            }
            let mut r = fetch::Request::new(&target, &cfg.trusted_heads_keys, &ids, &out, chrono::Utc::now());
            r.instance = Some(cfg.instance.clone());
            // a replica's descriptors name the targets it is filled from
            let mut at = target.clone();
            while let Some(rp) = cfg.replicas.iter().find(|x| x.name == at) {
                if r.via.contains(&rp.via) || rp.via == target {
                    break;
                }
                r.via.push(rp.via.clone());
                at = rp.via.clone();
            }
            r.tenants = tenant;
            r.set = set;
            r.phase = phase;
            r.until = until.map(fetch::Until::Seq).or(until_time.map(fetch::Until::Time));
            let rep = fetch::run(store, &r).await?;
            println!(
                "{}",
                // counts only: object ids and problems are in shipper/verify.json and contents.ndjson
                serde_json::to_string_pretty(&serde_json::json!({
                    "ok": rep.ok, "set": rep.set, "encrypted": rep.encrypted, "heads_ok": rep.heads_ok,
                    "heads_invalid": rep.heads_invalid.len(), "findings": rep.findings, "left_out": rep.left_out.len(),
                    "chains": rep.chains.iter().map(|c| serde_json::json!({
                        "tenant": c.tenant, "head_seq": c.head_seq, "verified_to": c.verified_to, "state": c.fetched_to,
                        "later": c.later.len(), "pending": c.pending_count, "waived": c.waived_count, "skipped": c.skipped_count,
                        "problems": c.problems.len() + c.content_problems.len(), "complete": c.complete,
                    })).collect::<Vec<_>>(),
                    "report": out.join("shipper/verify.json"),
                }))
                .unwrap_or_default()
            );
            if !rep.ok {
                std::process::exit(1);
            }
        }
        Cmd::VerifyExport { dir, complete } => {
            let check = fetch::check_export(&dir, complete)?;
            for w in &check.warnings {
                eprintln!("warning: {w}");
            }
            let problems = check.problems;
            for p in &problems {
                println!("{p}");
            }
            if !problems.is_empty() {
                std::process::exit(1);
            }
            println!("ok");
        }
        Cmd::HolderKeygen { out } => {
            let id = crypto::Identity::generate();
            crypto::write_secret(
                &out,
                format!("# i3cm backup holder key, keep away from the instance\n{}\n", crypto::identity_string(&id)).as_bytes(),
            )?;
            println!("{}", id.to_public());
        }
        Cmd::NewSet { config, kernel, target, force } => {
            let cfg = Config::load(&config)?;
            let mut d = drone(&cfg, &kernel)?;
            let now = chrono::Utc::now();
            d.plan_new_set(&target, force, now).await?;
            let reps = d.round(now).await?;
            if print_reports(&reps) {
                std::process::exit(1);
            }
        }
        Cmd::HolderAdd { config, target, recipient } => {
            let cfg = Config::load(&config)?;
            let t = cfg.target(&target)?;
            let keys = Arc::new(keys::Keys::open(&cfg.keys_dir)?);
            let signer = Arc::new(crypto::SigningKey::read(&cfg.signing_key_file)?);
            let mut s = ship::Shipper::new(&cfg, t, store_of(&cfg, &target)?, keys, signer)?;
            let id = s.add_holder(&crypto::parse_recipient(&recipient)?, chrono::Utc::now()).await?;
            println!("{}", serde_json::json!({"target": target, "set": s.state.set(), "holder": id}));
        }
        Cmd::Sets { config, target } => {
            let cfg = Config::load(&config)?;
            let info = sets::info(store_of(&cfg, &target)?, &trusted(&cfg), chrono::Utc::now()).await?;
            println!("{}", serde_json::to_string_pretty(&info)?);
        }
        Cmd::SetKey { config, target, set, identities } => {
            let cfg = Config::load(&config)?;
            let root = store_of(&cfg, &target)?;
            let d = sets::descriptor(&*root, &set, &trusted(&cfg))
                .await?
                .with_context(|| format!("set {set} has no descriptor"))?;
            anyhow::ensure!(d.target == target, "set {set} belongs to target {}", d.target);
            anyhow::ensure!(d.encrypted, "set {set} is plain: its key cannot be taken back from the target; start a new set");
            let k = sets::reader(&*root, &d, &crypto::read_identities(&identities)?).await?;
            keys::Keys::open(&cfg.keys_dir)?.save(&target, &k)?;
            println!("key of set {set} kept in {}", cfg.keys_dir.display());
        }
        Cmd::RetireSet { config, target, set } => {
            let cfg = Config::load(&config)?;
            let st = state::StateFile::new(&cfg.state_dir, &target).load()?;
            let root = store_of(&cfg, &target)?;
            let r = sets::retire_replaced(root, &set, &trusted(&cfg), &st, chrono::Utc::now()).await?;
            if r.refused == 0 && r.deleted > 0 {
                let _ = keys::Keys::open(&cfg.keys_dir)?.remove(&target, &set);
                // a drone running on this volume writes the state itself
                if cfg.state_dir.is_dir()
                    && let Ok(_lock) = state::lock_target(&cfg.state_dir, &target)
                {
                    let mut st = state::StateFile::new(&cfg.state_dir, &target).load()?;
                    for o in st.old_sets.iter_mut().filter(|o| o.set == set) {
                        o.retired = true;
                    }
                    state::StateFile::new(&cfg.state_dir, &target).save(&st)?;
                }
            }
            println!("{}", serde_json::to_string(&r)?);
            if r.refused > 0 {
                std::process::exit(1);
            }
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
            let s = S3Store::new(&cfg.target(&target)?.s3, cfg.ca_pem.as_deref())?;
            s.create_bucket_with_lock().await?;
            if !s.lock_enabled().await? {
                bail!("bucket created, but Object Lock is not enabled");
            }
            println!("bucket of {target} created with Object Lock");
        }
        Cmd::Mock {
            listen,
            token_file,
            tenants,
            txns,
            content_every,
            content_size,
            every,
        } => {
            let token = std::fs::read_to_string(&token_file).with_context(|| format!("cannot read {}", token_file.display()))?;
            let k = mock::MockKernel::new(token.trim());
            let ids = mock::generate(&k, &tenants, txns, content_every, content_size);
            let base = mock::serve(k.clone(), &listen).await?;
            println!("{}", serde_json::json!({"listen": base, "tenants": ids}));
            let every = config::parse_duration(&every)?;
            loop {
                if every.is_zero() {
                    tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
                    continue;
                }
                tokio::time::sleep(every).await;
                for id in &ids {
                    k.put_object(id, "tick", None);
                }
            }
        }
        Cmd::Status { config: None, data_dir } => {
            let layout = deploy::Layout { data_dir, ..Default::default() };
            let f = layout.status_file();
            let mut v: serde_json::Value =
                serde_json::from_slice(&std::fs::read(&f).with_context(|| format!("cannot read {} (no --config given, and no drone ran here)", f.display()))?)?;
            if let Ok(k) = crypto::SigningKey::read(&layout.signing_key()) {
                v["signing_key"] = k.public_hex().into();
            }
            let names: Vec<String> = v["targets"].as_array().into_iter().flatten().filter_map(|t| t.as_str().map(String::from)).collect();
            let mut states = serde_json::Map::new();
            for t in names {
                let s = state::StateFile::new(&layout.state_dir(), &t).load()?;
                states.insert(t, ship::status_view(&s));
            }
            v["state"] = states.into();
            println!("{}", serde_json::to_string_pretty(&v)?);
        }
        Cmd::Status { config: Some(config), .. } => {
            let cfg = Config::load(&config)?;
            let signing_key = crypto::SigningKey::read(&cfg.signing_key_file).ok().map(|k| k.public_hex());
            for t in cfg.shipping_targets() {
                let s = state::StateFile::new(&cfg.state_dir, &t.name).load()?;
                println!(
                    "{}",
                    serde_json::to_string_pretty(&serde_json::json!({
                        "target": t.name,
                        "drone": cfg.drone_name(),
                        "signing_key": signing_key,
                        "profile": cfg.profile,
                        "mode": cfg.mode,
                        "effective": {
                            "poll_interval_s": cfg.poll().as_secs(),
                            "flush_on": format!("{:?}", t.policy.flush.on()).to_lowercase(),
                            "flush_max_bytes": t.policy.flush.max_bytes(),
                            "flush_max_age_s": t.policy.flush.max_age().as_secs(),
                            "binaries_when": format!("{:?}", t.policy.binaries.when).to_lowercase(),
                            "max_rows": cfg.max_rows,
                            "downloads": cfg.downloads,
                            "inline_max": cfg.inline_max,
                            "part_size": cfg.part_size,
                            "buffer_budget": cfg.buffer_budget,
                        },
                        "state": ship::status_view(&s),
                    }))?
                );
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn command_line() {
        Cli::command().debug_assert();
        // the entry of the drone: no command means run, as a drone (no --config)
        let c = Cli::try_parse_from(["i3cm-drone", "--server", "http://kern:8480", "--token-file", "/run/secrets/token"]).unwrap();
        assert!(c.cmd.is_none());
        assert_eq!(c.run.server.as_deref(), Some("http://kern:8480"));
        assert!(c.run.config.is_none());
        assert_eq!(c.run.data_dir, PathBuf::from("/data"));
        assert_eq!(c.run.secrets_dir, PathBuf::from("/run/secrets"));
        // by hand: run with a configuration file
        let c = Cli::try_parse_from([
            "i3cm-shipper",
            "run",
            "--config",
            "/etc/s.toml",
            "--server",
            "https://erp.example.org",
            "--token-file",
            "/t",
        ])
        .unwrap();
        match c.cmd {
            Some(Cmd::Run(a)) => assert_eq!(a.config, Some(PathBuf::from("/etc/s.toml"))),
            _ => panic!("not run"),
        }
        let c = Cli::try_parse_from(["i3cm-drone", "status"]).unwrap();
        assert!(matches!(c.cmd, Some(Cmd::Status { config: None, .. })));
    }
}
