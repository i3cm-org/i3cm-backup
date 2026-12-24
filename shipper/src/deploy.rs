//! The drone in its deployment: started with `--token-file` and without `--config`.
//!
//! * **Configuration** comes from a [`ConfigSource`]: in the drone the settings of its
//!   `base:DroneConfig` (`GET /v1/drones/me`, read every 60 s), by hand a file. The shape is the
//!   same. A configuration that cannot be read or is not allowed changes nothing in running
//!   operation and raises `backup.config_invalid`; a `config.toml` on the volume is not read and
//!   raises it as a hint.
//! * **Secrets** lie under `<secrets>/secret.<name>`: `s3-credentials` (the keys per target),
//!   `ca-bundle` (own CA certificates, may be empty), `webhook` (the address for alerts, may be
//!   empty). A target without its keys raises `backup.target_not_ready`; the others run.
//! * **Volume:** only `<data>` is written: `state/`, `keys/`, `signing.key`. The signing key is
//!   created at the first start; its public part is logged and shown by `status`.
//! * **Module `backup`:** when it is installed in the operator tenant, targets and holders come from
//!   its objects ([`crate::discovery`]), tenant targets from the tenants' change streams
//!   ([`crate::tenant_targets`]), the drone writes records of its runs ([`crate::runlog`]) and
//!   attaches tasks to targets of the operator tenant that need a person ([`crate::tasks`]).
//! * **Tenant targets** from the streams run only with the operator's entry in `s3-credentials`
//!   under their full name, whose `endpoint` and `bucket` match the target, and with the host among
//!   the egress names where the kernel lists them. Without an entry the target waits for the
//!   operator: a hint in `status` and in the records of runs, no alert. With an entry, anything
//!   missing or not matching is `backup.target_not_ready`.
//! * **Token:** a token the kernel refuses is waited on for 120 s (the file read after 1, 2, 4, 8
//!   s, then every 15 s); then the drone ends with exit 4. A refusal of the account itself
//!   (another `auth.*` id) ends it at once with exit 3.

use crate::alerts::{Alerter, Queued, alert};
use crate::config::{Config, Target};
use crate::discovery::ModuleState;
use crate::objects::Objects;
use crate::runlog::RunLog;
use crate::source::{HttpSource, Reload, SourceError};
use crate::state::Alert;
use crate::store::{ObjectStore, S3Keys};
use anyhow::{Context, Result};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

/// The configuration is read again this often.
pub const CONFIG_EVERY: Duration = Duration::from_secs(60);
/// Pause while there is no token or no configuration yet.
pub const WAIT_SHORT: Duration = Duration::from_secs(5);
/// The most bytes of one line of `changes` in the drone (half of `buffer_budget`, at most this):
/// a line is held a few times over while it is parsed, beside the collected entries, within the
/// memory of a drone of size M.
pub const DRONE_LINE_MAX: u64 = 16 << 20;
/// Pauses while a refused token waits for a new token file: 120 s together.
pub const TOKEN_WAIT: [u64; 11] = [1, 2, 4, 8, 15, 15, 15, 15, 15, 15, 15];

/// A configuration that could not be built while another runs is tried again after this, then
/// after twice as long each time, at most [`RETRY_MAX`]; at once when settings or secrets change.
pub const RETRY_FIRST: Duration = Duration::from_secs(300);
/// The longest wait before a failed configuration is tried again.
pub const RETRY_MAX: Duration = Duration::from_secs(3600);

/// The wait before the next try of a configuration that failed `attempts` times.
pub fn retry_after(attempts: u32) -> Duration {
    RETRY_FIRST.saturating_mul(1u32 << attempts.saturating_sub(1).min(10)).min(RETRY_MAX)
}

/// A configuration that could not be built: tried again only when it changes or its time comes.
#[derive(Debug, Clone)]
struct Failed {
    fingerprint: String,
    message: String,
    attempts: u32,
    retry_at: DateTime<Utc>,
}

/// Exit code: the token was refused and no new token came.
pub const EXIT_TOKEN_REFUSED: i32 = 4;
/// Exit code: the account was refused (no new token can help).
pub const EXIT_AUTH_REFUSED: i32 = 3;

/// Where the drone keeps its data and finds its secrets.
#[derive(Debug, Clone)]
pub struct Layout {
    pub data_dir: PathBuf,
    pub secrets_dir: PathBuf,
}

impl Default for Layout {
    fn default() -> Self {
        Layout {
            data_dir: "/data".into(),
            secrets_dir: "/run/secrets".into(),
        }
    }
}

impl Layout {
    pub fn state_dir(&self) -> PathBuf {
        self.data_dir.join("state")
    }
    pub fn signing_key(&self) -> PathBuf {
        self.data_dir.join("signing.key")
    }
    pub fn config_toml(&self) -> PathBuf {
        self.data_dir.join("config.toml")
    }
    pub fn secret(&self, name: &str) -> PathBuf {
        self.secrets_dir.join(format!("secret.{name}"))
    }
    /// The drone's status file (read by `status`).
    pub fn status_file(&self) -> PathBuf {
        self.state_dir().join("drone.json")
    }
}

/// One entry of the secret `s3-credentials`. `endpoint` and `bucket` are optional for instance
/// targets and required for tenant targets; when given they must match the target.
#[derive(Clone, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct S3Secret {
    pub access_key: String,
    pub secret_key: String,
    #[serde(default)]
    pub endpoint: Option<String>,
    #[serde(default)]
    pub bucket: Option<String>,
}

impl std::fmt::Debug for S3Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Secret")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .finish_non_exhaustive()
    }
}

/// Parse the secret `s3-credentials`. The error never quotes the content.
pub fn parse_credentials(data: &[u8]) -> Result<BTreeMap<String, S3Secret>, String> {
    if data.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(BTreeMap::new());
    }
    serde_json::from_slice::<BTreeMap<String, S3Secret>>(data).map_err(|e| {
        format!(
            "the secret s3-credentials is not a JSON object of targets with access_key, secret_key and optional endpoint and bucket (line {}, column {})",
            e.line(),
            e.column()
        )
    })
}

fn same_endpoint(a: &str, b: &str) -> bool {
    a.trim_end_matches('/').eq_ignore_ascii_case(b.trim_end_matches('/'))
}

/// Why a target cannot run with these credentials, or its keys.
pub fn target_keys(t: &Target, creds: &BTreeMap<String, S3Secret>) -> Result<S3Keys, String> {
    let c = creds.get(&t.name).ok_or_else(|| "no entry in the secret s3-credentials".to_string())?;
    if c.access_key.is_empty() || c.secret_key.is_empty() {
        return Err("its entry in the secret s3-credentials has an empty key".into());
    }
    let tenant = t.scope == crate::config::ScopeKind::Tenant;
    match &c.endpoint {
        Some(e) if !same_endpoint(e, &t.s3.endpoint) => return Err("the endpoint of its entry in the secret s3-credentials differs from the target".into()),
        None if tenant => return Err("a tenant target needs endpoint and bucket in its entry of the secret s3-credentials".into()),
        _ => {}
    }
    match &c.bucket {
        Some(b) if *b != t.s3.bucket => return Err("the bucket of its entry in the secret s3-credentials differs from the target".into()),
        None if tenant => return Err("a tenant target needs endpoint and bucket in its entry of the secret s3-credentials".into()),
        _ => {}
    }
    Ok(S3Keys {
        access_key: c.access_key.clone(),
        secret_key: c.secret_key.clone(),
    })
}

/// A host name as an egress name lists it: lower case, without `https://`, port 443, path or a
/// dot at the end.
pub fn norm_host(h: &str) -> String {
    let h = h.trim().to_ascii_lowercase();
    let h = h.strip_prefix("https://").unwrap_or(&h);
    let h = h.split('/').next().unwrap_or_default();
    let h = h.strip_suffix(":443").unwrap_or(h);
    h.trim_end_matches('.').to_string()
}

fn host_of(url: &str) -> Option<String> {
    reqwest::Url::parse(url).ok().and_then(|u| u.host_str().map(norm_host))
}

/// The most names on the way out the kind of drone asks for (`egressDynamic`).
pub const EGRESS_MAX: usize = 8;

/// Warnings about the way out (never errors: the drone does not see which names were approved):
/// more hosts than the deployment may name, and, when the kernel lists the names asked for
/// (`egressHosts`), hosts of targets or of the webhook that are not among them.
pub fn egress_warnings(cfg: &Config, egress: Option<&[String]>) -> Vec<String> {
    let mut hosts: Vec<(String, String)> = cfg
        .shipping_targets()
        .filter_map(|t| host_of(&t.s3.endpoint).map(|h| (format!("target {}", t.name), h)))
        .collect();
    if let Some(h) = cfg.alerts.webhook.as_deref().and_then(host_of) {
        hosts.push(("the webhook".into(), h));
    }
    let mut out = vec![];
    let distinct: BTreeSet<&str> = hosts.iter().map(|(_, h)| h.as_str()).collect();
    if distinct.len() > EGRESS_MAX {
        out.push(format!("{} hosts on the way out; a deployment may name at most {EGRESS_MAX}", distinct.len()));
    }
    if let Some(list) = egress {
        let names: BTreeSet<String> = list.iter().map(|h| norm_host(h)).collect();
        for (what, h) in &hosts {
            if !names.contains(h) {
                out.push(format!(
                    "{what}: host {h} is not among the egress names of the deployment; it cannot be reached until it is named and approved"
                ));
            }
        }
    }
    out
}

/// The hint of a tenant target that waits for the operator.
pub fn waiting_hint(name: &str, problem: Option<&str>) -> String {
    match problem {
        None => format!("tenant target {name} waits for the operator: no entry under its name in the secret s3-credentials"),
        Some(p) => format!("tenant target {name} waits for the operator: no entry under its name in the secret s3-credentials; it cannot run as it is: {p}"),
    }
}

/// Whether the drone may speak plain `http://` to the kernel at `server`: only to the relay of its
/// deployment (`kern`) or on the loopback.
pub fn plain_http_allowed(server: &str) -> bool {
    let Ok(u) = reqwest::Url::parse(server) else { return false };
    let host = u.host_str().unwrap_or_default().trim_matches(|c| c == '[' || c == ']');
    u.scheme() == "http" && (host == "kern" || host == "localhost" || host.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_loopback()))
}

/// A configuration as a [`ConfigSource`] gives it.
#[derive(Debug, Clone)]
pub struct Loaded {
    pub config: Config,
    /// The egress names of the deployment (`egressHosts`), when the kernel names them.
    pub egress: Option<Vec<String>>,
    /// The module `backup` in the operator tenant, when it is installed.
    pub module: Option<ModuleState>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConfigError {
    /// Not there now (no token yet, kernel not reachable): nothing changes, no alert.
    Unavailable(String),
    /// Not readable or not allowed: nothing changes, `backup.config_invalid`.
    Invalid(String),
    /// The kernel refused the token.
    Refused(SourceError),
}

/// Where the configuration comes from.
#[async_trait]
pub trait ConfigSource: Send + Sync {
    async fn load(&self) -> Result<Loaded, ConfigError>;
    /// Whether the drone is paused, as last read (`paused` in `base:DroneConfig`); known also
    /// when the rest of the configuration is refused. `None`: not read yet.
    fn paused(&self) -> Option<bool> {
        None
    }
}

/// The configuration file (by hand).
pub struct FileConfig(pub PathBuf);

#[async_trait]
impl ConfigSource for FileConfig {
    async fn load(&self) -> Result<Loaded, ConfigError> {
        Config::load(&self.0)
            .map(|config| Loaded {
                config,
                egress: None,
                module: None,
            })
            .map_err(|e| ConfigError::Invalid(format!("{e:#}")))
    }
}

/// The settings of the drone's `base:DroneConfig` (`GET /v1/drones/me`).
pub struct KernelConfig {
    source: Arc<HttpSource>,
    layout: Layout,
    paused: std::sync::Mutex<Option<bool>>,
}

impl KernelConfig {
    pub fn new(source: Arc<HttpSource>, layout: Layout) -> KernelConfig {
        KernelConfig {
            source,
            layout,
            paused: Default::default(),
        }
    }
}

/// The configuration of a drone from its entry of `GET /v1/drones/me`.
pub fn from_entry(me: &Value, layout: &Layout) -> Result<Loaded, ConfigError> {
    let settings = &me["config"]["settings"];
    if !settings.is_object() {
        return Err(ConfigError::Invalid(
            "the drone has no settings: attach base:DroneConfig with the text base:settings (a JSON object)".into(),
        ));
    }
    let name = me["name"].as_str().map(|n| n.strip_prefix("drone:").unwrap_or(n).to_string());
    let config = Config::from_settings(settings, &layout.data_dir, &layout.secret("ca-bundle"), name.as_deref())
        .map_err(|e| ConfigError::Invalid(format!("base:settings of the drone: {e:#}")))?;
    let egress = me["config"]["egressHosts"]
        .as_array()
        .map(|a| a.iter().filter_map(|h| h.as_str().map(String::from)).collect());
    Ok(Loaded { config, egress, module: None })
}

#[async_trait]
impl ConfigSource for KernelConfig {
    async fn load(&self) -> Result<Loaded, ConfigError> {
        let me = match self.source.get_json("/v1/drones/me").await {
            Ok(v) => v,
            Err(e @ SourceError::Unauthorized(_)) => return Err(ConfigError::Refused(e)),
            Err(SourceError::NotADrone) => return Err(ConfigError::Invalid("the token's account is not a drone account (drone.not_a_drone)".into())),
            Err(SourceError::Denied(m)) => return Err(ConfigError::Invalid(format!("the kernel refused the drone's own entry ({m})"))),
            Err(e) => return Err(ConfigError::Unavailable(e.to_string())),
        };
        // a kernel before 0.13 has no such switch
        *self.paused.lock().unwrap_or_else(|e| e.into_inner()) = Some(me["config"]["paused"] == true);
        let mut loaded = from_entry(&me, &self.layout)?;
        let objects = Objects::new(self.source.clone());
        if let Some((mut state, targets)) = crate::discovery::read(&objects, loaded.config.buffer_budget).await? {
            crate::discovery::merge(&mut loaded.config, &mut state, targets);
            loaded.module = Some(state);
        }
        Ok(loaded)
    }

    fn paused(&self) -> Option<bool> {
        *self.paused.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// The signing key on the volume, created at the first start; its public part (hex), and whether
/// it was created now.
pub fn ensure_signing_key(path: &Path) -> Result<(String, bool)> {
    if path.exists() {
        return Ok((crate::crypto::SigningKey::read(path)?.public_hex(), false));
    }
    if let Some(d) = path.parent() {
        std::fs::create_dir_all(d)?;
    }
    let k = crate::crypto::SigningKey::generate();
    crate::crypto::write_secret(path, hex::encode(k.key.to_bytes()).as_bytes())?;
    Ok((k.public_hex(), true))
}

/// Builds the store of a target from its keys and the own CA.
pub type Stores = Box<dyn Fn(&Target, &S3Keys, Option<&[u8]>) -> Result<Arc<dyn ObjectStore>> + Send + Sync>;

/// The S3 store of a target.
pub fn s3_stores() -> Stores {
    Box::new(|t, keys, ca| Ok(Arc::new(crate::store::S3Store::with_keys(&t.s3, keys, ca)?) as Arc<dyn ObjectStore>))
}

/// Why the drone stops: the kernel refused its token or its account.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stop(pub SourceError);

/// Active alerts of the drone itself (configuration, targets not ready), with their outbox.
#[derive(Debug, Default, serde::Serialize, Deserialize)]
struct DroneAlerts {
    active: BTreeMap<String, Alert>,
    outbox: Vec<Queued>,
}

/// The drone in its deployment.
pub struct Runner {
    pub layout: Layout,
    pub source: Arc<HttpSource>,
    configs: Box<dyn ConfigSource>,
    stores: Stores,
    /// The running drone, if a configuration was applied.
    pub drone: Option<crate::ship::Drone>,
    /// The configuration in effect (targets that are not ready left out).
    pub config: Option<Config>,
    /// Targets of the configuration that are not ready, with the reason.
    pub not_ready: BTreeMap<String, String>,
    pub signing_public: String,
    /// Warnings about the way out ([`egress_warnings`]).
    pub warnings: Vec<String>,
    /// The keys of the targets in effect.
    keys: BTreeMap<String, S3Keys>,
    /// What the configuration in effect was built from (settings, keys, CA). Hashed only: the
    /// configuration may hold a webhook address with a token and is never printed.
    fingerprint: Option<String>,
    /// The last configuration that could not be built while another ran.
    failed: Option<Failed>,
    next_config: Option<DateTime<Utc>>,
    config_alert: Option<Alert>,
    alerter: Alerter,
    alerts: DroneAlerts,
    stalled: u32,
    waiting: bool,
    /// The module `backup`, when it is installed: its room, target objects, invalid targets.
    pub module: Option<ModuleState>,
    objects: Objects,
    /// What the records of runs said last.
    pub runlog: RunLog,
    pub tasks: crate::tasks::Tasks,
    /// Targets that could not be written to, since when and the first error.
    pub failing: BTreeMap<String, (DateTime<Utc>, String)>,
    /// What the tasks did since the start (for the tests).
    pub task_log: Vec<crate::tasks::Done>,
    /// Why the records of runs cannot be kept to their retention, while that is so.
    pub retention_alert: Option<String>,
    /// Since when the drone is paused, as it saw it: no round runs.
    pub paused: Option<DateTime<Utc>>,
    /// Readings in a row without the module while it was there (two switch back to the settings).
    module_gone: u32,
    /// Since when the module's objects could not be read, while that lasts.
    module_unavailable: Option<DateTime<Utc>>,
    /// Discovery of tenant targets in the tenants' change streams.
    pub discovery: crate::tenant_targets::Discovery,
    /// What the found tenant targets were when the configuration was last built from them.
    found_fp: String,
    /// Tenant targets found that cannot be used, and why (by full name).
    found_problems: BTreeMap<String, String>,
    /// Tenant targets that wait for the operator's entry in `s3-credentials`, with the hint.
    pub waiting_targets: BTreeMap<String, String>,
    /// When the tenant targets found were last put into the configuration.
    found_applied_at: Option<DateTime<Utc>>,
    /// The names of the tenant targets found then (usable or not).
    found_names: BTreeSet<String>,
    /// Tenant targets whose objects are gone from their tenant's stream since: they get a last
    /// head state when they leave.
    deleted_targets: BTreeSet<String>,
    /// Last head states being written for tenant targets that left.
    finishing: Vec<tokio::task::JoinHandle<()>>,
    /// The tenant discovery read last on its own (the next tick goes on after it).
    discover_after: Option<String>,
    /// The last error of discovery per tenant (logged when it changes).
    discover_errors: BTreeMap<String, String>,
    /// When the discovery state was saved last.
    discovery_saved_at: Option<DateTime<Utc>>,
}

/// Changes of the tenant targets found are put into the configuration at most this often.
pub const FOUND_APPLY_EVERY: Duration = Duration::from_secs(60);

/// The longest time a tenant target that left gets for what was read and its last head state.
pub const FINISH_LAST_MAX: Duration = Duration::from_secs(30);

/// Hints of tenant targets waiting for the operator in one record of a run, at most.
pub const WAITING_HINTS_MAX: usize = 10;

/// The scope of the drone's own alerts that belong to no target.
pub const DRONE_SCOPE: &str = "drone";

impl Runner {
    pub fn new(layout: Layout, source: Arc<HttpSource>, configs: Box<dyn ConfigSource>, stores: Stores) -> Result<Runner> {
        std::fs::create_dir_all(layout.state_dir()).with_context(|| format!("cannot create {}", layout.state_dir().display()))?;
        let (public, created) = ensure_signing_key(&layout.signing_key())?;
        if created {
            tracing::info!(public_key = %public, "signing key created; add its public key to trusted_heads_keys of watch, replicate and fetch");
        } else {
            tracing::info!(public_key = %public, "signing key");
        }
        let alerts: DroneAlerts = std::fs::read(alerts_path(&layout)).ok().and_then(|d| serde_json::from_slice(&d).ok()).unwrap_or_default();
        // paused before the restart: until the kernel says otherwise
        let paused = alerts.active.values().find(|a| a.id == "backup.paused").map(|a| a.since);
        let runlog = RunLog::load(&layout.state_dir());
        let objects = Objects::new(source.clone());
        let discovery = crate::tenant_targets::Discovery::load(&layout.state_dir()).unwrap_or_default();
        let tasks = crate::tasks::Tasks::load(&layout.state_dir());
        Ok(Runner {
            layout,
            source,
            configs,
            stores,
            drone: None,
            config: None,
            not_ready: BTreeMap::new(),
            signing_public: public,
            warnings: vec![],
            keys: BTreeMap::new(),
            fingerprint: None,
            failed: None,
            next_config: None,
            config_alert: None,
            alerter: Alerter::new(None),
            alerts,
            stalled: 0,
            waiting: false,
            module: None,
            objects,
            runlog,
            tasks,
            failing: BTreeMap::new(),
            task_log: vec![],
            retention_alert: None,
            paused,
            module_gone: 0,
            module_unavailable: None,
            discovery,
            found_fp: String::new(),
            found_problems: BTreeMap::new(),
            waiting_targets: BTreeMap::new(),
            found_applied_at: None,
            found_names: BTreeSet::new(),
            deleted_targets: BTreeSet::new(),
            finishing: vec![],
            discover_after: None,
            discover_errors: BTreeMap::new(),
            discovery_saved_at: None,
        })
    }

    /// The active alerts of the drone itself.
    pub fn alerts(&self) -> Vec<&Alert> {
        self.alerts.active.values().collect()
    }

    pub fn has_alert(&self, id: &str) -> bool {
        self.alerts.active.values().any(|a| a.id == id)
    }

    /// Events sent (or meant for the webhook) since start.
    pub fn alert_log(&self) -> Vec<Value> {
        self.alerter.log.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// The webhook alerts go to now (never to be shown: it may carry a token).
    pub fn webhook(&self) -> Option<&str> {
        self.alerter.webhook()
    }

    /// Read the configuration again at the next tick.
    pub fn reload_config(&mut self) {
        self.next_config = None;
    }

    /// One step: read the configuration when due, then one round. The pause until the next step.
    pub async fn tick(&mut self, now: DateTime<Utc>) -> Result<Duration, Stop> {
        if self.next_config.is_none_or(|t| now >= t) {
            self.refresh(now).await?;
        }
        let until_config = self.next_config.map(|t| (t - now).to_std().unwrap_or_default()).unwrap_or(CONFIG_EVERY);
        let mut reports = vec![];
        let pause = match (self.drone.as_mut(), self.config.as_ref()) {
            // what was read and not yet written stays in memory, and the kernel still has it
            _ if self.paused.is_some() => until_config,
            (Some(d), Some(cfg)) => match d.round(now).await {
                Ok(reps) => {
                    for r in reps.iter().filter(|r| !r.errors.is_empty()) {
                        tracing::error!(target = %r.target, "{}", r.errors.join("; "));
                    }
                    let p = crate::ship::next_pause(&reps, cfg.poll(), &mut self.stalled);
                    reports = reps;
                    p
                }
                Err(e) => match crate::source::unauthorized_in(&e) {
                    Some(u) => {
                        self.sync_alerts(now).await;
                        return Err(Stop(u));
                    }
                    None => {
                        tracing::error!("{e:#}");
                        cfg.poll()
                    }
                },
            },
            _ if self.waiting => WAIT_SHORT,
            _ => until_config,
        };
        if self.paused.is_none() {
            self.discover(now).await;
        }
        self.sync_alerts(now).await;
        self.module_work(now, &reports).await;
        if let Err(e) = self.write_status(now) {
            tracing::warn!("status file: {e:#}");
        }
        Ok(pause.min(until_config).max(Duration::from_millis(1)))
    }

    /// Read the configuration and the secrets; apply them when they changed.
    async fn refresh(&mut self, now: DateTime<Utc>) -> Result<(), Stop> {
        self.next_config = Some(now + chrono::Duration::from_std(CONFIG_EVERY).unwrap_or_default());
        let loaded = self.configs.load().await;
        match (self.configs.paused(), self.paused) {
            (Some(true), None) => {
                tracing::warn!("the drone is paused (base:DroneConfig): nothing is backed up until `paused` is taken back");
                self.paused = Some(now);
            }
            (Some(false), Some(since)) => {
                tracing::info!("the drone is no longer paused (since {since}): the backup goes on");
                self.paused = None;
            }
            _ => {}
        }
        match loaded {
            Ok(mut loaded) => {
                self.waiting = false;
                self.module_unavailable = None;
                // the module gone, or no target object readable after there were some
                let lost = match (&loaded.module, &self.module) {
                    (None, Some(_)) => true,
                    (Some(new), Some(old)) => new.unreadable && !old.unreadable,
                    _ => false,
                };
                if lost && self.module_gone == 0 {
                    // one reading without the module (a kernel restarting, a partial answer)
                    // changes nothing yet; the next one decides
                    self.module_gone = 1;
                    tracing::warn!("the module backup or its targets were not found in the operator tenant; the configuration in effect stays until the next reading");
                    return Ok(());
                }
                self.module_gone = 0;
                if let Some(m) = loaded.module.as_mut() {
                    self.merge_found(&mut loaded.config, m, now);
                } else {
                    self.found_problems.clear();
                }
                if let Some(m) = loaded.module.take() {
                    // logged when they change, not at every reading
                    let before = self.module.as_ref();
                    for h in m.hints.iter().filter(|h| !before.is_some_and(|b| b.hints.contains(h))) {
                        tracing::warn!("{h}");
                    }
                    for (t, why) in m.invalid.iter().filter(|(t, w)| before.and_then(|b| b.invalid.get(*t)) != Some(*w)) {
                        tracing::warn!(target = %t, "backup.config_invalid: {why}");
                    }
                    for (k, why) in m.alerts.iter().filter(|(k, w)| before.and_then(|b| b.alerts.get(*k)) != Some(*w)) {
                        tracing::warn!(key = %k, "backup.config_invalid: {why}");
                    }
                    self.module = Some(m);
                } else if self.module.take().is_some() {
                    tracing::warn!("the module backup is gone from the operator tenant; targets come from base:settings again");
                }
                if self.paused.is_some() && self.config.is_some() {
                    // a change takes effect after the pause: applying it may write to a target (a
                    // deleted one gets its last head state). That no target runs is said by
                    // backup.paused; whether one could is found out by apply only.
                    if let Some(m) = self.module.as_mut() {
                        m.alerts.remove("nothing-runs");
                    }
                    self.config_alert = None;
                    return Ok(());
                }
                match self.apply(loaded, now).await {
                    Ok(()) => self.config_alert = None,
                    Err(m) => self.config_alert = Some(self.config_invalid(now, m)),
                }
            }
            Err(ConfigError::Unavailable(m)) => {
                // the module's objects unreadable for long (a holder without the right to read it,
                // say): an alert, the configuration in effect stays
                if m.starts_with("the module backup") {
                    let since = *self.module_unavailable.get_or_insert(now);
                    if now - since >= chrono::Duration::minutes(10) {
                        self.config_alert = Some(self.config_invalid(now, format!("the targets of the module cannot be read since {since}: {}", crate::runlog::cut(&m))));
                    }
                }
                self.waiting = self.drone.is_none();
                if self.waiting {
                    // nothing to run yet: ask again soon
                    self.next_config = Some(now + chrono::Duration::from_std(WAIT_SHORT).unwrap_or_default());
                }
                tracing::warn!("configuration not available: {m}");
            }
            Err(ConfigError::Invalid(m)) => {
                self.waiting = false;
                self.config_alert = Some(self.config_invalid(now, m));
            }
            Err(ConfigError::Refused(e)) => return Err(Stop(e)),
        }
        if self.drone.is_none() {
            // no configuration in effect: alerts still go to the webhook of the secret
            if let Ok((ca, Some(w))) = self.secret_ca_webhook()
                && self.alerter.webhook() != Some(w.as_str())
            {
                self.alerter = Alerter::with_ca(Some(w), ca.as_deref());
            }
        }
        Ok(())
    }

    /// The secrets `ca-bundle` and `webhook`, checked.
    fn secret_ca_webhook(&self) -> Result<(Option<Vec<u8>>, Option<String>), String> {
        let ca = crate::config::read_ca(&self.layout.secret("ca-bundle"), false).map_err(|e| format!("the secret ca-bundle: {e:#}"))?;
        let webhook = match std::fs::read(self.layout.secret("webhook")) {
            Ok(w) => {
                let w = String::from_utf8(w).map_err(|_| "the secret webhook is not text".to_string())?;
                let w = w.trim();
                if w.is_empty() {
                    None
                } else {
                    crate::config::check_drone_address(w, true).map_err(|e| format!("the secret webhook: {e:#}"))?;
                    Some(w.to_string())
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
            Err(e) => return Err(format!("the secret webhook: {}", e.kind())),
        };
        Ok((ca, webhook))
    }

    /// The drone for a configuration and the keys of its targets.
    fn build(&self, cfg: &Config, keys: &BTreeMap<String, S3Keys>) -> Result<crate::ship::Drone> {
        let ca = cfg.ca_pem.clone();
        let mut d = crate::ship::Drone::new(cfg, self.source.clone(), &|name| {
            let t = cfg.target(name)?;
            let k = keys.get(name).with_context(|| format!("no keys for target {name}"))?;
            (self.stores)(t, k, ca.as_deref())
        })?;
        // before the first round: a deletion it reads must reach discovery
        if self.module.is_some() {
            d.set_known(Some(&self.discovery.known()));
        }
        Ok(d)
    }

    fn config_invalid(&self, _now: DateTime<Utc>, m: String) -> Alert {
        let m = if self.drone.is_some() {
            format!("{m}; the configuration in effect stays")
        } else {
            format!("{m}; nothing runs until a valid configuration comes")
        };
        tracing::warn!("backup.config_invalid: {m}");
        // `since` is kept by the alerter while the alert stays
        alert("backup.config_invalid", "warn", DRONE_SCOPE, None, Utc::now(), m)
    }

    /// Apply a configuration with the secrets of now. An error leaves the configuration in effect:
    /// everything that can be checked without the stores is checked before the running drone lets
    /// go of its targets, and if building the new one fails all the same, the one in effect is
    /// built again. Such a configuration is not tried again at every reading (each try lets go of
    /// the targets and loses the collected entries): only when settings or secrets change, or
    /// after [`retry_after`]; until then `backup.config_invalid` stays with its reason.
    async fn apply(&mut self, loaded: Loaded, now: DateTime<Utc>) -> Result<(), String> {
        let mut cfg = loaded.config;
        let (ca, webhook) = self.secret_ca_webhook()?;
        cfg.ca_pem = ca;
        if webhook.is_some() {
            cfg.alerts.webhook = webhook;
        }
        let creds = match std::fs::read(self.layout.secret("s3-credentials")) {
            Ok(d) => parse_credentials(&d)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => BTreeMap::new(),
            Err(e) => return Err(format!("the secret s3-credentials: {}", e.kind())),
        };
        let mut keys = BTreeMap::new();
        let mut not_ready = BTreeMap::new();
        let mut waiting = BTreeMap::new();
        let egress: Option<BTreeSet<String>> = loaded.egress.as_ref().map(|l| l.iter().map(|h| norm_host(h)).collect());
        for t in cfg.shipping_targets() {
            // a tenant target of a change stream: the operator's entry decides
            let stream = crate::keys::tenant_target(&t.name).is_some();
            if stream && !creds.contains_key(&t.name) {
                waiting.insert(t.name.clone(), waiting_hint(&t.name, None));
                continue;
            }
            match target_keys(t, &creds) {
                Ok(_) if stream && egress.as_ref().is_some_and(|e| host_of(&t.s3.endpoint).is_none_or(|h| !e.contains(&h))) => {
                    not_ready.insert(
                        t.name.clone(),
                        format!("its host {} is not among the egress names of the deployment", host_of(&t.s3.endpoint).unwrap_or_default()),
                    );
                }
                Ok(k) => {
                    keys.insert(t.name.clone(), k);
                }
                Err(why) => {
                    not_ready.insert(t.name.clone(), why);
                }
            }
        }
        // the worst alert goes only when a tenant target can run, not when one merely waits
        if keys.keys().any(|n| crate::keys::tenant_target(n).is_some())
            && let Some(m) = self.module.as_mut()
        {
            m.alerts.remove("nothing-runs");
        }
        for (name, why) in &self.found_problems {
            if creds.contains_key(name) {
                not_ready.insert(name.clone(), why.clone());
            } else {
                waiting.insert(name.clone(), waiting_hint(name, Some(why)));
            }
        }
        // a target that is not ready is left out, with the replicas filled from it
        let gone: BTreeSet<String> = not_ready.keys().cloned().collect();
        cfg.replicas.retain(|r| !gone.contains(&r.via));
        let replicas: BTreeSet<String> = cfg.replicas.iter().map(|r| r.name.clone()).collect();
        cfg.targets
            .retain(|t| !gone.contains(&t.name) && (keys.contains_key(&t.name) || replicas.contains(&t.name)));
        // what building the drone checks, before the running one lets go
        cfg.validate().map_err(|e| format!("{e:#}"))?;
        if cfg.trusted_ack_keys.contains(&self.signing_public) {
            return Err("trusted_ack_keys lists the drone's own signing key; acknowledgements need keys of their own".into());
        }
        let warnings = egress_warnings(&cfg, loaded.egress.as_deref());
        for w in &warnings {
            tracing::warn!("way out: {w}");
        }
        for (t, why) in &not_ready {
            tracing::warn!(target = %t, "backup.target_not_ready: {why}");
        }
        let fingerprint = {
            use sha2::Digest;
            let mut h = sha2::Sha256::new();
            h.update(format!("{cfg:?}"));
            for (n, k) in &keys {
                h.update(format!("\0{n}\0{}\0{}", k.access_key, k.secret_key));
            }
            hex::encode(h.finalize())
        };
        for (t, h) in waiting.iter().filter(|(t, h)| self.waiting_targets.get(*t) != Some(*h)) {
            tracing::info!(target = %t, "{h}");
        }
        self.waiting_targets = waiting;
        if self.fingerprint.as_deref() == Some(fingerprint.as_str()) {
            self.failed = None;
            self.not_ready = not_ready;
            self.warnings = warnings;
            return Ok(());
        }
        let attempts = match &self.failed {
            Some(f) if f.fingerprint == fingerprint => {
                if self.drone.is_some() && now < f.retry_at {
                    return Err(f.message.clone());
                }
                f.attempts
            }
            _ => 0,
        };
        // a tenant target whose object was deleted: what was read goes, and a last head state,
        // in the background and bounded in time; not when it leaves for another reason (the
        // operator's entry gone or changed, not ready, a stream read anew)
        let deleted = std::mem::take(&mut self.deleted_targets);
        let names: BTreeSet<&str> = cfg.targets.iter().map(|t| t.name.as_str()).collect();
        if let (Some(d), Some(old)) = (self.drone.as_mut(), self.config.as_ref()) {
            let last: BTreeSet<String> = d
                .shippers
                .iter()
                .map(|s| s.name().to_string())
                .filter(|n| deleted.contains(n) && !names.contains(n.as_str()))
                .filter(|n| old.target(n).is_ok_and(|t| target_keys(t, &creds).is_ok()))
                .collect();
            for mut s in d.take_shippers(&last) {
                self.finishing.push(tokio::spawn(async move {
                    let name = s.name().to_string();
                    if tokio::time::timeout(FINISH_LAST_MAX, s.finish_last(now)).await.is_err() {
                        tracing::warn!(target = %name, "no last head state within {}s; the target is no longer written to", FINISH_LAST_MAX.as_secs());
                    }
                }));
            }
        }
        self.finishing.retain(|h| !h.is_finished());
        // the old drone lets go of its targets (locks) before the new one takes them
        let previous = (self.config.take(), std::mem::take(&mut self.keys), self.fingerprint.take());
        self.drone = None;
        match self.build(&cfg, &keys) {
            Ok(d) => {
                tracing::info!(
                    drone = %cfg.drone_name(),
                    targets = ?d.shippers.iter().map(|s| s.name().to_string()).collect::<Vec<_>>(),
                    "configuration applied"
                );
                self.alerter = Alerter::with_ca(cfg.alerts.webhook.clone(), cfg.ca_pem.as_deref());
                self.source.set_line_max((cfg.buffer_budget / 2).min(DRONE_LINE_MAX));
                self.drone = Some(d);
                self.config = Some(cfg);
                self.keys = keys;
                self.fingerprint = Some(fingerprint);
                self.not_ready = not_ready;
                self.warnings = warnings;
                self.failed = None;
                Ok(())
            }
            Err(e) => {
                if let (Some(old), old_keys, Some(old_fp)) = previous {
                    match self.build(&old, &old_keys) {
                        Ok(d) => {
                            self.drone = Some(d);
                            self.config = Some(old);
                            self.keys = old_keys;
                            self.fingerprint = Some(old_fp);
                        }
                        Err(e2) => tracing::error!("the configuration in effect could not be taken up again: {e2:#}"),
                    }
                }
                let attempts = attempts + 1;
                let retry_at = now + chrono::Duration::from_std(retry_after(attempts)).unwrap_or_default();
                let message = if self.drone.is_some() {
                    format!(
                        "the configuration could not be applied: {e:#}; tried again not before {}, or at once when settings or secrets change",
                        retry_at.format("%Y-%m-%dT%H:%M:%SZ")
                    )
                } else {
                    format!("the configuration could not be applied: {e:#}")
                };
                self.failed = Some(Failed {
                    fingerprint,
                    message: message.clone(),
                    attempts,
                    retry_at,
                });
                Err(message)
            }
        }
    }

    /// Raise and clear the drone's own alerts.
    async fn sync_alerts(&mut self, now: DateTime<Utc>) {
        let mut found: Vec<Alert> = vec![];
        if self.layout.config_toml().exists() {
            found.push(alert(
                "backup.config_invalid",
                "warn",
                DRONE_SCOPE,
                Some("config.toml"),
                now,
                format!(
                    "{} is not read in the drone; the configuration comes from base:DroneConfig. Remove the file",
                    self.layout.config_toml().display()
                ),
            ));
        }
        found.extend(self.config_alert.clone());
        if self.paused.is_some() {
            found.push(alert("backup.paused", "alarm", DRONE_SCOPE, None, now, PAUSED));
        }
        for (t, why) in &self.not_ready {
            found.push(alert("backup.target_not_ready", "warn", t, None, now, why.clone()));
        }
        for (t, why) in self.module.iter().flat_map(|m| m.invalid.iter()) {
            found.push(alert("backup.config_invalid", "warn", t, None, now, why.clone()));
        }
        for (k, why) in self.module.iter().flat_map(|m| m.alerts.iter()) {
            // nothing backed up at all is the worst state
            let level = if k == "nothing-runs" { "alarm" } else { "warn" };
            found.push(alert("backup.config_invalid", level, DRONE_SCOPE, Some(k), now, why.clone()));
        }
        if let Some(why) = &self.retention_alert {
            found.push(alert("backup.config_invalid", "warn", DRONE_SCOPE, Some("run-retention"), now, why.clone()));
        }
        let mut scopes: BTreeSet<String> = self.alerts.active.values().map(|a| a.target.clone()).collect();
        scopes.extend(found.iter().map(|a| a.target.clone()));
        for scope in scopes {
            let mine: Vec<Alert> = found.iter().filter(|a| a.target == scope).cloned().collect();
            self.alerter.sync(&mut self.alerts.active, &scope, mine, &mut self.alerts.outbox, now).await;
        }
        if let Ok(d) = serde_json::to_vec_pretty(&self.alerts)
            && let Err(e) = crate::state::write_atomic(&alerts_path(&self.layout), &d)
        {
            tracing::warn!("alerts of the drone: {e:#}");
        }
    }

    /// The status file for `status`: name, signing key, targets, alerts of the drone.
    fn write_status(&self, now: DateTime<Utc>) -> Result<()> {
        let v = serde_json::json!({
            "at": now,
            "drone": self.config.as_ref().map(|c| c.drone_name()),
            "instance": self.config.as_ref().map(|c| c.instance.clone()),
            "profile": self.config.as_ref().map(|c| c.profile),
            "mode": self.config.as_ref().map(|c| c.mode),
            "signing_key": self.signing_public,
            "targets": self.config.as_ref().map(|c| c.shipping_targets().map(|t| t.name.clone()).collect::<Vec<_>>()).unwrap_or_default(),
            "not_ready": self.not_ready,
            "waiting": self.waiting_targets,
            "discovery": self.discovery.tenants.iter().map(|(t, f)| (t.clone(), serde_json::json!({"seq": f.seq, "ready": f.ready, "targets": f.targets.len()}))).collect::<serde_json::Map<_, _>>(),
            "paused": self.paused,
            "warnings": self.warnings,
            "alerts": self.alerts.active.values().collect::<Vec<_>>(),
            "module": self.module.as_ref().map(|m| serde_json::json!({
                "room": m.room,
                "targets": m.targets.iter().map(|(n, o)| (n.clone(), serde_json::json!({"object": o.id, "task": o.task.as_ref().map(|t| &t.subject)}))).collect::<serde_json::Map<_, _>>(),
                "invalid": m.invalid,
                "hints": m.hints,
                "task_role": self.tasks.role,
            })),
            "runs": self.runlog.targets.iter().map(|(n, l)| (n.clone(), serde_json::json!({"last_at": l.last_at, "last_full_at": l.last_full_at}))).collect::<serde_json::Map<_, _>>(),
        });
        crate::state::write_atomic(&self.layout.status_file(), &serde_json::to_vec_pretty(&v)?)
    }
}

impl Runner {
    /// Put the tenant targets found in the change streams into a configuration with the module:
    /// they supersede the tenant targets of the settings (a hint names those).
    fn merge_found(&mut self, cfg: &mut Config, module: &mut ModuleState, now: DateTime<Utc>) {
        let (found, mut problems) = crate::tenant_targets::found(&self.discovery, cfg.buffer_budget);
        let fp = format!("{found:?}{problems:?}");
        if fp != self.found_fp {
            self.found_applied_at = Some(now);
        }
        self.found_fp = fp;
        // targets gone from the stream of a tenant that is still read to its end: deleted
        let names: BTreeSet<String> = found.iter().map(|t| t.name.clone()).chain(problems.keys().cloned()).collect();
        for gone in self.found_names.difference(&names) {
            let ready = crate::keys::tenant_target(gone).and_then(|(t, _)| self.discovery.tenants.get(t)).is_some_and(|f| f.ready);
            if ready {
                self.deleted_targets.insert(gone.clone());
            }
        }
        self.deleted_targets.retain(|n| !names.contains(n));
        self.found_names = names;
        let replicas: BTreeSet<String> = cfg.replicas.iter().map(|r| r.name.clone()).collect();
        let mut superseded = vec![];
        cfg.targets.retain(|t| {
            let keep = t.scope != crate::config::ScopeKind::Tenant || replicas.contains(&t.name);
            if !keep {
                superseded.push(t.name.clone());
            }
            keep
        });
        if !superseded.is_empty() {
            module.hints.push(format!(
                "the module backup is installed: tenant targets come from the tenants' change streams; the tenant targets of base:settings are ignored ({})",
                superseded.join(", ")
            ));
        }
        let names: BTreeSet<String> = cfg.targets.iter().map(|t| t.name.clone()).collect();
        for t in found {
            if names.contains(&t.name) {
                problems.insert(t.name.clone(), "base:settings names a target of this name".into());
            } else {
                cfg.targets.push(t);
            }
        }
        cfg.apply_profile();
        self.found_problems = problems;
    }

    /// Discovery after a round: the reads of the targets are evaluated in passing; a tenant no
    /// target read at the discovery's position is read for discovery only, up to the highest
    /// `seq` of this round's tenant list, within [`crate::tenant_targets::ANSWERS_PER_TICK`]
    /// answers per tick over all tenants (in turn). When the tenant targets found change, the
    /// configuration is read again, at most every [`FOUND_APPLY_EVERY`].
    async fn discover(&mut self, now: DateTime<Utc>) {
        if self.module.is_none() {
            if let Some(d) = self.drone.as_mut() {
                d.set_known(None);
            }
            return;
        }
        let (Some(d), Some(cfg)) = (self.drone.as_mut(), self.config.as_ref()) else { return };
        let reads = d.take_reads();
        let Some(tenants) = d.last_tenants.clone() else { return };
        let source = d.source.clone();
        let (max_rows, budget) = (cfg.max_rows, cfg.buffer_budget);
        let tenants: Vec<_> = tenants.into_iter().filter(|t| !t.purged && t.raw["operator"].as_bool() != Some(true)).collect();
        // tenants that left the list or the scope are forgotten
        self.discovery.tenants.retain(|id, _| tenants.iter().any(|t| &t.id == id));
        let before = self.discovery.clone();
        // in turn: after the tenant read last on its own
        let start = self.discover_after.as_ref().and_then(|a| tenants.iter().position(|t| &t.id == a)).map_or(0, |i| i + 1);
        let mut answers = crate::tenant_targets::ANSWERS_PER_TICK;
        let mut fresh = vec![];
        for i in 0..tenants.len() {
            let t = &tenants[(start + i) % tenants.len()];
            let f = self.discovery.tenants.entry(t.id.clone()).or_default();
            crate::tenant_targets::check_source(f, t);
            let mut mine: Vec<&crate::tenant_targets::TapRead> = reads.iter().filter(|r| r.tenant == t.id).collect();
            mine.sort_by_key(|r| r.from);
            let mut passed = false;
            while let Some(r) = mine.iter().find(|r| r.from <= f.seq && r.to > f.seq) {
                f.apply_read(r);
                passed = true;
            }
            if !passed && f.seq < t.seq && answers > 0 {
                self.discover_after = Some(t.id.clone());
                match crate::tenant_targets::read(&*source, &t.id, f, t.seq, max_rows, &mut answers).await {
                    Ok(()) => {
                        self.discover_errors.remove(&t.id);
                    }
                    Err(e) => {
                        let e = e.to_string();
                        if self.discover_errors.get(&t.id) != Some(&e) {
                            tracing::warn!(tenant = %t.id, "discovery of tenant targets: {e}");
                        }
                        self.discover_errors.insert(t.id.clone(), e);
                    }
                }
            }
            if f.seq >= t.seq && !f.ready {
                f.ready = true;
                fresh.push(t.id.clone());
            }
        }
        for t in fresh {
            tracing::info!(tenant = %t, "discovery of tenant targets reached the end of the tenant's stream");
        }
        if let Some(d) = self.drone.as_mut() {
            d.set_known(Some(&self.discovery.known()));
        }
        // what was found at once, the positions at most every minute
        let changed = self.discovery.found_part() != before.found_part();
        let moved = self.discovery != before;
        if (changed || (moved && self.discovery_saved_at.is_none_or(|a| now - a >= chrono::Duration::seconds(60))))
            && match self.discovery.save(&self.layout.state_dir()) {
                Ok(()) => true,
                Err(e) => {
                    tracing::warn!("discovery state: {e:#}");
                    false
                }
            }
        {
            self.discovery_saved_at = Some(now);
        }
        let (found, problems) = crate::tenant_targets::found(&self.discovery, budget);
        if format!("{found:?}{problems:?}") != self.found_fp {
            let at = self
                .found_applied_at
                .map_or(now, |a| (a + chrono::Duration::from_std(FOUND_APPLY_EVERY).unwrap_or_default()).max(now));
            if self.next_config.is_some_and(|n| at < n) {
                self.next_config = Some(at);
            }
        }
    }

    /// Wait for the last head states of tenant targets that left (tests, and a stop).
    pub async fn settle(&mut self) {
        for h in std::mem::take(&mut self.finishing) {
            let _ = h.await;
        }
    }

    /// The view of a target for its record of a run: its set and tenants from the shipper, if it
    /// runs, and its open alerts (the shipper's, the drone's for it, and the drone's own).
    fn target_view(&self, name: &str, hints: &[String]) -> crate::runlog::TargetView {
        use crate::runlog::{TargetView, TenantView};
        let mut v = TargetView {
            name: name.to_string(),
            hints: hints.to_vec(),
            ..Default::default()
        };
        v.alerts = self.alerts.active.values().filter(|a| a.target == name || a.target == DRONE_SCOPE).cloned().collect();
        v.holders = self.config.as_ref().and_then(|c| c.target(name).ok()).map(|t| t.holders.clone()).unwrap_or_default();
        let Some(s) = self.drone.as_ref().and_then(|d| d.shippers.iter().find(|s| s.name() == name)) else {
            return v;
        };
        v.alerts.extend(s.state.alerts.values().filter(|a| a.target == name).cloned());
        let Some(live) = s.cur.as_ref() else { return v };
        v.set = Some(live.st.set.clone());
        v.set_started_at = Some(live.st.created_at);
        v.sealed = live.st.sealed;
        let src = s.source_tenants();
        for (id, ch) in &live.st.chains {
            let row = src.get(id);
            let complete = ch.complete_seq();
            v.tenants.push(TenantView {
                id: id.clone(),
                name: row
                    .map(|t| t.name.clone())
                    .or_else(|| ch.row.as_ref().and_then(|r| r["name"].as_str().map(String::from)))
                    .unwrap_or_default(),
                shipped: ch.shipped_seq,
                complete,
                foreign: ch.foreign_seq,
                shipped_at: ch
                    .anchor
                    .as_ref()
                    .filter(|_| complete == ch.shipped_seq && complete > 0)
                    .and_then(|a| crate::journal::parse_time(&a.at)),
                redacted: ch.redacted,
                purged: ch.purged,
                head_seq: row.map(|t| t.seq),
                head_at: row.and_then(|t| t.last_seq_at),
            });
        }
        v
    }

    /// With the module: records of runs, tasks on targets, and the retention of records.
    async fn module_work(&mut self, now: DateTime<Utc>, reports: &[crate::ship::RoundReport]) {
        let (Some(module), Some(cfg)) = (self.module.as_ref(), self.config.as_ref()) else {
            return;
        };
        let (room, mut hints) = (module.room.clone(), module.hints.clone());
        // first: a record takes only so many hints
        hints.splice(0..0, crate::runlog::kept_hint(&self.runlog.kept));
        hints.extend(self.waiting_targets.values().take(WAITING_HINTS_MAX).cloned());
        if self.waiting_targets.len() > WAITING_HINTS_MAX {
            hints.push(format!(
                "{} more tenant targets wait for the operator (see the drone's status)",
                self.waiting_targets.len() - WAITING_HINTS_MAX
            ));
        }
        let (drone, interval, retention, warn) = (cfg.drone_name(), cfg.run_interval, cfg.run_retention, cfg.alerts.warn);
        // targets that cannot be written to: since when, and the first error
        for r in reports {
            let failed = self.drone.as_ref().and_then(|d| d.shippers.iter().find(|s| s.name() == r.target)).and_then(|s| s.failure());
            // the target's own failures (preparing it, its head state), not the source's
            let failing =
                (failed.is_some_and(|f| f != "source denied") || r.errors.iter().any(|e| e.starts_with("backup.heads_error"))) && !r.heads && r.segments == 0 && r.contents == 0;
            if failing {
                let first = failed.map(String::from).or_else(|| r.errors.first().cloned()).unwrap_or_default();
                self.failing.entry(r.target.clone()).or_insert((now, first));
            } else {
                self.failing.remove(&r.target);
            }
        }
        // the targets of the records: those that run, are not ready, or are invalid
        let mut names: BTreeSet<String> = cfg.shipping_targets().map(|t| t.name.clone()).collect();
        names.extend(self.not_ready.keys().cloned());
        names.extend(module.invalid.keys().cloned());
        self.failing.retain(|n, _| names.contains(n));
        let mut changed = false;
        for name in &names {
            let v = self.target_view(name, &hints);
            let log = self.runlog.targets.get(name);
            let Some((full, forced)) = crate::runlog::due(log, &v, now, interval, crate::runlog::full_every(retention)) else {
                continue;
            };
            let attrs = crate::runlog::record(log, &v, &drone, now, full);
            match crate::runlog::write(&self.objects, &room, attrs).await {
                Ok(id) => {
                    tracing::info!(target = %name, full, run = %id, "record of the run written");
                    crate::runlog::written(self.runlog.targets.entry(name.clone()).or_default(), &v, now, full, forced);
                    changed = true;
                }
                Err(e) => tracing::warn!(target = %name, "the record of the run could not be written: {e}"),
            }
        }
        self.runlog.targets.retain(|n, _| names.contains(n));
        // tasks: a target that is invalid, not ready, or cannot be written to after the retries
        let mut want = BTreeMap::new();
        if let Some(m) = self.module.as_ref() {
            for name in m.targets.keys() {
                let msg = if self.paused.is_some() {
                    // before any other cause: while the drone is paused, none of them is looked at
                    Some(format!("Backup target {name} gets no backup: {PAUSED}"))
                } else if let Some(why) = m.invalid.get(name) {
                    Some(format!("Backup target {name} is invalid: {why}"))
                } else if let Some(why) = self.not_ready.get(name) {
                    Some(format!("Backup target {name} is not ready: {why}"))
                } else {
                    self.failing
                        .get(name)
                        .filter(|(since, _)| (now - *since).to_std().unwrap_or_default() >= warn)
                        .map(|(since, _)| {
                            format!(
                                "Backup target {name} cannot be written to since {}; the drone's log says why",
                                since.format("%Y-%m-%d %H:%M UTC")
                            )
                        })
                };
                if let Some(m) = msg {
                    want.insert(name.clone(), m);
                }
            }
        }
        if let Some(m) = self.module.as_mut() {
            let done = self.tasks.sync(&self.objects, m, &want, now).await;
            self.task_log.extend(done);
        }
        // the retention, at most every hour (or every run_retention when shorter); at once again
        // while more old records wait than one pass reads
        let every = retention.min(Duration::from_secs(3600));
        if self.runlog.retention_at.is_none_or(|t| (now - t).to_std().unwrap_or_default() >= every) {
            self.runlog.retention_at = Some(now);
            changed = true;
            let wrote = self.runlog.targets.values().any(|l| l.last_at.is_some());
            match crate::runlog::retention(&self.objects, &drone, retention, now, &names, &mut self.runlog.kept).await {
                Ok(p) => {
                    if p.deleted > 0 {
                        tracing::info!(deleted = p.deleted, "records of runs older than run_retention deleted");
                    }
                    if p.more {
                        self.runlog.retention_at = None;
                    }
                    // records written but none readable: the retention cannot see them
                    self.retention_alert = match crate::runlog::readable(&self.objects, &drone).await {
                        Ok(false) if wrote => {
                            Some("the drone cannot read its records of runs, so none is deleted after run_retention: the profile backup:drone needs read on backup:Run".into())
                        }
                        _ => None,
                    };
                }
                // the kernel not reachable or busy for a moment: no alert, another try in five minutes
                Err(e) if matches!(e, crate::objects::ApiError::Source(_)) || crate::runlog::busy(&e) => {
                    tracing::warn!("retention of the records of runs: {e}; tried again in 5 minutes");
                    let back = chrono::Duration::from_std(every).unwrap_or_default() - chrono::Duration::minutes(5);
                    self.runlog.retention_at = Some(now - back.max(chrono::Duration::zero()));
                }
                Err(e) => {
                    tracing::warn!("retention of the records of runs: {e}");
                    self.retention_alert = Some(format!("the records of runs cannot be kept to run_retention: {}", crate::runlog::cut(&e.to_string())));
                }
            }
        }
        if changed && let Err(e) = self.runlog.save(&self.layout.state_dir()) {
            tracing::warn!("records of runs: {e:#}");
        }
    }
}

/// Alert and task while the drone is paused.
const PAUSED: &str = "the backup drone is paused (paused in its base:DroneConfig); nothing is backed up until that is taken back";

fn alerts_path(layout: &Layout) -> PathBuf {
    layout.state_dir().join("drone-alerts.json")
}

/// After a refused token: whether a token is there again. The refused token is let go (the one
/// before it, if any, is used again); the file is read after 1, 2, 4 and 8 s, then every 15 s,
/// 120 s together.
pub async fn wait_for_token<S, F>(source: &HttpSource, sleep: &mut S, stopped: &dyn Fn() -> bool) -> bool
where
    S: FnMut(Duration) -> F,
    F: std::future::Future<Output = ()>,
{
    source.refuse_current();
    if source.has_token() {
        tracing::warn!("the kernel refused the token; the previous token is used again");
        return true;
    }
    tracing::warn!("the kernel refused the token; waiting up to 120 s for a new token file");
    for s in TOKEN_WAIT {
        sleep(Duration::from_secs(s)).await;
        if stopped() {
            return false;
        }
        if source.reload() == Reload::Taken {
            tracing::info!("new token taken from the file");
            return true;
        }
    }
    false
}

/// The exit code for a stop: 4 when the token was refused and no new one came, 3 when the
/// account was refused.
pub fn exit_code(e: &SourceError) -> i32 {
    if e.token_refused() { EXIT_TOKEN_REFUSED } else { EXIT_AUTH_REFUSED }
}

/// The longest a round may go on after a stop signal before it is cut off (by default): below
/// the 30 s the deployment waits before it kills the container.
pub const STOP_GRACE: Duration = Duration::from_secs(20);

/// Runs `work` to its end, or until `grace` has passed after `stop` turned true: then `work` is
/// dropped at the point where it waits (a request to the kernel or a store, a pause), a warning is
/// logged and `None` comes back. Whoever owns the runner drops it next, and so lets go of the
/// targets' locks.
///
/// Cutting a round off is safe: it leaves the state as a crash at that point would, and the state
/// is made to survive crashes. State files are replaced atomically (written beside, then renamed),
/// so each holds the last position confirmed on the target; entries not yet confirmed are read
/// again from the kernel; a record in parts that was begun and not completed is never visible, and
/// the drone aborts such uploads once they are an hour old; nothing on a target is ever overwritten.
pub async fn within_grace<F: std::future::Future>(work: F, mut stop: tokio::sync::watch::Receiver<bool>, grace: Duration) -> Option<F::Output> {
    let deadline = async move {
        // a sender gone without a stop means no stop will come
        if stop.wait_for(|v| *v).await.is_err() && !*stop.borrow() {
            std::future::pending::<()>().await;
        }
        tokio::time::sleep(grace).await;
    };
    tokio::select! {
        out = work => Some(out),
        _ = deadline => {
            tracing::warn!("the current round did not end within {} s of the stop signal; cut off, ending (exit 0)", grace.as_secs_f64());
            None
        }
    }
}

/// Steps of the drone until `until` (if given; `None` then), until `stopped` says so (exit 0,
/// checked between steps, never inside a round), or until it must end: the exit code.
pub async fn run<C, S, F>(r: &mut Runner, mut clock: C, mut sleep: S, until: Option<DateTime<Utc>>, stopped: &dyn Fn() -> bool) -> Option<i32>
where
    C: FnMut() -> DateTime<Utc>,
    S: FnMut(Duration) -> F,
    F: std::future::Future<Output = ()>,
{
    loop {
        let now = clock();
        if until.is_some_and(|u| now >= u) {
            return None;
        }
        if stopped() {
            // last head states of tenant targets that left, each bounded in time
            r.settle().await;
            tracing::info!("stopped");
            return Some(0);
        }
        match r.tick(now).await {
            Ok(p) => sleep(p).await,
            Err(Stop(e)) if e.token_refused() => {
                tracing::error!("{e}");
                if !wait_for_token(&r.source, &mut sleep, stopped).await {
                    if stopped() {
                        return Some(0);
                    }
                    tracing::error!("no new token within 120 s; ending (exit 4)");
                    return Some(EXIT_TOKEN_REFUSED);
                }
                // a token is there again: read the configuration at once
                r.reload_config();
            }
            Err(Stop(e)) => {
                tracing::error!("{e}; the account is refused, ending (exit 3)");
                return Some(EXIT_AUTH_REFUSED);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn credentials_never_show_their_values() {
        let c = parse_credentials(br#"{"inhouse":{"access_key":"AK1","secret_key":"SK1"}}"#).unwrap();
        assert!(!format!("{c:?}").contains("SK1") && !format!("{c:?}").contains("AK1"));
        let e = parse_credentials(br#"{"inhouse":{"access_key":"AK1","secret_key":"SK1","extra":"XSECRETX"}}"#).unwrap_err();
        assert!(!e.contains("XSECRETX") && !e.contains("SK1"), "{e}");
        let e = parse_credentials(br#"{"inhouse":"SK1"}"#).unwrap_err();
        assert!(!e.contains("SK1"), "{e}");
        assert!(parse_credentials(b"  \n").unwrap().is_empty());
    }

    #[test]
    fn plain_http_only_to_the_relay() {
        assert!(plain_http_allowed("http://kern:8480"));
        assert!(plain_http_allowed("http://127.0.0.1:8099"));
        assert!(plain_http_allowed("http://[::1]:8099"));
        assert!(plain_http_allowed("http://localhost:8099"));
        assert!(!plain_http_allowed("http://erp.example.org"));
        assert!(!plain_http_allowed("http://10.0.0.1:8480"));
        assert!(!plain_http_allowed("https://kern:8480"), "https needs no exception");
    }

    #[tokio::test]
    async fn work_that_ends_in_time_is_not_cut_off() {
        let (tx, rx) = tokio::sync::watch::channel(false);
        // no stop: the work runs as long as it takes
        let out = within_grace(async { 7 }, rx.clone(), Duration::from_millis(1)).await;
        assert_eq!(out, Some(7));
        // a stop, and the work ends within the grace
        tx.send(true).unwrap();
        let out = within_grace(
            async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                8
            },
            rx.clone(),
            Duration::from_secs(5),
        )
        .await;
        assert_eq!(out, Some(8));
        // a stop, and the work goes on: cut off after the grace
        let t = std::time::Instant::now();
        let out = within_grace(std::future::pending::<()>(), rx, Duration::from_millis(100)).await;
        assert!(out.is_none());
        assert!(t.elapsed() < Duration::from_secs(5));
        // the sender gone without a stop: no cut-off
        let (tx, rx) = tokio::sync::watch::channel(false);
        drop(tx);
        let out = tokio::time::timeout(Duration::from_millis(200), within_grace(std::future::pending::<()>(), rx, Duration::ZERO)).await;
        assert!(out.is_err(), "nothing cut off without a stop");
    }

    #[test]
    fn a_failed_configuration_waits_longer_each_time() {
        let m: Vec<u64> = (1..=6).map(|n| retry_after(n).as_secs() / 60).collect();
        assert_eq!(m, vec![5, 10, 20, 40, 60, 60]);
        assert_eq!(retry_after(0), RETRY_FIRST);
        assert_eq!(retry_after(u32::MAX), RETRY_MAX);
    }

    #[test]
    fn egress_names_are_normalised() {
        for h in ["s3.example.org", "S3.Example.org", "s3.example.org:443", "s3.example.org.", "https://s3.example.org/"] {
            assert_eq!(norm_host(h), "s3.example.org", "{h}");
        }
        assert_eq!(norm_host("s3.example.org:9000"), "s3.example.org:9000");
    }
}
