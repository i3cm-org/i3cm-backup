//! Configuration (TOML) and the per-target rules: when contents go, how long entries are
//! collected in memory, when they are passed on (by size, by time, or whichever comes first), and
//! when a target begins a new set. A profile (`fast`, `remote`) sets the defaults of the cadence;
//! every key can be given on its own. Unknown keys are refused, and the refusal names them.

use anyhow::{Context, Result, bail};
use chrono::{DateTime, NaiveTime, Timelike, Utc};
use serde::{Deserialize, Deserializer};
use std::path::{Path, PathBuf};
use std::time::Duration;

/// `90s`, `15m`, `1h`, `2d`, or a plain number of seconds.
pub fn parse_duration(s: &str) -> Result<Duration> {
    let s = s.trim();
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = num.parse().with_context(|| format!("bad duration {s:?}"))?;
    let mul = match unit.trim() {
        "" | "s" => 1,
        "m" | "min" => 60,
        "h" => 3600,
        "d" => 86400,
        u => bail!("bad duration unit {u:?} in {s:?}"),
    };
    Ok(Duration::from_secs(n * mul))
}

/// `512KiB`, `8MiB`, `1GiB`, `1000000`.
pub fn parse_size(s: &str) -> Result<u64> {
    let s = s.trim();
    let (num, unit) = s.split_at(s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len()));
    let n: u64 = num.parse().with_context(|| format!("bad size {s:?}"))?;
    let mul = match unit.trim() {
        "" | "B" => 1,
        "KiB" | "K" => 1 << 10,
        "MiB" | "M" => 1 << 20,
        "GiB" | "G" => 1 << 30,
        u => bail!("bad size unit {u:?} in {s:?}"),
    };
    Ok(n * mul)
}

fn de_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
    parse_duration(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}
fn de_size<'de, D: Deserializer<'de>>(d: D) -> Result<u64, D::Error> {
    parse_size(&String::deserialize(d)?).map_err(serde::de::Error::custom)
}
fn de_opt_duration<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
    de_duration(d).map(Some)
}
fn de_opt_size<'de, D: Deserializer<'de>>(d: D) -> Result<Option<u64>, D::Error> {
    de_size(d).map(Some)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FlushOn {
    /// When the collected entries reach `max_bytes`.
    Size,
    /// When the oldest collected entry is `max_age` old.
    Time,
    /// Whichever of the two comes first.
    First,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Flush {
    #[serde(default)]
    pub on: Option<FlushOn>,
    #[serde(default, deserialize_with = "de_opt_size")]
    pub max_bytes: Option<u64>,
    /// How long entries are collected at most before they are passed on.
    #[serde(default, deserialize_with = "de_opt_duration")]
    pub max_age: Option<Duration>,
}

impl Flush {
    pub fn on(&self) -> FlushOn {
        self.on.unwrap_or(FlushOn::First)
    }
    pub fn max_bytes(&self) -> u64 {
        self.max_bytes.unwrap_or(8 << 20)
    }
    pub fn max_age(&self) -> Duration {
        self.max_age.unwrap_or(Duration::from_secs(50))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BinariesWhen {
    /// As soon as an entry that refers to them is seen, before its segment goes.
    Immediately,
    /// Together with the segment of the entry that refers to them.
    WithFlush,
    /// Only inside a daily time window (`window`, in UTC).
    Window,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Binaries {
    #[serde(default = "bin_when")]
    pub when: BinariesWhen,
    /// `HH:MM-HH:MM` in UTC; may wrap midnight (`22:00-06:00`).
    #[serde(default)]
    pub window: Option<String>,
}

fn bin_when() -> BinariesWhen {
    BinariesWhen::WithFlush
}

impl Default for Binaries {
    fn default() -> Self {
        Binaries { when: bin_when(), window: None }
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lock {
    #[serde(default)]
    pub mode: crate::store::LockMode,
    /// Retention set on every object written (Object Lock); 0 = none (only for stores whose
    /// bucket default retention does it).
    #[serde(default = "lock_days")]
    pub days: u32,
    /// Refuse to write if the bucket has no Object Lock.
    #[serde(default = "yes")]
    pub require: bool,
}

fn lock_days() -> u32 {
    30
}
fn yes() -> bool {
    true
}

impl Default for Lock {
    fn default() -> Self {
        Lock {
            mode: Default::default(),
            days: lock_days(),
            require: true,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub enum OnRewind {
    /// Write nothing more to the chain; an operator decides.
    #[default]
    Stop,
    /// Begin a new set of the whole target (it reads every chain from 0).
    NewSet,
}

/// When a target begins a new set on its own.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SetPolicy {
    /// Raised by the operator: a new set begins.
    #[serde(default)]
    pub generation: u64,
    /// Age of a set at which a new one begins; off by default.
    #[serde(default, deserialize_with = "de_opt_duration")]
    pub max_age: Option<Duration>,
    #[serde(default)]
    pub on_rewind: OnRewind,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    #[serde(default)]
    pub flush: Flush,
    #[serde(default)]
    pub set: SetPolicy,
    #[serde(default)]
    pub binaries: Binaries,
    #[serde(default)]
    pub lock: Lock,
    /// Round the times visible in plaintext on the target to the minute (targets out of house).
    #[serde(default)]
    pub round_times: bool,
}

pub fn parse_window(s: &str) -> Result<(NaiveTime, NaiveTime)> {
    let (a, b) = s.split_once('-').with_context(|| format!("window {s:?} is not HH:MM-HH:MM"))?;
    let p = |x: &str| NaiveTime::parse_from_str(x.trim(), "%H:%M").with_context(|| format!("bad time {x:?} in window {s:?}"));
    Ok((p(a)?, p(b)?))
}

pub fn in_window(w: (NaiveTime, NaiveTime), now: DateTime<Utc>) -> bool {
    let t = NaiveTime::from_hms_opt(now.hour(), now.minute(), now.second()).expect("valid");
    if w.0 <= w.1 { t >= w.0 && t < w.1 } else { t >= w.0 || t < w.1 }
}

impl Policy {
    pub fn validate(&self) -> Result<()> {
        if self.binaries.when == BinariesWhen::Window {
            parse_window(self.binaries.window.as_deref().context("binaries.when = \"window\" needs binaries.window")?)?;
        }
        if self.flush.max_bytes() == 0 {
            bail!("flush.max_bytes must be above 0");
        }
        Ok(())
    }

    /// Whether the collected entries go now. `closing`: the chain is closed (a purged tenant), its
    /// last entries go at once.
    pub fn should_flush(&self, pending_bytes: u64, oldest: Option<DateTime<Utc>>, now: DateTime<Utc>, closing: bool) -> bool {
        let Some(oldest) = oldest else { return false };
        if closing {
            return true;
        }
        let by_size = pending_bytes >= self.flush.max_bytes();
        let by_time = (now - oldest).to_std().unwrap_or_default() >= self.flush.max_age();
        match self.flush.on() {
            FlushOn::Size => by_size,
            FlushOn::Time => by_time,
            FlushOn::First => by_size || by_time,
        }
    }

    /// Whether contents may go now; `with_flush`: a segment is being written.
    pub fn binaries_now(&self, now: DateTime<Utc>, with_flush: bool) -> bool {
        match self.binaries.when {
            BinariesWhen::Immediately => true,
            BinariesWhen::WithFlush => with_flush,
            BinariesWhen::Window => self.binaries.window.as_deref().and_then(|w| parse_window(w).ok()).is_some_and(|w| in_window(w, now)),
        }
    }

    pub fn retain_until(&self, now: DateTime<Utc>) -> Option<(crate::store::LockMode, DateTime<Utc>)> {
        (self.lock.days > 0).then(|| (self.lock.mode, now + chrono::Duration::days(self.lock.days as i64)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ScopeKind {
    /// The operator's backup: one chain per tenant of the drone's scope (or of `tenants`).
    #[default]
    Instance,
    /// A tenant's own backup: only its chain.
    Tenant,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Target {
    pub name: String,
    #[serde(default)]
    pub scope: ScopeKind,
    /// With `scope = "tenant"`: the tenant's id.
    #[serde(default)]
    pub tenant: Option<String>,
    /// With `scope = "instance"`: only these tenants (ids); empty means every tenant of the scope.
    #[serde(default)]
    pub tenants: Vec<String>,
    /// Seal the sets of this target with their data key (default); `false` stores them plain.
    #[serde(default = "yes")]
    pub encrypt: bool,
    /// age recipients the data key of every new set is wrapped for. Any one of them opens a set;
    /// one removed here no longer sees new sets.
    #[serde(default)]
    pub holders: Vec<String>,
    /// Operator, place and processing agreement, written into nothing but shown by `status`.
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub avv: String,
    pub s3: crate::store::S3Config,
    #[serde(default)]
    pub policy: Policy,
}

/// A replica, filled by `replicate` from `via`; its acknowledgements come back through `via`.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Replica {
    pub name: String,
    pub via: String,
    /// `pull` (default): the replica's host fetches from `via` with `replicate`. `push`: a copier
    /// beside the in-house target uploads with `replicate`.
    #[serde(default)]
    pub mode: ReplicaMode,
    /// Only in the copier's configuration: the key it signs acknowledgements with (role `ack`,
    /// listed in `trusted_ack_keys`, never a drone's key).
    #[serde(default)]
    pub signing_key_file: Option<PathBuf>,
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub avv: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum ReplicaMode {
    #[default]
    Pull,
    Push,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Alerts {
    #[serde(default)]
    pub webhook: Option<String>,
    #[serde(default = "warn", deserialize_with = "de_duration")]
    pub warn: Duration,
    #[serde(default = "alarm", deserialize_with = "de_duration")]
    pub alarm: Duration,
    /// No signed head state for this long: dead man's switch (`watch`, `replicate`).
    #[serde(default = "dead", deserialize_with = "de_duration")]
    pub dead: Duration,
}

fn warn() -> Duration {
    Duration::from_secs(3600)
}
fn alarm() -> Duration {
    Duration::from_secs(86400)
}
fn dead() -> Duration {
    Duration::from_secs(900)
}

impl Default for Alerts {
    fn default() -> Self {
        Alerts {
            webhook: None,
            warn: warn(),
            alarm: alarm(),
            dead: dead(),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    /// Target in house: read every 10 s, write within 50 s.
    #[default]
    Fast,
    /// Target out of house: read every 5 min, write within 10 min.
    Remote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    /// Keep going after catching up.
    #[default]
    Continuous,
    /// Fix the highest seq of every tenant at the first round, read up to it, seal the set.
    Snapshot,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// Name of the instance (in descriptors and head states).
    pub instance: String,
    /// Name of this drone (in descriptors and head states); default: the instance's name.
    #[serde(default)]
    pub drone: Option<String>,
    #[serde(default)]
    pub profile: Profile,
    #[serde(default)]
    pub mode: Mode,
    pub state_dir: PathBuf,
    /// Data keys of the sets the shipper writes.
    pub keys_dir: PathBuf,
    pub signing_key_file: PathBuf,
    #[serde(default = "heads_interval", deserialize_with = "de_duration")]
    pub heads_interval: Duration,
    /// Pause between two rounds; from the profile unless given.
    #[serde(default, deserialize_with = "de_opt_duration")]
    pub poll_interval: Option<Duration>,
    /// Rows asked for per tenant and request.
    #[serde(default = "max_rows")]
    pub max_rows: i64,
    /// Contents fetched at once (1 to 8).
    #[serde(default = "downloads")]
    pub downloads: usize,
    /// Least time between two records of runs (`backup:Run`) of one target, with the module
    /// `backup` (10 s to 1 day).
    #[serde(default = "run_interval", deserialize_with = "de_duration")]
    pub run_interval: Duration,
    /// The drone deletes its own records of runs older than this, never the newest full one of a
    /// target (1 minute to 3650 days).
    #[serde(default = "run_retention", deserialize_with = "de_duration")]
    pub run_retention: Duration,
    /// Contents up to this size go as one record, larger ones in parts.
    #[serde(default = "inline_max", deserialize_with = "de_size")]
    pub inline_max: u64,
    #[serde(default = "part_size", deserialize_with = "de_size")]
    pub part_size: u64,
    /// Collected entries over all chains and targets; above it the largest go at once.
    #[serde(default = "buffer_budget", deserialize_with = "de_size")]
    pub buffer_budget: u64,
    /// Certificates (PEM) trusted for the targets and the webhook beside the system's roots; an
    /// empty file means none. In the drone: the secret `ca-bundle`.
    #[serde(default)]
    pub ca_file: Option<PathBuf>,
    /// The certificates of `ca_file`, read when the configuration is loaded.
    #[serde(skip)]
    pub ca_pem: Option<Vec<u8>>,
    #[serde(default)]
    pub alerts: Alerts,
    #[serde(default, rename = "target")]
    pub targets: Vec<Target>,
    #[serde(default, rename = "replica")]
    pub replicas: Vec<Replica>,
    /// Public signing keys whose head states and descriptors are trusted (`replicate`, `watch`,
    /// `fetch`, `sets`), hex.
    #[serde(default)]
    pub trusted_heads_keys: Vec<String>,
    /// Public keys of replicas whose acknowledgements are trusted, hex. A key is trusted for one
    /// role only.
    #[serde(default)]
    pub trusted_ack_keys: Vec<String>,
}

fn heads_interval() -> Duration {
    Duration::from_secs(300)
}
fn max_rows() -> i64 {
    10_000
}
fn downloads() -> usize {
    4
}
fn run_interval() -> Duration {
    Duration::from_secs(300)
}
/// For tests only: `1` lets `run_retention` go down to one minute.
pub const SHORT_RETENTION: &str = "I3CM_SHIPPER_SHORT_RETENTION";

/// Whether the test switch is set; logged once when it is.
pub fn short_retention() -> bool {
    static WARNED: std::sync::Once = std::sync::Once::new();
    let on = std::env::var(SHORT_RETENTION).is_ok_and(|v| v == "1");
    if on {
        WARNED.call_once(|| {
            tracing::warn!("{SHORT_RETENTION}=1 is set: for tests only; run_retention below 2d is allowed and then a full record of a run is due every 30s");
        });
    }
    on
}

/// Whether a name of the instance or the drone is safe in a filter and a path: `A-Z`, `a-z`,
/// `0-9`, `.`, `_`, `-`, 1 to 64 characters.
pub fn valid_name(n: &str) -> bool {
    (1..=64).contains(&n.len()) && n.bytes().all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

/// The drone's name from the name of its account. The account the kernel makes for a module's drone
/// form is called `<module>:<form>`, a renewed one `<module>:<form>:<8 hex digits>`: both give
/// `<module>.<form>`, so that a renewal does not change the name the drone's sets carry. Any other
/// name stays as it is.
pub fn name_of_account(n: &str) -> String {
    match n.split(':').collect::<Vec<_>>()[..] {
        [m, f] => format!("{m}.{f}"),
        [m, f, x] if x.len() == 8 && x.bytes().all(|b| b.is_ascii_hexdigit()) => format!("{m}.{f}"),
        _ => n.to_string(),
    }
}

fn run_retention() -> Duration {
    Duration::from_secs(30 * 86400)
}
fn inline_max() -> u64 {
    8 << 20
}
fn part_size() -> u64 {
    16 << 20
}
fn buffer_budget() -> u64 {
    128 << 20
}

impl Target {
    /// The one tenant of a tenant target.
    pub fn tenant_id(&self) -> Option<&str> {
        match self.scope {
            ScopeKind::Tenant => self.tenant.as_deref(),
            ScopeKind::Instance => None,
        }
    }

    /// Whether the target takes a tenant.
    pub fn takes(&self, tenant: &str) -> bool {
        match self.scope {
            ScopeKind::Tenant => self.tenant.as_deref() == Some(tenant),
            ScopeKind::Instance => self.tenants.is_empty() || self.tenants.iter().any(|t| t == tenant),
        }
    }

    pub fn holder_recipients(&self) -> Result<Vec<crate::crypto::Recipient>> {
        self.holders.iter().map(|h| crate::crypto::parse_recipient(h)).collect()
    }

    /// Checks of a target the shipper writes to.
    pub fn validate_shipping(&self) -> Result<()> {
        if !crate::keys::valid_target(&self.name) {
            bail!("target name {:?} may use only a-z, 0-9 and -, 1 to 40 characters", self.name);
        }
        // `<tenant id>/<name>`: a tenant target of that tenant only
        if let Some((t, _)) = crate::keys::tenant_target(&self.name)
            && (self.scope != ScopeKind::Tenant || self.tenant.as_deref() != Some(t))
        {
            bail!("target {}: a name <tenant id>/<name> is for a tenant target of that tenant only", self.name);
        }
        match (self.scope, &self.tenant) {
            (ScopeKind::Tenant, None) => bail!("scope = \"tenant\" needs tenant"),
            (ScopeKind::Tenant, Some(t)) if !crate::keys::valid_tenant(t) => bail!("invalid tenant {t:?}"),
            (ScopeKind::Tenant, Some(_)) if !self.tenants.is_empty() => bail!("tenants is only for scope = \"instance\""),
            (ScopeKind::Instance, Some(_)) => bail!("tenant is only for scope = \"tenant\""),
            _ => {}
        }
        if let Some(t) = self.tenants.iter().find(|t| !crate::keys::valid_tenant(t)) {
            bail!("invalid tenant {t:?} in tenants");
        }
        let hs = self.holder_recipients()?;
        if self.encrypt && hs.is_empty() {
            bail!("an encrypted target needs at least one holder");
        }
        Ok(())
    }
}

impl Config {
    pub fn load(path: &Path) -> Result<Config> {
        let text = std::fs::read_to_string(path).with_context(|| format!("cannot read {}", path.display()))?;
        let mut c = Self::parse(&text).with_context(|| format!("{} is not a valid configuration", path.display()))?;
        if let Some(f) = &c.ca_file {
            c.ca_pem = read_ca(f, true)?;
        }
        Ok(c)
    }

    /// The configuration of a drone from the settings of its `base:DroneConfig` (a JSON object
    /// of the same shape as the file). The places on the volume are fixed and may not be given;
    /// `drone` defaults to `name`, the name of the drone account ([`name_of_account`]). Checked like a file, and for
    /// the way out of a deployment ([`Config::check_drone`]).
    pub fn from_settings(settings: &serde_json::Value, data_dir: &Path, ca_file: &Path, name: Option<&str>) -> Result<Config> {
        let mut m = settings.as_object().context("the settings are not a JSON object")?.clone();
        if let Some(k) = DRONE_FIXED.iter().find(|k| m.contains_key(**k)) {
            bail!("{k} is fixed in the drone and may not be set");
        }
        let path = |p: PathBuf| serde_json::Value::String(p.to_string_lossy().into_owned());
        m.insert("state_dir".into(), path(data_dir.join("state")));
        m.insert("keys_dir".into(), path(data_dir.join("keys")));
        m.insert("signing_key_file".into(), path(data_dir.join("signing.key")));
        let mut c: Config = serde_json::from_value(serde_json::Value::Object(m))?;
        if c.drone.is_none() {
            c.drone = name.map(name_of_account);
        }
        c.ca_file = Some(ca_file.into());
        c.apply_profile();
        c.validate()?;
        c.check_drone()?;
        Ok(c)
    }

    /// The rules of the way out of a deployment: every target and the webhook as
    /// `https://<name>` on port 443, no address, no other port; no key files (the keys come from
    /// the secret `s3-credentials`).
    pub fn check_drone(&self) -> Result<()> {
        for t in &self.targets {
            check_drone_address(&t.s3.endpoint, false).with_context(|| format!("target {}: s3.endpoint", t.name))?;
            if t.s3.access_key_file.is_some() || t.s3.secret_key_file.is_some() {
                bail!(
                    "target {}: s3.access_key_file and s3.secret_key_file are not used in the drone; the keys come from the secret s3-credentials",
                    t.name
                );
            }
        }
        if let Some(w) = &self.alerts.webhook {
            check_drone_address(w, true).context("alerts.webhook")?;
        }
        if let Some(r) = self.replicas.iter().find(|r| r.signing_key_file.is_some()) {
            bail!(
                "replica {}: signing_key_file belongs to the configuration of a copier (replicate), not of the drone",
                r.name
            );
        }
        Ok(())
    }

    /// Parse, fill the defaults of the profile, and check.
    pub fn parse(text: &str) -> Result<Config> {
        let mut c: Config = toml::from_str(text)?;
        c.apply_profile();
        c.validate()?;
        Ok(c)
    }

    /// Fill what is not given from the profile.
    pub fn apply_profile(&mut self) {
        let (poll, max_bytes, max_age) = match self.profile {
            Profile::Fast => (10, 8 << 20, 50),
            Profile::Remote => (300, 64 << 20, 600),
        };
        self.poll_interval.get_or_insert(Duration::from_secs(poll));
        for t in &mut self.targets {
            let f = &mut t.policy.flush;
            f.on.get_or_insert(FlushOn::First);
            f.max_bytes.get_or_insert(max_bytes);
            f.max_age.get_or_insert(Duration::from_secs(max_age));
        }
    }

    pub fn poll(&self) -> Duration {
        self.poll_interval.unwrap_or(Duration::from_secs(10))
    }

    /// The name of this drone.
    pub fn drone_name(&self) -> String {
        self.drone.clone().unwrap_or_else(|| self.instance.clone())
    }

    pub fn validate(&self) -> Result<()> {
        if !valid_name(&self.instance) {
            bail!("instance may use only A-Z, a-z, 0-9, '.', '_' and '-', 1 to 64 characters");
        }
        if !valid_name(&self.drone_name()) {
            bail!("drone may use only A-Z, a-z, 0-9, '.', '_' and '-', 1 to 64 characters");
        }
        if !(1..=8).contains(&self.downloads) {
            bail!("downloads must be 1 to 8");
        }
        if !(1..=100_000).contains(&self.max_rows) {
            bail!("max_rows must be 1 to 100000");
        }
        if !(5 << 20..=1 << 30).contains(&self.part_size) {
            bail!("part_size must be 5MiB to 1GiB (the smallest part a store takes)");
        }
        if self.inline_max == 0 || self.inline_max > self.part_size {
            bail!("inline_max must be above 0 and at most part_size");
        }
        if !(Duration::from_secs(10)..=Duration::from_secs(86400)).contains(&self.run_interval) {
            bail!("run_interval must be 10s to 1d");
        }
        // at least two days: full records come once a day, and the page needs the newest full
        // record and every one after it. Tests may shorten it (`I3CM_SHIPPER_SHORT_RETENTION=1`).
        let floor = if short_retention() { 60 } else { 2 * 86400 };
        if !(Duration::from_secs(floor)..=Duration::from_secs(3650 * 86400)).contains(&self.run_retention) {
            bail!("run_retention must be 2d to 3650d");
        }
        for t in &self.targets {
            t.policy.validate().with_context(|| format!("target {}", t.name))?;
            if t.policy.flush.max_bytes() > self.buffer_budget {
                bail!("target {}: policy.flush.max_bytes is above buffer_budget", t.name);
            }
            if !self.replicas.iter().any(|r| r.name == t.name) {
                t.validate_shipping().with_context(|| format!("target {}", t.name))?;
            }
        }
        let mut names = std::collections::BTreeSet::new();
        if let Some(t) = self.targets.iter().find(|t| !names.insert(t.name.as_str())) {
            bail!("target {} is named twice", t.name);
        }
        if self.trusted_heads_keys.iter().any(|k| self.trusted_ack_keys.contains(k)) {
            bail!("a key is trusted both for head states and for acknowledgements; give each role its own key");
        }
        for r in &self.replicas {
            if !self.targets.iter().any(|t| t.name == r.via) {
                bail!("replica {} goes via {}, which is not a target", r.name, r.via);
            }
            if !self.targets.iter().any(|t| t.name == r.name) {
                bail!("replica {} needs a [[target]] of the same name (its store and retention)", r.name);
            }
        }
        Ok(())
    }

    pub fn target(&self, name: &str) -> Result<&Target> {
        self.targets.iter().find(|t| t.name == name).with_context(|| format!("no target {name}"))
    }

    /// Targets the drone writes to (not the stores of replicas).
    pub fn shipping_targets(&self) -> impl Iterator<Item = &Target> {
        self.targets.iter().filter(|t| !self.replicas.iter().any(|r| r.name == t.name))
    }
}

/// Keys of the file that are fixed in the drone.
pub const DRONE_FIXED: [&str; 4] = ["state_dir", "keys_dir", "signing_key_file", "ca_file"];

/// An address on the way out of a deployment: `https://`, a full host name (no IP address), port
/// 443, no user or password; `path`: a path and query are allowed (a webhook), else not (an S3
/// endpoint).
pub fn check_drone_address(addr: &str, path: bool) -> Result<()> {
    // the address is never shown whole: a webhook may carry a token in its path or query
    let u = reqwest::Url::parse(addr).map_err(|e| anyhow::anyhow!("the address is not valid ({e})"))?;
    let host = u.host_str().unwrap_or_default();
    if u.scheme() != "https" {
        bail!("{} uses {}://; only https:// on port 443 is allowed in the drone", shown(&u), u.scheme());
    }
    if !u.username().is_empty() || u.password().is_some() {
        bail!("an address with user or password is not allowed; put credentials into a secret");
    }
    if host.trim_matches(|c| c == '[' || c == ']').parse::<std::net::IpAddr>().is_ok() {
        bail!("{} names an IP address; the way out of the drone takes host names only", shown(&u));
    }
    if !host.contains('.') {
        bail!("{} is not a full host name", shown(&u));
    }
    if u.port().is_some_and(|p| p != 443) {
        bail!("{} uses port {}; only port 443 is allowed in the drone", shown(&u), u.port().unwrap_or_default());
    }
    if !path && (u.path() != "/" || u.query().is_some() || u.fragment().is_some()) {
        bail!("{} has a path; an endpoint is scheme and host only", shown(&u));
    }
    Ok(())
}

/// An address as it may be shown: scheme, host and port, never path or query (a token may stand there).
fn shown(u: &reqwest::Url) -> String {
    match u.port() {
        Some(p) => format!("{}://{}:{p}", u.scheme(), u.host_str().unwrap_or_default()),
        None => format!("{}://{}", u.scheme(), u.host_str().unwrap_or_default()),
    }
}

/// The certificates of a CA file (PEM). An empty file means none; a missing one too, unless
/// `required`. A file that holds anything but certificates is refused.
pub fn read_ca(path: &Path, required: bool) -> Result<Option<Vec<u8>>> {
    let pem = match std::fs::read(path) {
        Ok(p) => p,
        Err(e) if !required && e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(anyhow::anyhow!("cannot read {}: {e}", path.display())),
    };
    check_ca(&pem).with_context(|| format!("{}", path.display()))
}

/// Check PEM certificates; `None` when there are none (empty, or white space only).
pub fn check_ca(pem: &[u8]) -> Result<Option<Vec<u8>>> {
    if pem.iter().all(|b| b.is_ascii_whitespace()) {
        return Ok(None);
    }
    let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|_| anyhow::anyhow!("not a bundle of PEM certificates"))?;
    let blocks = pem.windows(27).filter(|w| *w == b"-----BEGIN CERTIFICATE-----").count();
    if certs.is_empty() || blocks != certs.len() || pem.windows(11).any(|w| w == b"PRIVATE KEY") {
        bail!("not a bundle of PEM certificates");
    }
    Ok(Some(pem.to_vec()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(h: u32, m: u32) -> DateTime<Utc> {
        chrono::NaiveDate::from_ymd_opt(2026, 11, 29).unwrap().and_hms_opt(h, m, 0).unwrap().and_utc()
    }

    #[test]
    fn durations_and_sizes() {
        assert_eq!(parse_duration("90s").unwrap().as_secs(), 90);
        assert_eq!(parse_duration("15m").unwrap().as_secs(), 900);
        assert_eq!(parse_duration("2d").unwrap().as_secs(), 172800);
        assert_eq!(parse_size("8MiB").unwrap(), 8 << 20);
        assert!(parse_size("8XB").is_err());
    }

    #[test]
    fn flush_rules() {
        let now = at(12, 0);
        let mut p = Policy {
            flush: Flush {
                on: Some(FlushOn::First),
                max_bytes: Some(1000),
                max_age: Some(Duration::from_secs(60)),
            },
            ..Default::default()
        };
        assert!(!p.should_flush(10, Some(now), now, false));
        assert!(p.should_flush(1000, Some(now), now, false), "size first");
        assert!(p.should_flush(10, Some(at(11, 58)), now, false), "time first");
        assert!(!p.should_flush(0, None, now, false), "nothing pending");
        p.flush.on = Some(FlushOn::Size);
        assert!(!p.should_flush(10, Some(at(10, 0)), now, false));
        assert!(p.should_flush(10, Some(now), now, true), "closing chain goes at once");
        p.flush.on = Some(FlushOn::Time);
        assert!(!p.should_flush(5000, Some(now), now, false));
        assert!(p.should_flush(5000, Some(at(11, 0)), now, false));
    }

    #[test]
    fn binary_rules() {
        let mut p = Policy::default();
        assert!(!p.binaries_now(at(12, 0), false));
        assert!(p.binaries_now(at(12, 0), true));
        p.binaries.when = BinariesWhen::Immediately;
        assert!(p.binaries_now(at(12, 0), false));
        p.binaries.when = BinariesWhen::Window;
        p.binaries.window = Some("22:00-06:00".into());
        p.validate().unwrap();
        assert!(p.binaries_now(at(23, 0), false));
        assert!(p.binaries_now(at(5, 59), true));
        assert!(!p.binaries_now(at(6, 0), true));
        assert!(!p.binaries_now(at(12, 0), true));
        p.binaries.window = None;
        assert!(p.validate().is_err());
    }

    const BASE: &str = r#"
instance = "demo"
state_dir = "/tmp/s"
keys_dir = "/tmp/k"
signing_key_file = "/tmp/sig"
[[target]]
name = "inhouse"
tenants = ["7e5a0000-0000-4000-8000-000000000001"]
encrypt = false
[target.s3]
endpoint = "http://minio:9000"
bucket = "b"
access_key_file = "/a"
secret_key_file = "/s"
"#;

    #[test]
    fn profiles_fill_defaults() {
        let c = Config::parse(BASE).unwrap();
        assert_eq!(c.poll().as_secs(), 10);
        assert_eq!(c.targets[0].policy.flush.max_bytes(), 8 << 20);
        assert_eq!(c.targets[0].policy.flush.max_age().as_secs(), 50);
        assert_eq!(
            (c.max_rows, c.downloads, c.inline_max, c.part_size, c.buffer_budget),
            (10_000, 4, 8 << 20, 16 << 20, 128 << 20)
        );
        assert_eq!(c.drone_name(), "demo");
        assert_eq!((c.run_interval.as_secs(), c.run_retention.as_secs()), (300, 30 * 86400));
        let r = Config::parse(&BASE.replace("instance = \"demo\"", "instance = \"demo\"\nprofile = \"remote\"\ndrone = \"d2\"")).unwrap();
        assert_eq!(r.poll().as_secs(), 300);
        assert_eq!(r.targets[0].policy.flush.max_bytes(), 64 << 20);
        assert_eq!(r.targets[0].policy.flush.max_age().as_secs(), 600);
        assert_eq!(r.drone_name(), "d2");
        // a key given on its own wins over the profile
        let o = Config::parse(&format!("{BASE}[target.policy.flush]\nmax_age = \"20s\"\n")).unwrap();
        assert_eq!(o.targets[0].policy.flush.max_age().as_secs(), 20);
        assert_eq!(o.targets[0].policy.flush.max_bytes(), 8 << 20);
        assert!(c.targets[0].takes("7e5a0000-0000-4000-8000-000000000001") && !c.targets[0].takes("7e5a0000-0000-4000-8000-000000000002"));
    }

    #[test]
    fn refused_keys_are_named() {
        let e = format!("{:#}", Config::parse(&BASE.replace("[[target]]", "[source]\nkind = \"dir\"\n[[target]]")).unwrap_err());
        assert!(e.contains("source"), "{e}");
        let e = format!(
            "{:#}",
            Config::parse(&BASE.replace("name = \"inhouse\"", "name = \"inhouse\"\nmandatory = true")).unwrap_err()
        );
        assert!(e.contains("mandatory"), "{e}");
        let e = format!("{:#}", Config::parse(&BASE.replace("state_dir", "colour = 1\nstate_dir")).unwrap_err());
        assert!(e.contains("colour"), "{e}");
        let e = format!(
            "{:#}",
            Config::parse(&BASE.replace(
                "name = \"inhouse\"",
                "name = \"inhouse\"\nscope = \"tenant\"\ntenant = \"7e5a0000-0000-4000-8000-000000000001\""
            ))
            .unwrap_err()
        );
        assert!(e.contains("tenants"), "{e}");
        assert!(Config::parse(&BASE.replace("name = \"inhouse\"", "name = \"In_house\"")).is_err());
        assert!(Config::parse(&BASE.replace("instance = \"demo\"", "instance = \"demo\"\ndownloads = 9")).is_err());
        let ok = Config::parse(&BASE.replace("instance = \"demo\"", "instance = \"demo\"\nrun_interval = \"1m\"\nrun_retention = \"7d\"")).unwrap();
        assert_eq!((ok.run_interval.as_secs(), ok.run_retention.as_secs()), (60, 7 * 86400));
        for bad in [
            "run_interval = \"5s\"",
            "run_interval = \"2d\"",
            "run_retention = \"30s\"",
            "run_retention = \"1d\"",
            "run_retention = \"4000d\"",
        ] {
            let e = format!(
                "{:#}",
                Config::parse(&BASE.replace("instance = \"demo\"", &format!("instance = \"demo\"\n{bad}"))).unwrap_err()
            );
            assert!(e.contains(bad.split(' ').next().unwrap()), "{e}");
        }
    }

    #[test]
    fn drone_addresses_are_https_names_on_443() {
        for ok in ["https://s3.example.org", "https://s3.example.org:443/", "https://S3.Example.org"] {
            check_drone_address(ok, false).unwrap();
        }
        check_drone_address("https://hooks.example.org/a/b?x=1", true).unwrap();
        for bad in [
            "http://s3.example.org",
            "https://s3.example.org:9000",
            "https://192.0.2.1",
            "https://[2001:db8::1]",
            "https://minio",
            "https://user:pw@s3.example.org",
            "https://s3.example.org/bucket",
            "s3.example.org",
        ] {
            assert!(check_drone_address(bad, false).is_err(), "{bad}");
        }
        // an error shows no path or query: a token may stand there; also when it is no address
        for bad in [
            "http://hooks.example.org/t0ken?k=s3cret",
            "https://hooks.example.org:99999/t0ken",
            "hooks.example.org/t0ken",
            "https://u:s3cret@hooks.example.org/t0ken",
        ] {
            let e = format!("{:#}", check_drone_address(bad, true).unwrap_err());
            assert!(!e.contains("t0ken") && !e.contains("s3cret"), "{e}");
        }
    }

    #[test]
    fn ca_bundles() {
        let ca = include_bytes!("../tests/support/test-ca.pem");
        assert_eq!(check_ca(ca).unwrap().as_deref(), Some(&ca[..]));
        let two = [&ca[..], &ca[..]].concat();
        assert!(check_ca(&two).unwrap().is_some());
        assert_eq!(check_ca(b"").unwrap(), None);
        assert_eq!(check_ca(b" \n").unwrap(), None);
        assert!(check_ca(b"hello").is_err());
        assert!(check_ca(b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n").is_err());
        assert!(check_ca(&[&ca[..], b"-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n"].concat()).is_err());
        let d = tempfile::tempdir().unwrap();
        assert_eq!(read_ca(&d.path().join("none"), false).unwrap(), None);
        assert!(read_ca(&d.path().join("none"), true).is_err());
    }

    #[test]
    fn drone_settings() {
        let s = serde_json::json!({"instance": "demo", "target": [{"name": "inhouse", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "b"}}]});
        let c = Config::from_settings(&s, Path::new("/data"), Path::new("/run/secrets/secret.ca-bundle"), Some("backup-1")).unwrap();
        assert_eq!(c.state_dir, Path::new("/data/state"));
        assert_eq!(c.keys_dir, Path::new("/data/keys"));
        assert_eq!(c.signing_key_file, Path::new("/data/signing.key"));
        assert_eq!(c.ca_file.as_deref(), Some(Path::new("/run/secrets/secret.ca-bundle")));
        assert_eq!(c.drone_name(), "backup-1");
        // the account the kernel makes for the drone form of the module
        let f = |n: &str| Config::from_settings(&s, Path::new("/data"), Path::new("/c"), Some(n)).unwrap().drone_name();
        assert_eq!(f("backup:shipper"), "backup.shipper");
        assert_eq!(f("backup:shipper:0a1b2c3d"), "backup.shipper", "a renewed account keeps the name");
        for bad in ["backup shipper", "a:b:c", "a:b:0a1b2c3d:e", &"x".repeat(65)] {
            assert!(Config::from_settings(&s, Path::new("/data"), Path::new("/c"), Some(bad)).is_err(), "{bad}");
        }
        // a name given in the settings is not changed but refused
        let mut b = s.clone();
        b["drone"] = serde_json::json!("backup:shipper");
        assert!(Config::from_settings(&b, Path::new("/data"), Path::new("/c"), None).is_err());
        assert_eq!(c.poll().as_secs(), 10);
        for k in DRONE_FIXED {
            let mut b = s.clone();
            b[k] = serde_json::json!("/x");
            let e = format!("{:#}", Config::from_settings(&b, Path::new("/data"), Path::new("/c"), None).unwrap_err());
            assert!(e.contains(k), "{e}");
        }
        let mut b = s.clone();
        b["target"][0]["s3"]["endpoint"] = serde_json::json!("http://minio:9000");
        assert!(Config::from_settings(&b, Path::new("/data"), Path::new("/c"), None).is_err());
        // by hand plain http stays possible
        assert!(Config::parse(BASE).is_ok());
    }

    #[test]
    fn names_of_instance_and_drone_are_safe() {
        assert!(valid_name("erp-prod_1.a") && !valid_name("") && !valid_name("it's") && !valid_name(&"a".repeat(65)));
        assert!(Config::parse(&BASE.replace("instance = \"demo\"", "instance = \"de mo\"")).is_err());
        assert!(Config::parse(&BASE.replace("instance = \"demo\"", "instance = \"demo\"\ndrone = \"d'1\"")).is_err());
    }
}
