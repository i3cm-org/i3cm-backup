//! Configuration (TOML) and the per-target rules: when contents go, how long entries are
//! collected locally, and when they are passed on (by size, by time, or whichever comes first).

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

#[derive(Debug, Clone, Deserialize)]
pub struct Flush {
    #[serde(default = "flush_on")]
    pub on: FlushOn,
    #[serde(default = "max_bytes", deserialize_with = "de_size")]
    pub max_bytes: u64,
    /// How long entries are collected locally at most before they are passed on.
    #[serde(default = "max_age", deserialize_with = "de_duration")]
    pub max_age: Duration,
}

fn flush_on() -> FlushOn {
    FlushOn::First
}
fn max_bytes() -> u64 {
    8 << 20
}
fn max_age() -> Duration {
    Duration::from_secs(60)
}

impl Default for Flush {
    fn default() -> Self {
        Flush {
            on: flush_on(),
            max_bytes: max_bytes(),
            max_age: max_age(),
        }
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

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Policy {
    #[serde(default)]
    pub flush: Flush,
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
        if self.flush.max_bytes == 0 {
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
        let by_size = pending_bytes >= self.flush.max_bytes;
        let by_time = (now - oldest).to_std().unwrap_or_default() >= self.flush.max_age;
        match self.flush.on {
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
    /// The operator's backup: all chains in one set, each tenant restorable alone.
    #[default]
    Instance,
    /// A tenant's own backup (asked for by its tenant administrator): only its chain.
    Tenant,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Target {
    pub name: String,
    #[serde(default)]
    pub scope: ScopeKind,
    /// With `scope = "tenant"`: the tenant's id (its chain is `t-<id>`).
    #[serde(default)]
    pub tenant: Option<String>,
    /// Seal the sets of this target with their data key (default); `false` stores them plain.
    #[serde(default = "yes")]
    pub encrypt: bool,
    /// age recipients the data key of every new set is wrapped for. Any one of them opens a set;
    /// one removed here no longer sees new sets.
    #[serde(default)]
    pub holders: Vec<String>,
    #[serde(default)]
    pub mandatory: bool,
    /// Operator, place (EU/EEA) and processing agreement, shown to tenant administrators.
    #[serde(default)]
    pub location: String,
    #[serde(default)]
    pub avv: String,
    pub s3: crate::store::S3Config,
    #[serde(default)]
    pub policy: Policy,
}

/// A replica out of house, filled by `replicate` from `via`; its acknowledgements come back
/// through `via`.
#[derive(Debug, Clone, Deserialize)]
pub struct Replica {
    pub name: String,
    pub via: String,
    /// `pull` (default): the replica's host fetches from `via` with `replicate`; the instance
    /// has no route to it. `push`: the in-house side uploads (`run`/`once` of this
    /// configuration, or `replicate` on the in-house mirror host); the replica needs no access
    /// to the in-house target. Acknowledgements come back through `via` in both modes.
    #[serde(default)]
    pub mode: ReplicaMode,
    /// `push`: the key the pusher signs acknowledgements with (role `ack`, listed in
    /// `trusted_ack_keys`, never the instance's key).
    #[serde(default)]
    pub signing_key_file: Option<PathBuf>,
    #[serde(default)]
    pub mandatory: bool,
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
#[serde(tag = "kind", rename_all = "lowercase")]
pub enum SourceConfig {
    Dir { path: PathBuf },
    Pg { url_file: PathBuf, data_dir: Option<PathBuf> },
}

#[derive(Debug, Clone, Deserialize)]
pub struct Alerts {
    #[serde(default)]
    pub webhook: Option<String>,
    #[serde(default = "warn", deserialize_with = "de_duration")]
    pub warn: Duration,
    #[serde(default = "alarm", deserialize_with = "de_duration")]
    pub alarm: Duration,
    /// No signed head state for this long: dead man's switch.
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

#[derive(Debug, Clone, Deserialize)]
pub struct Config {
    /// Name of the instance (only inside signed head states).
    pub instance: String,
    pub state_dir: PathBuf,
    /// Data keys of the sets the shipper writes (`<target>/<set>.key`).
    pub keys_dir: PathBuf,
    pub signing_key_file: PathBuf,
    #[serde(default = "heads_interval", deserialize_with = "de_duration")]
    pub heads_interval: Duration,
    #[serde(default = "poll", deserialize_with = "de_duration")]
    pub poll_interval: Duration,
    pub source: Option<SourceConfig>,
    #[serde(default)]
    pub alerts: Alerts,
    #[serde(default, rename = "target")]
    pub targets: Vec<Target>,
    #[serde(default, rename = "replica")]
    pub replicas: Vec<Replica>,
    /// Public signing keys whose head states are trusted (`replicate`, `watch`, `fetch`), hex.
    #[serde(default)]
    pub trusted_heads_keys: Vec<String>,
    /// Public keys of replicas whose acknowledgements are trusted (in-house shipper), hex. A key
    /// is trusted for one role only: a replica cannot sign head states, the instance cannot sign
    /// acknowledgements.
    #[serde(default)]
    pub trusted_ack_keys: Vec<String>,
}

fn heads_interval() -> Duration {
    Duration::from_secs(300)
}
fn poll() -> Duration {
    Duration::from_secs(2)
}

impl Target {
    /// The one chain of a tenant target.
    pub fn tenant_chain(&self) -> Option<String> {
        match self.scope {
            ScopeKind::Tenant => self.tenant.as_ref().map(|t| format!("t-{t}")),
            ScopeKind::Instance => None,
        }
    }

    /// Whether the target takes a chain (a tenant target also its later epochs).
    pub fn takes(&self, chain: &str) -> bool {
        self.tenant_chain().is_none_or(|c| crate::keys::same_lineage(chain, &c))
    }

    pub fn holder_recipients(&self) -> Result<Vec<crate::crypto::Recipient>> {
        self.holders.iter().map(|h| crate::crypto::parse_recipient(h)).collect()
    }

    /// Checks of a target the shipper writes to.
    pub fn validate_shipping(&self) -> Result<()> {
        if !crate::keys::valid_chain(&self.name) {
            bail!("target name {:?} may use only letters, digits, - and _", self.name);
        }
        match (self.scope, &self.tenant) {
            (ScopeKind::Tenant, None) => bail!("scope = \"tenant\" needs tenant"),
            (ScopeKind::Tenant, Some(t)) if !crate::keys::valid_chain(&format!("t-{t}")) => bail!("invalid tenant {t:?}"),
            // `-e<n>` marks a later epoch of a chain: no tenant id may end like that
            (ScopeKind::Tenant, Some(t)) if t.rsplit_once("-e").is_some_and(|(_, n)| crate::keys::is_epoch(n)) => {
                bail!("tenant {t:?} ends like an epoch marker (-e<n>)")
            }
            (ScopeKind::Instance, Some(_)) => bail!("tenant is only for scope = \"tenant\""),
            _ => {}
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
        let c: Config = toml::from_str(&text).with_context(|| format!("{} is not a valid configuration", path.display()))?;
        for t in &c.targets {
            t.policy.validate().with_context(|| format!("target {}", t.name))?;
            if c.source.is_some() && !c.replicas.iter().any(|r| r.name == t.name) {
                t.validate_shipping().with_context(|| format!("target {}", t.name))?;
            }
        }
        if c.trusted_heads_keys.iter().any(|k| c.trusted_ack_keys.contains(k)) {
            bail!("a key is trusted both for head states and for acknowledgements; give each role its own key");
        }
        for r in &c.replicas {
            match r.mode {
                ReplicaMode::Pull => {
                    if c.targets.iter().any(|t| t.name == r.name) && c.source.is_some() {
                        bail!(
                            "{} is both a target the shipper writes to and a pull replica; a pull replica is filled only by `replicate` on its own host",
                            r.name
                        );
                    }
                }
                ReplicaMode::Push => {
                    if !c.targets.iter().any(|t| t.name == r.name) {
                        bail!("push replica {} needs a [[target]] of the same name (its store and retention)", r.name);
                    }
                    if r.signing_key_file.is_none() {
                        bail!("push replica {} needs signing_key_file (its acknowledgement key)", r.name);
                    }
                }
            }
            if !c.targets.iter().any(|t| t.name == r.via) {
                bail!("replica {} goes via {}, which is not a target", r.name, r.via);
            }
        }
        Ok(c)
    }

    pub fn target(&self, name: &str) -> Result<&Target> {
        self.targets.iter().find(|t| t.name == name).with_context(|| format!("no target {name}"))
    }

    pub fn hash(text: &str) -> String {
        crate::journal::sha256_hex(text.as_bytes())[..16].to_string()
    }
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
                on: FlushOn::First,
                max_bytes: 1000,
                max_age: Duration::from_secs(60),
            },
            ..Default::default()
        };
        assert!(!p.should_flush(10, Some(now), now, false));
        assert!(p.should_flush(1000, Some(now), now, false), "size first");
        assert!(p.should_flush(10, Some(at(11, 58)), now, false), "time first");
        assert!(!p.should_flush(0, None, now, false), "nothing pending");
        p.flush.on = FlushOn::Size;
        assert!(!p.should_flush(10, Some(at(10, 0)), now, false));
        assert!(p.should_flush(10, Some(now), now, true), "closing chain goes at once");
        p.flush.on = FlushOn::Time;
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

    #[test]
    fn config_parses() {
        let c: Config = toml::from_str(
            r#"
instance = "demo"
state_dir = "/tmp/s"
keys_dir = "/tmp/k"
signing_key_file = "/tmp/sig"
[source]
kind = "dir"
path = "/tmp/j"
[[target]]
name = "inhouse"
mandatory = true
[target.s3]
endpoint = "http://minio:9000"
bucket = "b"
access_key_file = "/a"
secret_key_file = "/s"
[target.policy.flush]
on = "size"
max_bytes = "1MiB"
[target.policy.binaries]
when = "window"
window = "22:00-06:00"
[[target]]
name = "tenant-target"
scope = "tenant"
tenant = "0b8f"
encrypt = false
[target.s3]
endpoint = "http://minio:9000"
bucket = "m"
access_key_file = "/a"
secret_key_file = "/s"
[[replica]]
name = "offsite"
via = "inhouse"
"#,
        )
        .unwrap();
        assert_eq!(c.replicas[0].mode, ReplicaMode::Pull);
        assert_eq!(c.targets[1].tenant_chain().as_deref(), Some("t-0b8f"));
        assert!(c.targets[1].takes("t-0b8f") && !c.targets[1].takes("t-other") && c.targets[0].takes("t-x"));
        assert!(c.targets[1].takes("t-0b8f-e2"), "a later epoch of the tenant");
        let mut t = c.targets[1].clone();
        t.tenant = Some("0b8f-e2".into());
        assert!(t.validate_shipping().is_err(), "a tenant id that looks like an epoch");
        t.tenant = Some("7e5a0000-0000-4000-8000-00000000000e".into());
        t.validate_shipping().unwrap();
        t.tenant = Some("7e5a0000-0000-4000-8000-e12345678901".into());
        t.validate_shipping().expect("a UUID ending in e and digits is a tenant");
        c.targets[1].validate_shipping().unwrap();
        assert!(c.targets[0].validate_shipping().is_err(), "encrypted without holders");
        assert_eq!(c.targets[0].policy.flush.on, FlushOn::Size);
        assert_eq!(c.targets[0].policy.flush.max_age.as_secs(), 60);
        assert_eq!(c.targets[0].policy.lock.days, 30);
        assert_eq!(c.replicas[0].via, "inhouse");
    }
}
