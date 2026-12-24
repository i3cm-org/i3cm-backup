//! Targets and holders as objects of the module `backup`.
//!
//! When the module is installed in the operator tenant (its room `backup` exists and the type
//! `backup:Target` is known), the drone takes its targets from the `backup:Target` objects in that
//! room, with the recipients of the `backup:Holder` objects at their end `holders`, read every
//! 60 s with the configuration. The object form maps to the form of the file:
//!
//! | object | file |
//! |---|---|
//! | `name`, `scope`, `tenants`, `location`, `avv` | the same |
//! | `endpoint`, `bucket`, `prefix` | `s3.endpoint`, `s3.bucket`, `s3.prefix` |
//! | `plaintext` | `encrypt = !plaintext` |
//! | `virtualHost` | `s3.path_style = !virtualHost` |
//! | `holders` (ends) | `holders`, the `recipient` of each holder |
//! | `policy` (JSON text) | `[target.policy]` |
//!
//! What the kernel cannot check, the drone checks here: the name, `https://` with a host name on
//! port 443, `tenants` only with `scope = "instance"`, the operator tenant holds instance targets
//! only, the policy within its limits, at most five targets. An object that fails makes only its
//! own target invalid (`backup.config_invalid` for it); the other targets run.
//!
//! **Precedence.** With the module, targets of the operator tenant come from objects only. The
//! instance and tenant targets of `base:settings` are ignored, with a hint; the stores of replicas
//! stay there. Tenant targets come from the tenants' change streams ([`crate::tenant_targets`]).
//! Without the module the targets come from `base:settings`, as before.

use crate::config::{Config, Policy, ScopeKind, Target};
use crate::deploy::ConfigError;
use crate::objects::{self, ApiError, Objects};
use crate::source::SourceError;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

/// The most targets per tenant.
pub const TARGETS_MAX: usize = 5;
/// The most targets read (more are not looked at; the sixth is refused anyway).
pub const READ_MAX: usize = 100;
/// The most holders of one target.
pub const HOLDERS_MAX: usize = 50;

/// A tasks part as read on a target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskPart {
    pub subject: String,
    pub status: String,
    /// Set by an earlier version of the drone (`backup`), or by someone else.
    pub origin: Option<String>,
    /// `backup:owner` on the drone's tasks where the role is taken.
    pub role: Option<String>,
}

/// A `backup:Target` object the drone read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetObject {
    pub id: String,
    /// The task attached to it, if any.
    pub task: Option<TaskPart>,
}

/// What the drone knows of the module in the operator tenant.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModuleState {
    /// The id of the room `backup`.
    pub room: String,
    /// The target objects, by target name (an object without a usable name by its id).
    pub targets: BTreeMap<String, TargetObject>,
    /// Target objects that cannot be used, and why.
    pub invalid: BTreeMap<String, String>,
    /// Notes for `status` and the records of runs.
    pub hints: Vec<String>,
    /// No target object was readable: the instance targets of `base:settings` keep running.
    pub unreadable: bool,
    /// Alerts of the drone about the module (`backup.config_invalid`), by key.
    pub alerts: BTreeMap<String, String>,
}

fn text(a: &Value, k: &str) -> Result<Option<String>, String> {
    match &a[k] {
        Value::Null => Ok(None),
        Value::String(s) if s.trim().is_empty() => Ok(None),
        Value::String(s) => Ok(Some(s.clone())),
        _ => Err(format!("{k} is not text")),
    }
}

fn flag(a: &Value, k: &str) -> Result<bool, String> {
    match &a[k] {
        Value::Null => Ok(false),
        Value::Bool(b) => Ok(*b),
        _ => Err(format!("{k} is not true or false")),
    }
}

/// The limits of a policy given in an object: `flush.max_bytes` 1 MiB to 64 MiB and at most
/// `buffer_budget`, `flush.max_age` 10 s to 1 h, `lock.days` 7 to 400, `set.max_age` at least
/// one day.
pub fn check_limits(p: &Policy, buffer_budget: u64) -> Result<(), String> {
    if let Some(b) = p.flush.max_bytes
        && (!(1 << 20..=64 << 20).contains(&b) || b > buffer_budget)
    {
        return Err("policy.flush.max_bytes must be 1MiB to 64MiB and at most buffer_budget".into());
    }
    if let Some(a) = p.flush.max_age
        && !(Duration::from_secs(10)..=Duration::from_secs(3600)).contains(&a)
    {
        return Err("policy.flush.max_age must be 10s to 1h".into());
    }
    if !(7..=400).contains(&p.lock.days) {
        return Err("policy.lock.days must be 7 to 400".into());
    }
    if p.set.max_age.is_some_and(|a| a < Duration::from_secs(86400)) {
        return Err("policy.set.max_age must be at least 1d".into());
    }
    Ok(())
}

/// The target of a `backup:Target` object of the operator tenant: its attributes, and the
/// recipients of its holders. The error says what is wrong, never a secret (there is none in the
/// object).
pub fn target_of(a: &Value, recipients: &[String], buffer_budget: u64) -> Result<Target, String> {
    let name = text(a, "name")?.ok_or("name is missing")?;
    if !crate::keys::valid_name(&name) {
        return Err(format!("name {name:?} may use only a-z, 0-9 and -, 1 to 40 characters"));
    }
    match text(a, "scope")?.as_deref() {
        Some("instance") | None => {}
        Some("tenant") => {
            return Err("scope is tenant: a target in the operator tenant backs up the instance (scope instance); a tenant's own target lies in that tenant".into());
        }
        Some(s) => return Err(format!("scope {s:?} is neither instance nor tenant")),
    }
    let tenants = match &a["tenants"] {
        Value::Null => vec![],
        Value::Array(l) => l
            .iter()
            .map(|t| t.as_str().map(String::from).ok_or("tenants holds something that is not text"))
            .collect::<Result<Vec<_>, _>>()?,
        _ => return Err("tenants is not a list".into()),
    };
    let endpoint = text(a, "endpoint")?.ok_or("endpoint is missing")?;
    crate::config::check_drone_address(&endpoint, false).map_err(|e| format!("endpoint: {e:#}"))?;
    let bucket = text(a, "bucket")?.ok_or("bucket is missing")?;
    let policy: Policy = match text(a, "policy")? {
        None => Policy::default(),
        Some(p) => serde_json::from_str(&p).map_err(|e| format!("policy is not valid: {e}"))?,
    };
    check_limits(&policy, buffer_budget)?;
    policy.validate().map_err(|e| format!("policy: {e:#}"))?;
    let encrypt = !flag(a, "plaintext")?;
    if encrypt && recipients.is_empty() {
        return Err("the target is encrypted and names no holder: a new set cannot begin without one (add a holder, or tick plaintext)".into());
    }
    let t = Target {
        name,
        scope: ScopeKind::Instance,
        tenant: None,
        tenants,
        encrypt,
        holders: dedup(recipients),
        location: text(a, "location")?.unwrap_or_default(),
        avv: text(a, "avv")?.unwrap_or_default(),
        s3: crate::store::S3Config {
            endpoint,
            region: "us-east-1".into(),
            bucket,
            prefix: text(a, "prefix")?.unwrap_or_default(),
            access_key_file: None,
            secret_key_file: None,
            path_style: !flag(a, "virtualHost")?,
        },
        policy,
    };
    t.validate_shipping().map_err(|e| format!("{e:#}"))?;
    Ok(t)
}

/// The recipients once each (two holders may name the same key), in their order.
pub fn dedup(recipients: &[String]) -> Vec<String> {
    let mut seen = std::collections::BTreeSet::new();
    recipients.iter().map(|r| r.trim().to_string()).filter(|r| seen.insert(r.clone())).collect()
}

/// Read the module: `None` when it is not installed in the operator tenant (no room `backup`, or
/// the type unknown). A refusal of the drone's right is a configuration that is not allowed; an
/// unreachable kernel is no configuration now.
pub async fn read(objects: &Objects, buffer_budget: u64) -> Result<Option<(ModuleState, Vec<Target>)>, ConfigError> {
    let rooms = match objects.rooms().await {
        Ok(r) => r,
        // a kernel without the route has no module rooms
        Err(ApiError::Refused { status: 404, .. }) => return Ok(None),
        Err(e) => return Err(api_error(e)),
    };
    let Some(room) = rooms.get(objects::ROOM).cloned() else { return Ok(None) };
    let ids = match objects.list(objects::TARGET, "", READ_MAX).await {
        Ok((ids, _)) => ids,
        // the room is there, the type is not: the module is not active
        Err(ApiError::Refused { id, .. }) if id == "type.unknown" => return Ok(None),
        Err(e) => return Err(api_error(e)),
    };
    let mut state = ModuleState {
        room: room.clone(),
        ..Default::default()
    };
    if ids.is_empty() {
        state.unreadable = true;
        return Ok(Some((state, vec![])));
    }
    let mut found: Vec<(String, String, Target)> = vec![];
    let objs = objects.batch_all(&ids).await.map_err(api_error)?;
    for o in &objs {
        let Some(id) = o["id"].as_str().map(String::from) else { continue };
        let Some(a) = objects::part(o, objects::TARGET) else { continue };
        let task = objects::part(o, objects::TASK).map(|t| TaskPart {
            subject: t["subject"].as_str().unwrap_or_default().to_string(),
            status: t["status"].as_str().unwrap_or_default().to_string(),
            origin: t["origin"].as_str().map(String::from),
            role: t["role"].as_str().map(String::from),
        });
        // the name under which the target is known: its own when usable, else the object's id
        let key = a["name"]
            .as_str()
            .filter(|n| crate::keys::valid_name(n))
            .map(String::from)
            .unwrap_or_else(|| format!("object-{id}"));
        if state.targets.contains_key(&key) {
            state.invalid.insert(format!("object-{id}"), format!("the name {key} is taken by another target"));
            continue;
        }
        state.targets.insert(key.clone(), TargetObject { id: id.clone(), task });
        // `rooms` names only the rooms the reader may read; the drone's profile gives rights on
        // the module's types, not on the room itself, so an empty list cannot be checked
        let rooms: Vec<&str> = o["rooms"].as_array().map(|r| r.iter().filter_map(|x| x.as_str()).collect()).unwrap_or_default();
        if !rooms.is_empty() && !rooms.contains(&room.as_str()) {
            state
                .invalid
                .insert(key, "the object does not lie in the room backup; the drone reads targets there only".into());
            continue;
        }
        let holder_ids = match objects.ends(&id, "holders", HOLDERS_MAX + 1).await {
            Ok(h) => h,
            Err(e @ ApiError::Source(_)) => return Err(api_error(e)),
            Err(e) => {
                state.invalid.insert(key, format!("its holders cannot be read ({e})"));
                continue;
            }
        };
        if holder_ids.len() > HOLDERS_MAX {
            state.invalid.insert(key, format!("more than {HOLDERS_MAX} holders"));
            continue;
        }
        let holders = objects.batch_all(&holder_ids).await.map_err(api_error)?;
        let mut recipients = vec![];
        let mut bad = None;
        for h in &holder_ids {
            let r = holders
                .iter()
                .find(|x| x["id"].as_str() == Some(h.as_str()))
                .and_then(|x| objects::part(x, objects::HOLDER))
                .and_then(|p| p["recipient"].as_str());
            match r {
                Some(r) if crate::crypto::parse_recipient(r).is_ok() => recipients.push(r.trim().to_string()),
                Some(_) => bad = Some(format!("holder {h} has no valid age recipient")),
                None => bad = Some(format!("holder {h} cannot be read")),
            }
        }
        if let Some(b) = bad {
            state.invalid.insert(key, b);
            continue;
        }
        match target_of(a, &recipients, buffer_budget) {
            Ok(t) => found.push((o["created_at"].as_str().unwrap_or_default().to_string(), id, t)),
            Err(why) => {
                state.invalid.insert(key, why);
            }
        }
    }
    // the sixth target and those after it, in the order they were created
    found.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
    let mut targets = vec![];
    for (i, (_, _, t)) in found.into_iter().enumerate() {
        if i >= TARGETS_MAX {
            state.invalid.insert(
                t.name.clone(),
                format!("more than {TARGETS_MAX} targets in the tenant; this one was created after the fifth"),
            );
        } else {
            targets.push(t);
        }
    }
    Ok(Some((state, targets)))
}

/// Put the targets of the module into a configuration from `base:settings`: the instance targets
/// of the settings go (a hint names them), the stores of replicas and tenant targets stay. A
/// target of the module whose name the settings keep is invalid.
pub fn merge(cfg: &mut Config, state: &mut ModuleState, targets: Vec<Target>) {
    if state.unreadable {
        // the module before its first target, or the drone without the profile: the backup of
        // the settings goes on, and the operator learns why the objects are not used
        state.alerts.insert(
            "module-unreadable".into(),
            "the module backup is installed but no backup:Target is readable (create targets in the room backup, and assign the profile backup:drone to the drone account at the root of the operator tenant); the instance targets of base:settings keep running".into(),
        );
        cfg.apply_profile();
        if cfg.shipping_targets().next().is_none() {
            state.alerts.insert("nothing-runs".into(), "no target runs: the drone backs up nothing".into());
        }
        return;
    }
    let replicas: BTreeSet<String> = cfg.replicas.iter().map(|r| r.name.clone()).collect();
    let mut ignored = vec![];
    cfg.targets.retain(|t| {
        let keep = replicas.contains(&t.name) || t.scope == ScopeKind::Tenant;
        if !keep {
            ignored.push(t.name.clone());
        }
        keep
    });
    if !ignored.is_empty() {
        state.hints.push(format!(
            "the module backup is installed: targets come from backup:Target objects; the instance targets of base:settings are ignored ({})",
            ignored.join(", ")
        ));
    }
    let kept: BTreeSet<String> = cfg.targets.iter().map(|t| t.name.clone()).collect();
    for t in targets {
        if kept.contains(&t.name) {
            state
                .invalid
                .insert(t.name.clone(), "base:settings names a replica store or tenant target of this name".into());
        } else {
            cfg.targets.push(t);
        }
    }
    // a replica whose `via` went with the ignored targets cannot run
    let names: BTreeSet<String> = cfg.targets.iter().map(|t| t.name.clone()).collect();
    let dropped: Vec<String> = cfg.replicas.iter().filter(|r| !names.contains(&r.via)).map(|r| r.name.clone()).collect();
    if !dropped.is_empty() {
        state.hints.push(format!("replicas left out, their target is not there: {}", dropped.join(", ")));
        cfg.replicas.retain(|r| names.contains(&r.via));
        cfg.targets.retain(|t| !dropped.contains(&t.name));
    }
    cfg.apply_profile();
    if cfg.shipping_targets().next().is_none() {
        let why = if ignored.is_empty() {
            "no target runs: no backup:Target object is valid".to_string()
        } else {
            format!(
                "no target runs: no backup:Target object is valid, and the instance targets of base:settings are ignored while the module is installed ({})",
                ignored.join(", ")
            )
        };
        state.alerts.insert("nothing-runs".into(), why);
    }
}

fn api_error(e: ApiError) -> ConfigError {
    match e {
        ApiError::Source(e @ SourceError::Unauthorized(_)) => ConfigError::Refused(e),
        ApiError::Source(e) => ConfigError::Unavailable(format!("the module backup: {e}")),
        ApiError::Refused { status: 403, .. } | ApiError::Refused { status: 404, .. } if e.id().starts_with("rights.") => ConfigError::Invalid(format!(
            "the targets of the module backup cannot be read ({e}): assign the profile backup:drone to the drone account at the root of the operator tenant"
        )),
        e => ConfigError::Invalid(format!("the targets of the module backup cannot be read ({e})")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const R: &str = "age1ql3z7hjy54pw3hyww5ayyfg7zqgvc7w3j2elw8zmrj2kg5sfn9aqmcac8p";

    fn obj() -> Value {
        json!({"name": "inhouse", "scope": "instance", "endpoint": "https://s3.example.org", "bucket": "b"})
    }

    #[test]
    fn the_object_form_maps_to_the_file_form() {
        let t = target_of(&obj(), &[R.into()], 128 << 20).unwrap();
        assert!(t.encrypt && t.s3.path_style && t.holders == vec![R.to_string()]);
        assert_eq!((t.s3.endpoint.as_str(), t.s3.bucket.as_str(), t.s3.prefix.as_str()), ("https://s3.example.org", "b", ""));
        let mut a = obj();
        a["plaintext"] = json!(true);
        a["virtualHost"] = json!(true);
        a["prefix"] = json!("erp/");
        a["tenants"] = json!(["7e5a0000-0000-4000-8000-000000000001"]);
        a["location"] = json!("rack 2");
        a["policy"] = json!(r#"{"lock": {"days": 30}, "flush": {"max_age": "20s"}}"#);
        let t = target_of(&a, &[], 128 << 20).unwrap();
        assert!(!t.encrypt && !t.s3.path_style);
        assert_eq!(t.s3.prefix, "erp/");
        assert_eq!(t.tenants.len(), 1);
        assert_eq!(t.location, "rack 2");
        assert_eq!(t.policy.lock.days, 30);
        assert_eq!(t.policy.flush.max_age().as_secs(), 20);
        // false is the safe default of both switches
        a["plaintext"] = json!(false);
        a["virtualHost"] = json!(false);
        let t = target_of(&a, &[R.into()], 128 << 20).unwrap();
        assert!(t.encrypt && t.s3.path_style);
    }

    #[test]
    fn what_the_kernel_cannot_check_is_refused() {
        let bad = |k: &str, v: Value| {
            let mut a = obj();
            a[k] = v;
            target_of(&a, &[R.into()], 128 << 20).unwrap_err()
        };
        assert!(bad("name", json!("In_house")).contains("name"));
        assert!(bad("endpoint", json!("http://s3.example.org")).contains("https"));
        assert!(bad("endpoint", json!("https://s3.example.org:9000")).contains("port"));
        assert!(bad("endpoint", json!("https://192.0.2.1")).contains("IP"));
        assert!(bad("scope", json!("tenant")).contains("scope"));
        assert!(bad("policy", json!("{not json")).contains("policy"));
        assert!(bad("policy", json!(r#"{"colour": 1}"#)).contains("policy"));
        assert!(bad("policy", json!(r#"{"lock": {"days": 1}}"#)).contains("lock.days"));
        assert!(bad("policy", json!(r#"{"lock": {"days": 401}}"#)).contains("lock.days"));
        assert!(bad("policy", json!(r#"{"flush": {"max_bytes": "512KiB"}}"#)).contains("max_bytes"));
        assert!(bad("policy", json!(r#"{"flush": {"max_bytes": "65MiB"}}"#)).contains("max_bytes"));
        assert!(bad("policy", json!(r#"{"flush": {"max_age": "5s"}}"#)).contains("max_age"));
        assert!(bad("policy", json!(r#"{"flush": {"max_age": "2h"}}"#)).contains("max_age"));
        assert!(bad("policy", json!(r#"{"set": {"max_age": "12h"}}"#)).contains("set.max_age"));
        assert!(bad("tenants", json!(["not a tenant!"])).contains("tenant"));
        assert!(bad("bucket", json!(null)).contains("bucket"));
        // within the budget of the drone
        let mut a = obj();
        a["policy"] = json!(r#"{"flush": {"max_bytes": "32MiB"}}"#);
        assert!(target_of(&a, &[R.into()], 16 << 20).unwrap_err().contains("buffer_budget"));
        // an encrypted target needs a holder: a new set cannot begin without one
        assert!(target_of(&obj(), &[], 128 << 20).unwrap_err().contains("holder"));
    }

    #[test]
    fn module_targets_take_precedence_over_the_settings() {
        let s = json!({"instance": "demo",
            "target": [{"name": "old", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "o"}},
                       {"name": "offsite", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "r"}}],
            "replica": [{"name": "offsite", "via": "old"}]});
        let mut cfg = Config::from_settings(&s, std::path::Path::new("/data"), std::path::Path::new("/c"), None).unwrap();
        let mut st = ModuleState::default();
        let t = target_of(&obj(), &[R.into()], 128 << 20).unwrap();
        merge(&mut cfg, &mut st, vec![t]);
        let names: Vec<&str> = cfg.targets.iter().map(|t| t.name.as_str()).collect();
        // the instance target of the settings goes, and with it the replica filled from it
        assert_eq!(names, vec!["inhouse"]);
        assert!(cfg.replicas.is_empty());
        assert!(st.hints.iter().any(|h| h.contains("ignored (old)")), "{:?}", st.hints);
        assert!(st.hints.iter().any(|h| h.contains("offsite")), "{:?}", st.hints);
        assert_eq!(cfg.targets[0].policy.flush.max_age().as_secs(), 50, "the profile fills the policy");
        cfg.validate().unwrap();
    }
}
