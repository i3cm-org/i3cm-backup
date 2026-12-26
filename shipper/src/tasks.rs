//! Tasks for the backup owner. Failures the drone can retry stay with the drone. When a person must
//! act on a target (it is not ready, it is invalid, a new set has no holder, it cannot be written
//! to after the retries), the drone attaches the part type `tasks:Task` to the `backup:Target`,
//! with the message in `subject`, `status: "open"` and the role `backup:owner`; it detaches the
//! part once the cause is gone. Nobody closes a task with a role: only the detach ends it.
//!
//! * **Role.** `tasks` 0.6 (bundled with kernel 0.12.8) has no attribute `role`, and later
//!   ones let only a module's bearer write a role of its module. The drone attaches with the
//!   role first; when the kernel or `tasks` refuses the role (`attribute.unknown` for `role`,
//!   `tasks.role_reserved`, `tasks.role_invalid`), it attaches without, and keeps to that while
//!   it runs (logged once).
//! * **Attaching again** starts a fresh task (`tasks` 0.7 and later clear what the attach does not
//!   write): every value the task needs goes into the attach.
//! * **Detaching** needs the ends of the task part free: links someone made (assignees, a related
//!   object) are ended in the same order, before the detach. An end the kernel names in a refusal
//!   (`reference.type_lost`, an end of a later version of `tasks`) is ended too, and the detach
//!   tried again.
//! * **Only its own tasks:** the drone sets no `origin`. Its own tasks are those with the role
//!   `backup:owner`; without a role, those it attached itself, by the id of the target object,
//!   kept in `state/tasks.json` so that a restart keeps them (a task of an earlier version with
//!   `origin: "backup"` counts as its own too). A task someone else attached to a target stays as
//!   it is (logged once when the drone would have needed the part).
//! * **Closed by a person:** a task whose subject is unchanged stays closed (without a role,
//!   `tasks` lets a person close it); a new cause (another subject) opens it again. A task with a
//!   role cannot be closed: it ends only when the drone detaches it. The drone never closes a
//!   task.
//! * **Reserved part:** a version of `tasks` may refuse a part `tasks:Task` on an object of another
//!   module's type to anyone but that module's bearer (`tasks.part_reserved`). A
//!   drone counts as the bearer only where the kernel registers its account with the module
//!   (`base:Registered`). Otherwise the drone changes no task in that run
//!   (a task attached under an earlier `tasks` stays until a person takes it off) and
//!   tries again after [`RESERVED_PAUSE`] (logged once); the cause stays visible as an alert and
//!   in the records of runs.

use crate::discovery::{ModuleState, TaskPart};
use crate::objects::{self, ApiError, Objects};
use serde_json::json;
use std::collections::BTreeMap;

/// The role named on the tasks.
pub const ROLE: &str = "backup:owner";
/// The reference ends of `tasks:Task` that must be free before it is detached.
pub const TASK_ENDS: [&str; 10] = [
    "assignees",
    "editor",
    "parent",
    "subtasks",
    "series",
    "occurrences",
    "current",
    "currentOf",
    "concerns",
    "escalateTo",
];
/// The origin tasks of an earlier version of the drone carry.
pub const LEGACY_ORIGIN: &str = "backup";
/// After `tasks.part_reserved`, no task is changed for this long.
pub const RESERVED_PAUSE: std::time::Duration = std::time::Duration::from_secs(3600);
/// The longest subject.
const SUBJECT_MAX: usize = 300;

/// What the drone did to a task (for the log and the tests).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Done {
    Attached { target: String, role: bool },
    Updated { target: String },
    Detached { target: String, unlinked: Vec<String> },
    Failed { target: String, error: String },
}

/// The drone's tasks while it runs.
#[derive(Debug, Default)]
pub struct Tasks {
    /// Whether a role is taken: unknown until the first attach.
    pub role: Option<bool>,
    /// Targets whose foreign task was logged.
    foreign: std::collections::BTreeSet<String>,
    /// The target objects the drone attached a task to (kept on the volume).
    pub own: std::collections::BTreeSet<String>,
    /// Where `own` is kept (`state/tasks.json`); none in a test without a volume.
    file: Option<std::path::PathBuf>,
    /// `tasks.part_reserved` came: no task is changed before this time.
    pub reserved_until: Option<chrono::DateTime<chrono::Utc>>,
    reserved_logged: bool,
    /// Own ids whose objects the last reading did not list (dropped after a second such reading).
    missing: std::collections::BTreeSet<String>,
}

#[derive(serde::Serialize, serde::Deserialize, Default)]
struct OwnFile {
    #[serde(default)]
    attached: std::collections::BTreeSet<String>,
}

/// Whether a refusal is about the role, by its error id: the attribute `role` is unknown (`tasks`
/// before 0.7), or only the module's bearer may write it (a kernel that does not register the drone with its module).
pub fn refuses_role(e: &ApiError) -> bool {
    match e.id() {
        "attribute.unknown" => e.attribute() == Some("role"),
        "tasks.role_reserved" | "tasks.role_invalid" => true,
        _ => false,
    }
}

fn subject(s: &str) -> String {
    let one_line = s.replace(['\n', '\r'], " ");
    if one_line.chars().count() > SUBJECT_MAX {
        one_line.chars().take(SUBJECT_MAX).collect::<String>() + "…"
    } else {
        one_line
    }
}

impl Tasks {
    /// The drone's tasks with the ids it attached kept in `state/tasks.json` below `state_dir`.
    pub fn load(state_dir: &std::path::Path) -> Tasks {
        let file = state_dir.join("tasks.json");
        let own = std::fs::read(&file)
            .ok()
            .and_then(|d| serde_json::from_slice::<OwnFile>(&d).ok())
            .map(|f| f.attached)
            .unwrap_or_default();
        Tasks {
            own,
            file: Some(file),
            ..Default::default()
        }
    }

    fn save(&self) {
        let Some(f) = &self.file else { return };
        let body = OwnFile { attached: self.own.clone() };
        match serde_json::to_vec_pretty(&body) {
            Ok(d) => {
                if let Err(e) = crate::state::write_atomic(f, &d) {
                    tracing::warn!("the drone's tasks: {e:#}");
                }
            }
            Err(e) => tracing::warn!("the drone's tasks: {e}"),
        }
    }

    /// Whether the task on a target object is the drone's own.
    pub fn is_own(&self, object: &str, t: &TaskPart) -> bool {
        t.role.as_deref() == Some(ROLE) || t.origin.as_deref() == Some(LEGACY_ORIGIN) || self.own.contains(object)
    }

    /// Bring the tasks on the target objects in line with `want` (target name → message): attach,
    /// update the message, or detach. What was done, one entry per change.
    pub async fn sync(&mut self, objects: &Objects, module: &mut ModuleState, want: &BTreeMap<String, String>, now: chrono::DateTime<chrono::Utc>) -> Vec<Done> {
        let mut out = vec![];
        if self.reserved_until.is_some_and(|t| now < t) {
            return out;
        }
        if self.reserved_until.take().is_some() {
            // after the pause the role is tried again (a kernel may have been updated meanwhile)
            self.role = None;
        }
        let before = self.own.clone();
        // an object that is gone takes its id along: only after two readings in a row that list
        // target objects without it (an empty or unreadable reading keeps every id)
        if !module.unreadable && !module.targets.is_empty() {
            let absent: std::collections::BTreeSet<String> = self.own.iter().filter(|id| !module.targets.values().any(|o| &o.id == *id)).cloned().collect();
            let missing = std::mem::take(&mut self.missing);
            self.own.retain(|id| !(absent.contains(id) && missing.contains(id)));
            self.missing = absent;
        }
        let foreign: std::collections::BTreeSet<String> = module
            .targets
            .iter()
            .filter(|(_, o)| o.task.as_ref().is_some_and(|t| !self.is_own(&o.id, t)))
            .map(|(n, _)| n.clone())
            .collect();
        self.foreign.retain(|n| foreign.contains(n));
        for (name, obj) in module.targets.iter_mut() {
            let want = want.get(name).map(|s| subject(s));
            if foreign.contains(name) {
                // someone else's task: the part type cannot be attached twice, so the drone's
                // message waits until that task is detached
                if want.is_some() && self.foreign.insert(name.clone()) {
                    tracing::warn!(target = %name, "the target carries a task the drone did not attach; it is left as it is, and the drone's message waits");
                }
                continue;
            }
            let r = match (&want, &obj.task) {
                (Some(s), None) => match self.attach(objects, &obj.id, s).await {
                    // attached by an earlier try whose answer was lost: the next reading sees it
                    Err(e) if e.id() == "type.attached" => {
                        // with the role the next reading tells whose it is; without, it is taken
                        // as the drone's (an earlier answer lost)
                        if self.role != Some(true) {
                            self.own.insert(obj.id.clone());
                        }
                        Ok(Done::Updated { target: name.clone() })
                    }
                    r => r.map(|role| {
                        self.own.insert(obj.id.clone());
                        Done::Attached { target: name.clone(), role }
                    }),
                },
                (Some(s), Some(t)) if &t.subject != s => {
                    let mut v = json!({"subject": s});
                    // a task with a role is never closed; without one a person may have closed it
                    if t.role.is_none() && matches!(t.status.as_str(), "done" | "cancelled") {
                        v["status"] = json!("open");
                    }
                    objects
                        .order(vec![json!({"op": "update", "id": obj.id, "types": {objects::TASK: v}})])
                        .await
                        .map(|_| Done::Updated { target: name.clone() })
                }
                (None, Some(_)) => match detach(objects, &obj.id).await {
                    Err(e) if e.id() == "type.not_attached" => Ok(Done::Detached {
                        target: name.clone(),
                        unlinked: vec![],
                    }),
                    r => r.map(|unlinked| Done::Detached { target: name.clone(), unlinked }),
                },
                _ => continue,
            };
            if matches!(r, Ok(Done::Detached { .. })) {
                self.own.remove(&obj.id);
            }
            match r {
                Ok(d) => {
                    match &d {
                        Done::Attached { role, .. } => tracing::info!(target = %name, role, "task attached to the target"),
                        Done::Updated { .. } => tracing::info!(target = %name, "task on the target updated"),
                        Done::Detached { .. } => tracing::info!(target = %name, "task detached from the target: the cause is gone"),
                        Done::Failed { .. } => {}
                    }
                    let old = obj.task.clone().filter(|_| matches!(d, Done::Updated { .. }));
                    let role = match &d {
                        Done::Attached { role, .. } => role.then(|| ROLE.to_string()),
                        _ => old.as_ref().and_then(|t| t.role.clone()),
                    };
                    obj.task = want.map(|s| TaskPart {
                        subject: s,
                        status: old
                            .map(|t| t.status)
                            .filter(|x| !matches!(x.as_str(), "done" | "cancelled"))
                            .unwrap_or_else(|| "open".into()),
                        origin: None,
                        role,
                    });
                    out.push(d);
                }
                Err(e) if e.id() == "tasks.part_reserved" => {
                    if !self.reserved_logged {
                        self.reserved_logged = true;
                        tracing::warn!(target = %name, "the module tasks refuses the drone a task on backup:Target ({e}); the kernel does not count the drone as the bearer of its module. No task is attached; the alerts stay visible in the records of runs. Tried again every hour");
                    }
                    self.reserved_until = Some(now + chrono::Duration::from_std(RESERVED_PAUSE).unwrap_or_default());
                    out.push(Done::Failed {
                        target: name.clone(),
                        error: e.to_string(),
                    });
                    break;
                }
                Err(e) => {
                    tracing::warn!(target = %name, "task on the target: {e}");
                    out.push(Done::Failed {
                        target: name.clone(),
                        error: e.to_string(),
                    });
                }
            }
        }
        if self.own != before {
            self.save();
        }
        out
    }

    /// Attach the task; whether with the role.
    async fn attach(&mut self, objects: &Objects, id: &str, subject: &str) -> Result<bool, ApiError> {
        let op = |role: bool| {
            let mut v = json!({"subject": subject, "status": "open"});
            if role {
                v["role"] = json!(ROLE);
            }
            json!({"op": "attach", "id": id, "type": objects::TASK, "values": v})
        };
        if self.role != Some(false) {
            match objects.order(vec![op(true)]).await {
                Ok(_) => {
                    self.role = Some(true);
                    return Ok(true);
                }
                Err(e) if refuses_role(&e) => {
                    tracing::warn!("the kernel or the module tasks refuses the role {ROLE} on a task ({e}); tasks are attached without a role while the drone runs");
                    self.role = Some(false);
                }
                Err(e) => return Err(e),
            }
        }
        objects.order(vec![op(false)]).await.map(|_| false)
    }
}

/// Detach the task, its linked ends ended first in the same order: the ends ended.
async fn detach(objects: &Objects, id: &str) -> Result<Vec<String>, ApiError> {
    let mut ops = vec![];
    let mut unlinked = vec![];
    for end in TASK_ENDS {
        match objects.linked(id, end).await {
            Ok(true) => {
                ops.push(json!({"op": "unlink", "id": id, "end": end}));
                unlinked.push(end.to_string());
            }
            Ok(false) => {}
            // an end this version of tasks does not have holds nothing
            Err(ApiError::Refused { .. }) => {}
            Err(e) => return Err(e),
        }
    }
    // an end the list does not know (a later version of tasks): the kernel names it
    for _ in 0..3 {
        let mut all = ops.clone();
        all.push(json!({"op": "detach", "id": id, "type": objects::TASK}));
        match objects.order(all).await {
            Ok(_) => return Ok(unlinked),
            Err(e) => {
                let new: Vec<String> = e.lost_ends().into_iter().filter(|x| !unlinked.contains(x)).collect();
                if new.is_empty() {
                    return Err(e);
                }
                for end in new {
                    ops.push(json!({"op": "unlink", "id": id, "end": end}));
                    unlinked.push(end);
                }
            }
        }
    }
    Err(ApiError::Source(crate::source::SourceError::Other("the task's ends could not be freed".into())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_of_the_role() {
        let r = |status, id: &str, body| ApiError::Refused { status, id: id.into(), body };
        assert!(refuses_role(&r(
            400,
            "attribute.unknown",
            json!({"error_id": "attribute.unknown", "params": {"type": "tasks:Task", "attribute": "role"}})
        )));
        assert!(!refuses_role(&r(
            400,
            "attribute.unknown",
            json!({"error_id": "attribute.unknown", "params": {"attribute": "origin"}})
        )));
        assert!(refuses_role(&r(422, "tasks.role_reserved", json!({"error_id": "tasks.role_reserved"}))));
        assert!(refuses_role(&r(422, "tasks.role_invalid", json!({"error_id": "tasks.role_invalid"}))));
        assert!(!refuses_role(&r(404, "rights.denied", json!({"error_id": "rights.denied"}))));
    }

    #[test]
    fn subjects_are_one_line_and_bounded() {
        assert_eq!(subject("a\nb"), "a b");
        assert_eq!(subject(&"x".repeat(400)).chars().count(), SUBJECT_MAX + 1);
    }
}
