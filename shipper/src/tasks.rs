//! Tasks for the backup owner. Failures the drone can retry stay with the drone. When a person must
//! act on a target (it is not ready, it is invalid, a new set has no holder, it cannot be written
//! to after the retries), the drone attaches the part type `tasks:Task` to the `backup:Target`,
//! with the message in `subject`, `status: "open"` and the role `backup:owner`; it detaches the
//! part once the cause is gone. Nobody closes a task with a role: only the detach ends it.
//!
//! * **Role.** `tasks` 0.6 (bundled with kernel 0.12.8) has no attribute `role`, and before kernel
//!   0.12.9 only a module's carrier may write a role of its module. The drone attaches with the
//!   role first; when the kernel or `tasks` refuses the role (`attribute.unknown` for `role`,
//!   `tasks.role_reserved`, `tasks.role_invalid`), it attaches without, and keeps to that while
//!   it runs (logged once).
//! * **Attaching again** starts a fresh task (`tasks` 0.7 and later clear what the attach does not
//!   write): every value the task needs goes into the attach.
//! * **Detaching** needs the ends of the task part free: links someone made (assignees, a related
//!   object) are ended in the same order, before the detach. An end the kernel names in a refusal
//!   (`reference.type_lost`, an end of a later version of `tasks`) is ended too, and the detach
//!   tried again.
//! * **Only its own tasks:** the drone writes `origin: "backup"` and touches only parts with that
//!   origin. A task someone else attached to a target stays as it is (logged once when the drone
//!   would have needed the part).
//! * **Closed by a person:** a task whose subject is unchanged stays closed (without a role,
//!   `tasks` lets a person close it); a new cause (another subject) opens it again.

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
/// The origin of the drone's tasks.
pub const ORIGIN: &str = "backup";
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
}

/// Whether a refusal is about the role, by its error id: the attribute `role` is unknown (`tasks`
/// before 0.7), or only the module's carrier may write it (kernel before 0.12.9).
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
    /// Bring the tasks on the target objects in line with `want` (target name → message): attach,
    /// update the message, or detach. What was done, one entry per change.
    pub async fn sync(&mut self, objects: &Objects, module: &mut ModuleState, want: &BTreeMap<String, String>) -> Vec<Done> {
        let mut out = vec![];
        self.foreign
            .retain(|n| module.targets.get(n).is_some_and(|o| o.task.as_ref().is_some_and(|t| t.origin.as_deref() != Some(ORIGIN))));
        for (name, obj) in module.targets.iter_mut() {
            let want = want.get(name).map(|s| subject(s));
            if let Some(t) = &obj.task
                && t.origin.as_deref() != Some(ORIGIN)
            {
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
                    Err(e) if e.id() == "type.attached" => Ok(Done::Updated { target: name.clone() }),
                    r => r.map(|role| Done::Attached { target: name.clone(), role }),
                },
                (Some(s), Some(t)) if &t.subject != s => {
                    let mut v = json!({"subject": s});
                    if matches!(t.status.as_str(), "done" | "cancelled") {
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
            match r {
                Ok(d) => {
                    match &d {
                        Done::Attached { role, .. } => tracing::info!(target = %name, role, "task attached to the target"),
                        Done::Updated { .. } => tracing::info!(target = %name, "task on the target updated"),
                        Done::Detached { .. } => tracing::info!(target = %name, "task detached from the target: the cause is gone"),
                        Done::Failed { .. } => {}
                    }
                    let status = obj.task.as_ref().map(|t| t.status.clone()).filter(|_| matches!(d, Done::Updated { .. }));
                    obj.task = want.map(|s| TaskPart {
                        subject: s,
                        status: status.filter(|x| !matches!(x.as_str(), "done" | "cancelled")).unwrap_or_else(|| "open".into()),
                        origin: Some(ORIGIN.into()),
                    });
                    out.push(d);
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
        out
    }

    /// Attach the task; whether with the role.
    async fn attach(&mut self, objects: &Objects, id: &str, subject: &str) -> Result<bool, ApiError> {
        let op = |role: bool| {
            let mut v = json!({"subject": subject, "status": "open", "origin": ORIGIN});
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
