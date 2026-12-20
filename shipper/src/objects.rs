//! Client of the kernel's object API for the module `backup`, with the drone's token: the room
//! `backup`, lists of a type, objects read in batches, the objects at a reference end, and orders.
//!
//! Every request goes through [`HttpSource::call`]: a refused token and an unreachable kernel are
//! [`ApiError::Source`]; any other refusal is [`ApiError::Refused`] with the kernel's status, error
//! id and body, so that the caller can tell a missing module from a missing right.

use crate::source::{Call, HttpSource, SourceError};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The types and the room of the module.
pub const TARGET: &str = "backup:Target";
pub const HOLDER: &str = "backup:Holder";
pub const RUN: &str = "backup:Run";
pub const TASK: &str = "tasks:Task";
pub const ROOM: &str = "backup";

/// Objects per batch read (the kernel's limit).
pub const BATCH_MAX: usize = 200;
/// Objects per page of a list.
pub const PAGE: usize = 500;

#[derive(Debug, Clone, PartialEq)]
pub enum ApiError {
    /// The token was refused, the kernel is not reachable, or the answer could not be read.
    Source(SourceError),
    /// The kernel refused the request.
    Refused { status: u16, id: String, body: Value },
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::Source(e) => write!(f, "{e}"),
            ApiError::Refused { status, id, body } => {
                write!(f, "{status} {id}")?;
                if let Some(d) = body["description"].as_str().filter(|d| !d.is_empty()) {
                    write!(f, ": {}", d.chars().take(300).collect::<String>())?;
                }
                Ok(())
            }
        }
    }
}

impl std::error::Error for ApiError {}

impl ApiError {
    /// The kernel's error id of a refusal (empty otherwise).
    pub fn id(&self) -> &str {
        match self {
            ApiError::Refused { id, .. } => id,
            ApiError::Source(_) => "",
        }
    }

    pub fn status(&self) -> Option<u16> {
        match self {
            ApiError::Refused { status, .. } => Some(*status),
            ApiError::Source(_) => None,
        }
    }

    /// The ends named by the violations `reference.type_lost` of a refused order.
    pub fn lost_ends(&self) -> Vec<String> {
        match self {
            ApiError::Refused { body, .. } => [&body["params"]["violations"], &body["violations"]]
                .into_iter()
                .filter_map(|v| v.as_array())
                .flatten()
                .filter(|v| v["error_id"] == "reference.type_lost")
                .filter_map(|v| v["end"].as_str().map(String::from))
                .collect(),
            ApiError::Source(_) => vec![],
        }
    }

    /// The attribute a refusal names in its parameters.
    pub fn attribute(&self) -> Option<&str> {
        match self {
            ApiError::Refused { body, .. } => body["params"]["attribute"].as_str(),
            ApiError::Source(_) => None,
        }
    }

    /// Whether the refusal names `what` anywhere in its body (an error id inside the violations
    /// of an order, an attribute in `params`).
    pub fn mentions(&self, what: &str) -> bool {
        match self {
            ApiError::Refused { id, body, .. } => id == what || body.to_string().contains(&format!("\"{what}\"")),
            ApiError::Source(_) => false,
        }
    }
}

/// A query value, percent-encoded (everything but the unreserved characters).
pub fn enc(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// A text literal of the filter language: in single quotes, `\` and `'` escaped.
pub fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// A time as the kernel takes it in a query.
pub fn time(t: chrono::DateTime<chrono::Utc>) -> String {
    t.to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}

/// The attributes of one type part of an object as `GET /v1/objects/{id}` or a batch read gives
/// it; `None` if the object has no readable part of that type.
pub fn part<'a>(object: &'a Value, ty: &str) -> Option<&'a Value> {
    object["parts"].as_array()?.iter().find(|p| p["type"] == ty).map(|p| &p["attributes"])
}

pub struct Objects {
    pub source: Arc<HttpSource>,
}

impl Objects {
    pub fn new(source: Arc<HttpSource>) -> Objects {
        Objects { source }
    }

    async fn call(&self, method: reqwest::Method, path: &str, body: Option<&Value>) -> Result<Call, ApiError> {
        let c = self.source.call(method, path, body).await.map_err(ApiError::Source)?;
        if c.ok() {
            Ok(c)
        } else {
            Err(ApiError::Refused {
                status: c.status,
                id: c.error_id().to_string(),
                body: c.body,
            })
        }
    }

    /// The module rooms of the tenant by their path (`GET /v1/rooms`).
    pub async fn rooms(&self) -> Result<BTreeMap<String, String>, ApiError> {
        let c = self.call(reqwest::Method::GET, "/v1/rooms", None).await?;
        let m = c
            .body
            .as_object()
            .ok_or_else(|| ApiError::Source(SourceError::Other("the rooms are not an object".into())))?;
        Ok(m.iter().filter_map(|(k, v)| v.as_str().map(|id| (k.clone(), id.to_string()))).collect())
    }

    /// The ids of a list of a type (`GET /v1/types/{type}/objects?<query>`), paged by key with
    /// `after`, at most `max`; and whether more follow.
    pub async fn list(&self, ty: &str, query: &str, max: usize) -> Result<(Vec<String>, bool), ApiError> {
        let mut ids: Vec<String> = vec![];
        let mut after: Option<String> = None;
        loop {
            let room = max - ids.len();
            let want = PAGE.min(room + 1);
            let mut path = format!("/v1/types/{}/objects?limit={want}", enc(ty));
            if !query.is_empty() {
                path.push('&');
                path.push_str(query);
            }
            if let Some(a) = &after {
                path.push_str(&format!("&after={}", enc(a)));
            }
            let c = self.call(reqwest::Method::GET, &path, None).await?;
            let page: Vec<String> = c
                .body
                .as_array()
                .ok_or_else(|| ApiError::Source(SourceError::Other(format!("the list of {ty} is not a list"))))?
                .iter()
                .filter_map(|o| o["id"].as_str().map(String::from))
                .collect();
            let n = page.len();
            ids.extend(page.into_iter().take(room));
            if n > room {
                return Ok((ids, true));
            }
            if n < want {
                return Ok((ids, false));
            }
            after = ids.last().cloned();
        }
    }

    /// Objects read in batches (`POST /v1/objects/batch`); ids missing or not readable are left
    /// out. An answer without `objects` is an error, not an empty batch.
    pub async fn batch(&self, ids: &[String]) -> Result<Vec<Value>, ApiError> {
        let mut out = vec![];
        for chunk in ids.chunks(BATCH_MAX) {
            let c = self.call(reqwest::Method::POST, "/v1/objects/batch", Some(&json!({ "ids": chunk }))).await?;
            let objects = c.body["objects"]
                .as_array()
                .ok_or_else(|| ApiError::Source(SourceError::Other("the answer of a batch read has no objects".into())))?;
            out.extend(objects.iter().cloned());
        }
        Ok(out)
    }

    /// Objects read in batches, every one of them: an id that was just listed and does not come
    /// back (deleted meanwhile, or not readable for a moment) makes the reading unavailable, so
    /// that a partial answer never changes the configuration.
    pub async fn batch_all(&self, ids: &[String]) -> Result<Vec<Value>, ApiError> {
        let out = self.batch(ids).await?;
        let got: std::collections::BTreeSet<&str> = out.iter().filter_map(|o| o["id"].as_str()).collect();
        if let Some(m) = ids.iter().find(|i| !got.contains(i.as_str())) {
            return Err(ApiError::Source(SourceError::Other(format!("object {m} was listed but cannot be read now"))));
        }
        Ok(out)
    }

    /// The ids of the readable objects at an end of an object, at most `max` (paged with
    /// `I3cm-Next`).
    pub async fn ends(&self, id: &str, end: &str, max: usize) -> Result<Vec<String>, ApiError> {
        let mut out = vec![];
        let mut offset = 0u64;
        loop {
            let path = format!("/v1/objects/{}/ends/{}?limit=100&offset={offset}", enc(id), enc(end));
            let c = self.call(reqwest::Method::GET, &path, None).await?;
            out.extend(c.body.as_array().into_iter().flatten().filter_map(|o| o["id"].as_str().map(String::from)));
            match c.next.as_deref().and_then(|n| n.parse::<u64>().ok()) {
                Some(n) if out.len() < max && n > offset => offset = n,
                _ => break,
            }
        }
        out.truncate(max);
        Ok(out)
    }

    /// Whether an end of an object holds a link, readable or not (a page that names one, or a
    /// next page).
    pub async fn linked(&self, id: &str, end: &str) -> Result<bool, ApiError> {
        let path = format!("/v1/objects/{}/ends/{}?limit=1", enc(id), enc(end));
        let c = self.call(reqwest::Method::GET, &path, None).await?;
        Ok(c.body.as_array().is_some_and(|a| !a.is_empty()) || c.next.is_some())
    }

    /// An order (`POST /v1/orders`): its answer.
    pub async fn order(&self, ops: Vec<Value>) -> Result<Value, ApiError> {
        Ok(self.call(reqwest::Method::POST, "/v1/orders", Some(&json!({ "ops": ops }))).await?.body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queries_are_encoded() {
        assert_eq!(enc("backup:Run"), "backup%3ARun");
        assert_eq!(enc("drone = 'a b'"), "drone%20%3D%20%27a%20b%27");
        assert_eq!(literal("it's \\x"), "'it\\'s \\\\x'");
    }

    #[test]
    fn parts_by_type() {
        let o = json!({"parts": [{"type": "backup:Target", "attributes": {"name": "a"}}, {"type": "tasks:Task", "attributes": {"subject": "s"}}]});
        assert_eq!(part(&o, TARGET).unwrap()["name"], "a");
        assert_eq!(part(&o, TASK).unwrap()["subject"], "s");
        assert!(part(&o, RUN).is_none());
    }

    #[test]
    fn refusals_name_what_they_concern() {
        let e = ApiError::Refused {
            status: 400,
            id: "attribute.unknown".into(),
            body: json!({"error_id": "attribute.unknown", "params": {"type": "tasks:Task", "attribute": "role"}}),
        };
        assert!(e.mentions("role") && e.mentions("attribute.unknown") && !e.mentions("rol"));
    }
}
