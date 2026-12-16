//! Where the backup comes from: the kernel's three routes for backup readers.
//!
//! * `GET /v1/backup/tenants`: the tenants of the reader's scope, with their highest `seq`, its
//!   commit time `lastSeqAt` and the `lifeId` that changes when a tenant is created or restored;
//!   tenants removed for good as `{"id","name","purged":true,"purgedAt"}`.
//! * `GET /v1/backup/tenants/{id}/changes?after=&maxRows=`: the rows of whole transactions after
//!   `after`, as NDJSON; every transaction starts with its head line `{"seq","txn":{..}}`,
//!   followed by its rows `{"seq","table","op","row"}`; the answer ends with
//!   `{"end":true,"seq":..,"more":..}`. An answer without that line is incomplete.
//! * `GET /v1/objects/{id}/content?at=&tenant=`: the bytes of a content, also in ranges; the
//!   address comes ready in the field `download` of a content row.
//!
//! [`HttpSource`] reads them with the token of the drone account, re-read from its file at every
//! `401` and otherwise every 60 s.

use anyhow::Result;
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;

/// An error of the kernel (or of the way to it), in the classes the shipper acts on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceError {
    /// `401`, also after reading the token file again.
    Unauthorized,
    /// The token file is empty or missing: the token is not there yet.
    NoToken(String),
    /// `403 backup.right_required` (or another refusal).
    Denied(String),
    /// `404 backup.tenant_unknown`: the tenant was purged or is out of the scope.
    TenantUnknown,
    /// `400 backup.after_invalid`: the position lies beyond the tenant's highest `seq`.
    AfterInvalid,
    /// `429 backup.too_many`: wait and ask again.
    TooMany(Duration),
    /// `503 content.not_restored`: the content of a restored tenant is not loaded yet.
    NotRestored(Duration),
    /// `404 content.lost`: the content did not come with a restore and will not come.
    Lost,
    /// `404` otherwise (`object.not_found`): the content is gone.
    NotFound,
    /// No connection, or a `5xx`.
    Unreachable(String),
    Other(String),
}

impl std::fmt::Display for SourceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SourceError::Unauthorized => write!(f, "the kernel refused the token (401)"),
            SourceError::NoToken(m) => write!(f, "no token yet: {m}"),
            SourceError::Denied(m) => write!(f, "the kernel refused the request: {m}"),
            SourceError::TenantUnknown => write!(f, "backup.tenant_unknown"),
            SourceError::AfterInvalid => write!(f, "backup.after_invalid"),
            SourceError::TooMany(d) => write!(f, "backup.too_many (retry after {}s)", d.as_secs()),
            SourceError::NotRestored(d) => write!(f, "content.not_restored (retry after {}s)", d.as_secs()),
            SourceError::Lost => write!(f, "content.lost"),
            SourceError::NotFound => write!(f, "object.not_found"),
            SourceError::Unreachable(m) => write!(f, "kernel not reachable: {m}"),
            SourceError::Other(m) => write!(f, "{m}"),
        }
    }
}

impl std::error::Error for SourceError {}

/// One row of the tenants route.
#[derive(Debug, Clone, PartialEq)]
pub struct Tenant {
    pub id: String,
    pub name: String,
    pub seq: i64,
    pub last_seq_at: Option<DateTime<Utc>>,
    pub life_id: Option<String>,
    pub created_at: Option<String>,
    pub purged: bool,
    /// The row as the kernel sent it.
    pub raw: Value,
}

impl Tenant {
    pub fn from_value(v: Value) -> Result<Tenant, SourceError> {
        let id = v["id"].as_str().ok_or_else(|| SourceError::Other("tenant row without id".into()))?.to_string();
        Ok(Tenant {
            name: v["name"].as_str().unwrap_or_default().to_string(),
            seq: match (v["seq"].as_i64(), v["purged"].as_bool()) {
                (Some(s), _) => s,
                (None, Some(true)) => 0,
                _ => return Err(SourceError::Other(format!("tenant row {id} without a seq"))),
            },
            last_seq_at: v["lastSeqAt"].as_str().and_then(crate::journal::parse_time),
            life_id: v["lifeId"].as_str().map(String::from),
            created_at: v["createdAt"].as_str().map(String::from),
            purged: v["purged"].as_bool().unwrap_or(false),
            id,
            raw: v,
        })
    }

    /// The row without what changes with every transaction (`seq`, `lastSeqAt`,
    /// `contentsPending`): a set's tenant list is written again only when this changes.
    pub fn identity(&self) -> Value {
        identity_of(&self.raw)
    }
}

/// A tenant row without what changes with every transaction.
pub fn identity_of(row: &Value) -> Value {
    let mut v = row.clone();
    if let Some(m) = v.as_object_mut() {
        m.remove("seq");
        m.remove("lastSeqAt");
        m.remove("contentsPending");
    }
    v
}

/// The lines of one answer of `changes`, as they arrive.
#[async_trait]
pub trait Lines: Send {
    /// The next line without its line end; `None` at the end of the answer.
    async fn next_line(&mut self) -> Result<Option<String>, SourceError>;
}

/// A line of `changes`, classified.
#[derive(Debug, Clone, PartialEq)]
pub enum Line {
    Head { seq: i64, txn: Value, at: String },
    Row { seq: i64, table: String, op: String, value: Value },
    End { seq: i64, more: bool },
}

pub fn parse_line(l: &str) -> Result<Line, SourceError> {
    let bad = |m: &str| SourceError::Other(format!("malformed line of changes ({m})"));
    let v: Value = serde_json::from_str(l).map_err(|_| bad("not JSON"))?;
    if v["end"].as_bool() == Some(true) {
        return Ok(Line::End {
            seq: v["seq"].as_i64().ok_or_else(|| bad("end without seq"))?,
            more: v["more"].as_bool().unwrap_or(false),
        });
    }
    let seq = v["seq"].as_i64().ok_or_else(|| bad("without seq"))?;
    if v.get("txn").is_some() {
        let txn = &v["txn"];
        return Ok(Line::Head {
            seq,
            txn: txn.get("id").cloned().ok_or_else(|| bad("head without id"))?,
            at: txn["at"].as_str().ok_or_else(|| bad("head without at"))?.to_string(),
        });
    }
    Ok(Line::Row {
        seq,
        table: v["table"].as_str().ok_or_else(|| bad("row without table"))?.to_string(),
        op: v["op"].as_str().ok_or_else(|| bad("row without op"))?.to_string(),
        value: v,
    })
}

#[async_trait]
pub trait Source: Send + Sync {
    async fn tenants(&self) -> Result<Vec<Tenant>, SourceError>;
    async fn changes(&self, tenant: &str, after: i64, max_rows: i64) -> Result<Box<dyn Lines>, SourceError>;
    /// The bytes of a content by its link; `range` is `(offset, length)`. More than `max` bytes
    /// are not read: the content differs from its row (`NotFound`).
    async fn content(&self, link: &str, range: Option<(u64, u64)>, max: u64) -> Result<Vec<u8>, SourceError>;
}

/// A link of a content row: only paths of the content route are followed.
pub fn valid_link(link: &str) -> bool {
    link.starts_with("/v1/objects/") && link.contains("/content") && !link.contains("..") && !link.contains("://") && !link.contains('#')
}

pub struct HttpSource {
    base: String,
    token_file: PathBuf,
    token: std::sync::Mutex<Option<(String, std::time::Instant)>>,
    client: reqwest::Client,
    line_max: usize,
}

/// The token is read again after this long, and at every `401`.
const TOKEN_REREAD: Duration = Duration::from_secs(60);

impl HttpSource {
    /// `base` must be `https://`; a plain `http://` address only with `insecure_http` (tests).
    pub fn new(base: &str, token_file: &Path, insecure_http: bool) -> Result<HttpSource> {
        let lower = base.to_ascii_lowercase();
        if lower.starts_with("http://") {
            anyhow::ensure!(insecure_http, "the kernel's address {base} is plain http: the token would cross the network unencrypted");
        } else {
            anyhow::ensure!(lower.starts_with("https://"), "the kernel's address {base} is neither https:// nor http://");
        }
        Ok(HttpSource {
            base: base.trim_end_matches('/').to_string(),
            token_file: token_file.into(),
            token: std::sync::Mutex::new(None),
            client: reqwest::Client::builder()
                .connect_timeout(Duration::from_secs(10))
                .read_timeout(Duration::from_secs(120))
                // the token goes to the configured address only
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            line_max: LINE_MAX,
        })
    }

    /// The most bytes of one line of `changes` (the drone sets half its buffer budget).
    pub fn with_line_max(mut self, n: u64) -> HttpSource {
        self.line_max = usize::try_from(n).unwrap_or(usize::MAX).max(64 << 10);
        self
    }

    fn token(&self, fresh: bool) -> Result<String, SourceError> {
        let mut g = self.token.lock().unwrap_or_else(|e| e.into_inner());
        if !fresh
            && let Some((t, at)) = g.as_ref()
            && at.elapsed() < TOKEN_REREAD
        {
            return Ok(t.clone());
        }
        let t = std::fs::read_to_string(&self.token_file).map_err(|e| SourceError::NoToken(format!("{}: {e}", self.token_file.display())))?;
        let t = t.trim().to_string();
        if t.is_empty() {
            *g = None;
            return Err(SourceError::NoToken(format!("{} is empty", self.token_file.display())));
        }
        *g = Some((t.clone(), std::time::Instant::now()));
        Ok(t)
    }

    async fn send(&self, path: &str, range: Option<(u64, u64)>) -> Result<reqwest::Response, SourceError> {
        let mut fresh = false;
        loop {
            let token = self.token(fresh)?;
            let mut req = self.client.get(format!("{}{path}", self.base)).bearer_auth(token);
            if let Some((off, len)) = range {
                req = req.header(reqwest::header::RANGE, format!("bytes={off}-{}", off + len.max(1) - 1));
            }
            let resp = req.send().await.map_err(|e| SourceError::Unreachable(e.without_url().to_string()))?;
            let status = resp.status().as_u16();
            if status == 401 && !fresh {
                // the token may have been replaced: read the file again at once
                fresh = true;
                continue;
            }
            if resp.status().is_success() {
                return Ok(resp);
            }
            return Err(error_of(resp).await);
        }
    }
}

fn retry_after(h: &reqwest::header::HeaderMap) -> Duration {
    Duration::from_secs(
        h.get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(1),
    )
}

/// The most bytes read of an error body.
const ERROR_BODY_MAX: u64 = 64 << 10;
/// The most bytes of one line of `changes` unless set otherwise (half the default buffer budget).
pub const LINE_MAX: usize = 64 << 20;

async fn error_of(resp: reqwest::Response) -> SourceError {
    let status = resp.status().as_u16();
    let retry = retry_after(resp.headers());
    // an error body is small: read up to the bound, also without a length, then given up
    let body: Value = match resp.content_length() {
        Some(n) if n > ERROR_BODY_MAX => Value::Null,
        _ => {
            use futures_util::StreamExt;
            let mut buf = Vec::new();
            let mut stream = resp.bytes_stream();
            let mut whole = true;
            while let Some(Ok(b)) = stream.next().await {
                if (buf.len() + b.len()) as u64 > ERROR_BODY_MAX {
                    whole = false;
                    break;
                }
                buf.extend_from_slice(&b);
            }
            if whole { serde_json::from_slice(&buf).unwrap_or(Value::Null) } else { Value::Null }
        }
    };
    let id = body["error_id"].as_str().unwrap_or_default().to_string();
    match (status, id.as_str()) {
        (401, _) => SourceError::Unauthorized,
        (403, _) => SourceError::Denied(if id.is_empty() { "403".into() } else { id }),
        (404, "backup.tenant_unknown") => SourceError::TenantUnknown,
        (404, "content.lost") => SourceError::Lost,
        (404, _) => SourceError::NotFound,
        (400, "backup.after_invalid") => SourceError::AfterInvalid,
        (429, _) => SourceError::TooMany(retry),
        (503, "content.not_restored") => SourceError::NotRestored(retry),
        (s, _) if s >= 500 => SourceError::Unreachable(format!("{s} {id}")),
        (s, _) => SourceError::Other(format!("{s} {id}")),
    }
}

struct HttpLines {
    stream: std::pin::Pin<Box<dyn futures_util::Stream<Item = reqwest::Result<bytes_alias::Bytes>> + Send>>,
    buf: Vec<u8>,
    done: bool,
    line_max: usize,
}

mod bytes_alias {
    pub use axum::body::Bytes;
}

#[async_trait]
impl Lines for HttpLines {
    async fn next_line(&mut self) -> Result<Option<String>, SourceError> {
        use futures_util::StreamExt;
        loop {
            if let Some(i) = self.buf.iter().position(|b| *b == b'\n') {
                let rest = self.buf.split_off(i + 1);
                let mut line = std::mem::replace(&mut self.buf, rest);
                line.pop();
                return String::from_utf8(line).map(Some).map_err(|_| SourceError::Other("line of changes is not UTF-8".into()));
            }
            if self.done {
                if self.buf.is_empty() {
                    return Ok(None);
                }
                let line = std::mem::take(&mut self.buf);
                return String::from_utf8(line).map(Some).map_err(|_| SourceError::Other("line of changes is not UTF-8".into()));
            }
            if self.buf.len() > self.line_max {
                return Err(SourceError::Other(format!("a line of changes is longer than {} bytes", self.line_max)));
            }
            match self.stream.next().await {
                Some(Ok(b)) => self.buf.extend_from_slice(&b),
                // a broken answer ends here, a piece of a line with it; the caller finds no end
                // line and asks again
                Some(Err(e)) => {
                    tracing::warn!("answer of changes broke off: {}", e.without_url());
                    self.buf.clear();
                    self.done = true;
                }
                None => self.done = true,
            }
        }
    }
}

#[async_trait]
impl Source for HttpSource {
    async fn tenants(&self) -> Result<Vec<Tenant>, SourceError> {
        let resp = self.send("/v1/backup/tenants", None).await?;
        let v: Value = resp.json().await.map_err(|e| SourceError::Unreachable(e.without_url().to_string()))?;
        v["tenants"]
            .as_array()
            .ok_or_else(|| SourceError::Other("tenants: no list".into()))?
            .iter()
            .cloned()
            .map(Tenant::from_value)
            .collect()
    }

    async fn changes(&self, tenant: &str, after: i64, max_rows: i64) -> Result<Box<dyn Lines>, SourceError> {
        if !crate::keys::valid_tenant(tenant) {
            return Err(SourceError::Other(format!("invalid tenant id {tenant:?}")));
        }
        let resp = self.send(&format!("/v1/backup/tenants/{tenant}/changes?after={after}&maxRows={max_rows}"), None).await?;
        Ok(Box::new(HttpLines {
            stream: Box::pin(resp.bytes_stream()),
            buf: vec![],
            done: false,
            line_max: self.line_max,
        }))
    }

    async fn content(&self, link: &str, range: Option<(u64, u64)>, max: u64) -> Result<Vec<u8>, SourceError> {
        use futures_util::StreamExt;
        if !valid_link(link) {
            return Err(SourceError::Other("a content row names a link outside the content route".into()));
        }
        let resp = self.send(link, range).await?;
        if range.is_some() && resp.status().as_u16() != 206 {
            return Err(SourceError::Other("the kernel ignored the range of a content request".into()));
        }
        // never more than the row names: a longer answer is cut off, not held
        if resp.content_length().is_some_and(|n| n > max) {
            return Err(SourceError::NotFound);
        }
        let mut body = Vec::with_capacity(max.min(1 << 20) as usize);
        let mut stream = resp.bytes_stream();
        while let Some(b) = stream.next().await {
            let b = b.map_err(|e| SourceError::Unreachable(e.without_url().to_string()))?;
            if body.len() as u64 + b.len() as u64 > max {
                return Err(SourceError::NotFound);
            }
            body.extend_from_slice(&b);
        }
        Ok(body)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines_are_classified() {
        assert_eq!(
            parse_line(r#"{"seq":7,"txn":{"at":"2026-12-07T10:00:00+00:00","id":1042,"seq":7}}"#).unwrap(),
            Line::Head {
                seq: 7,
                txn: Value::from(1042),
                at: "2026-12-07T10:00:00+00:00".into()
            }
        );
        assert!(matches!(
            parse_line(r#"{"seq":7,"table":"content","op":"opened","row":{}}"#).unwrap(),
            Line::Row { seq: 7, .. }
        ));
        assert_eq!(parse_line(r#"{"end":true,"seq":9,"more":true}"#).unwrap(), Line::End { seq: 9, more: true });
        assert!(parse_line("{").is_err());
        assert!(parse_line(r#"{"table":"x"}"#).is_err());
    }

    #[test]
    fn links_stay_on_the_content_route() {
        assert!(valid_link("/v1/objects/0b8f/content?at=1001&tenant=7e5a"));
        assert!(!valid_link("https://elsewhere/v1/objects/x/content"));
        assert!(!valid_link("/v1/backup/tenants"));
        assert!(!valid_link("/v1/objects/../admin/content"));
    }

    #[test]
    fn plain_http_only_when_allowed() {
        let f = Path::new("/nonexistent");
        assert!(HttpSource::new("http://erp.example.org", f, false).is_err());
        assert!(HttpSource::new("ftp://erp.example.org", f, true).is_err());
        assert!(HttpSource::new("http://127.0.0.1:1", f, true).is_ok());
        assert!(HttpSource::new("https://erp.example.org", f, false).is_ok());
    }

    #[test]
    fn tenant_row_without_seq_is_refused() {
        assert!(Tenant::from_value(serde_json::json!({"id":"a","name":"acme"})).is_err());
        assert!(Tenant::from_value(serde_json::json!({"id":"a","name":"acme","seq":"7"})).is_err());
        let p = Tenant::from_value(serde_json::json!({"id":"a","name":"acme","purged":true,"purgedAt":"2026-12-07T10:00:00Z"})).unwrap();
        assert!(p.purged);
    }

    #[test]
    fn identity_leaves_out_what_moves() {
        let t = Tenant::from_value(serde_json::json!({"id":"a","name":"acme","seq":5,"lastSeqAt":"2026-12-07T10:00:00+00:00","lifeId":"l1","contentsPending":true})).unwrap();
        assert_eq!(t.seq, 5);
        assert_eq!(t.identity(), serde_json::json!({"id":"a","name":"acme","lifeId":"l1"}));
    }
}
