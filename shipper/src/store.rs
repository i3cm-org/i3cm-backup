//! Targets: S3-compatible object stores with Object Lock, and an in-memory stand-in with the same
//! rules for tests.
//!
//! Writing is "put only new": a key that exists with the same content is a repeat (no harm), one
//! with other content is a fork and an error. Every object carries its SHA-256 (metadata
//! `sha256`, and `x-amz-checksum-sha256` so the store checks the upload) and, where the target
//! says so, a retention date (Object Lock).

use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub key: String,
    pub sha256: String,
    pub size: u64,
    pub version_id: Option<String>,
    pub retain_until: Option<DateTime<Utc>>,
    /// The object was already there with the same content.
    pub existed: bool,
}

#[derive(Debug, Clone)]
pub struct Meta {
    pub size: u64,
    pub sha256: Option<String>,
    pub retain_until: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LockMode {
    #[default]
    Compliance,
    Governance,
}

#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Write a new object (or confirm the same one), with a retention date if given.
    async fn put(&self, key: &str, data: Vec<u8>, lock: Option<(LockMode, DateTime<Utc>)>) -> Result<Receipt>;
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    async fn head(&self, key: &str) -> Result<Option<Meta>>;
    /// All keys below `prefix` after `start_after`, sorted.
    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>>;
    /// Whether the bucket has Object Lock enabled.
    async fn lock_enabled(&self) -> Result<bool>;
    /// Delete the current object. On a versioned bucket (every bucket with Object Lock) this only
    /// sets a delete marker; the locked version stays. Only the lock probe uses it.
    async fn delete(&self, key: &str) -> Result<()>;
    /// Delete one version for good; Object Lock must refuse this while the retention runs.
    async fn delete_version(&self, key: &str, version: &str) -> Result<()>;
    /// Every version (and delete marker) below `prefix`: key and version id (retiring a set).
    async fn list_versions(&self, prefix: &str) -> Result<Vec<(String, String)>>;
    /// The next level below `prefix` (`prefix` + name + `/`), without listing every object.
    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = std::collections::BTreeSet::new();
        for k in self.list(prefix, None).await? {
            if let Some((name, _)) = k[prefix.len()..].split_once('/') {
                out.insert(format!("{prefix}{name}/"));
            }
        }
        Ok(out.into_iter().collect())
    }
    /// Extend the retention of the current version of an object (never shortens it).
    async fn extend_retention(&self, key: &str, lock: (LockMode, DateTime<Utc>)) -> Result<()>;
}

/// The part of a store below a prefix (one set): keys are given and listed without it.
pub struct Sub {
    pub inner: std::sync::Arc<dyn ObjectStore>,
    pub prefix: String,
}

impl Sub {
    pub fn new(inner: std::sync::Arc<dyn ObjectStore>, prefix: impl Into<String>) -> Sub {
        Sub { inner, prefix: prefix.into() }
    }
    fn k(&self, key: &str) -> String {
        format!("{}{key}", self.prefix)
    }
}

#[async_trait]
impl ObjectStore for Sub {
    async fn put(&self, key: &str, data: Vec<u8>, lock: Option<(LockMode, DateTime<Utc>)>) -> Result<Receipt> {
        let mut r = self.inner.put(&self.k(key), data, lock).await?;
        r.key = key.into();
        Ok(r)
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get(&self.k(key)).await
    }
    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        self.inner.head(&self.k(key)).await
    }
    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        let after = start_after.map(|s| self.k(s));
        Ok(self
            .inner
            .list(&self.k(prefix), after.as_deref())
            .await?
            .into_iter()
            .filter_map(|k| k.strip_prefix(&self.prefix).map(String::from))
            .collect())
    }
    async fn lock_enabled(&self) -> Result<bool> {
        self.inner.lock_enabled().await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.inner.delete(&self.k(key)).await
    }
    async fn delete_version(&self, key: &str, version: &str) -> Result<()> {
        self.inner.delete_version(&self.k(key), version).await
    }
    async fn list_versions(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        Ok(self
            .inner
            .list_versions(&self.k(prefix))
            .await?
            .into_iter()
            .filter_map(|(k, v)| k.strip_prefix(&self.prefix).map(|k| (k.to_string(), v)))
            .collect())
    }
    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>> {
        Ok(self
            .inner
            .list_prefixes(&self.k(prefix))
            .await?
            .into_iter()
            .filter_map(|k| k.strip_prefix(&self.prefix).map(String::from))
            .collect())
    }
    async fn extend_retention(&self, key: &str, lock: (LockMode, DateTime<Utc>)) -> Result<()> {
        self.inner.extend_retention(&self.k(key), lock).await
    }
}

fn check_same(key: &str, have: &Meta, sha: &str) -> Result<()> {
    match &have.sha256 {
        Some(h) if h == sha => Ok(()),
        Some(h) => bail!("fork: {key} exists with other content (sha256 {h}, new {sha})"),
        None => bail!("{key} exists without a sha256 mark; refusing to treat it as the same"),
    }
}

/// In-memory target that behaves like a bucket with Object Lock: objects under retention cannot
/// be deleted or replaced.
type Objects = BTreeMap<String, (Vec<u8>, Option<DateTime<Utc>>)>;

#[derive(Default)]
pub struct MemStore {
    objects: Mutex<Objects>,
    pub lock: bool,
    /// Puts that fail (for tests of retries): number of puts still to fail.
    pub fail_puts: Mutex<u32>,
    /// Heads that fail (an ambiguous write: stored, but not confirmed).
    pub fail_heads: Mutex<u32>,
}

impl MemStore {
    pub fn new(lock: bool) -> MemStore {
        MemStore { lock, ..Default::default() }
    }
    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
    pub fn tamper(&self, key: &str, f: impl FnOnce(&mut Vec<u8>)) {
        if let Some((d, _)) = self.objects.lock().unwrap().get_mut(key) {
            f(d)
        }
    }
}

#[async_trait]
impl ObjectStore for MemStore {
    async fn put(&self, key: &str, data: Vec<u8>, lock: Option<(LockMode, DateTime<Utc>)>) -> Result<Receipt> {
        {
            let mut f = self.fail_puts.lock().unwrap();
            if *f > 0 {
                *f -= 1;
                bail!("simulated failure writing {key}");
            }
        }
        let sha = crate::journal::sha256_hex(&data);
        let mut o = self.objects.lock().unwrap();
        if let Some((have, until)) = o.get(key) {
            check_same(
                key,
                &Meta {
                    size: have.len() as u64,
                    sha256: Some(crate::journal::sha256_hex(have)),
                    retain_until: *until,
                },
                &sha,
            )?;
            return Ok(Receipt {
                key: key.into(),
                sha256: sha,
                size: have.len() as u64,
                version_id: None,
                retain_until: *until,
                existed: true,
            });
        }
        let until = if self.lock { lock.map(|l| l.1) } else { None };
        let size = data.len() as u64;
        o.insert(key.into(), (data, until));
        Ok(Receipt {
            key: key.into(),
            sha256: sha,
            size,
            version_id: Some(format!("v{}", o.len())),
            retain_until: until,
            existed: false,
        })
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Ok(self.objects.lock().unwrap().get(key).map(|(d, _)| d.clone()))
    }
    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        {
            let mut f = self.fail_heads.lock().unwrap();
            if *f > 0 {
                *f -= 1;
                bail!("simulated failure reading {key}");
            }
        }
        Ok(self.objects.lock().unwrap().get(key).map(|(d, u)| Meta {
            size: d.len() as u64,
            sha256: Some(crate::journal::sha256_hex(d)),
            retain_until: *u,
        }))
    }
    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        Ok(self
            .objects
            .lock()
            .unwrap()
            .keys()
            .filter(|k| k.starts_with(prefix) && start_after.is_none_or(|s| k.as_str() > s))
            .cloned()
            .collect())
    }
    async fn lock_enabled(&self) -> Result<bool> {
        Ok(self.lock)
    }
    async fn delete(&self, key: &str) -> Result<()> {
        let mut o = self.objects.lock().unwrap();
        if let Some((_, Some(until))) = o.get(key)
            && *until > Utc::now()
        {
            bail!("{key} is under retention until {until}");
        }
        o.remove(key);
        Ok(())
    }
    async fn delete_version(&self, key: &str, _version: &str) -> Result<()> {
        self.delete(key).await
    }
    async fn list_versions(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        Ok(self.list(prefix, None).await?.into_iter().map(|k| (k, "v".to_string())).collect())
    }
    async fn extend_retention(&self, key: &str, lock: (LockMode, DateTime<Utc>)) -> Result<()> {
        if !self.lock {
            return Ok(());
        }
        let mut o = self.objects.lock().unwrap();
        let (_, u) = o.get_mut(key).with_context(|| format!("{key} not found"))?;
        if u.is_none_or(|u| u < lock.1) {
            *u = Some(lock.1);
        }
        Ok(())
    }
}

impl MemStore {
    /// Let every retention end now (tests of retiring a set).
    pub fn expire_all(&self) {
        for (_, u) in self.objects.lock().unwrap().values_mut() {
            *u = None;
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct S3Config {
    pub endpoint: String,
    #[serde(default = "default_region")]
    pub region: String,
    pub bucket: String,
    /// Prefix of all keys of this instance in the bucket (e.g. `i3cm/<instance>/`).
    #[serde(default)]
    pub prefix: String,
    pub access_key_file: std::path::PathBuf,
    pub secret_key_file: std::path::PathBuf,
    #[serde(default = "yes")]
    pub path_style: bool,
}

fn default_region() -> String {
    "us-east-1".into()
}
fn yes() -> bool {
    true
}

pub struct S3Store {
    client: aws_sdk_s3::Client,
    bucket: String,
    prefix: String,
}

impl S3Store {
    pub fn new(c: &S3Config) -> Result<S3Store> {
        let ak = std::fs::read_to_string(&c.access_key_file).with_context(|| format!("cannot read {}", c.access_key_file.display()))?;
        let sk = std::fs::read_to_string(&c.secret_key_file).with_context(|| format!("cannot read {}", c.secret_key_file.display()))?;
        let creds = aws_sdk_s3::config::Credentials::new(ak.trim(), sk.trim(), None, None, "i3cm-shipper");
        let conf = aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .endpoint_url(&c.endpoint)
            .region(aws_sdk_s3::config::Region::new(c.region.clone()))
            .credentials_provider(creds)
            .force_path_style(c.path_style)
            .build();
        Ok(S3Store {
            client: aws_sdk_s3::Client::from_conf(conf),
            bucket: c.bucket.clone(),
            prefix: c.prefix.clone(),
        })
    }

    fn k(&self, key: &str) -> String {
        format!("{}{}", self.prefix, key)
    }

    /// Create the bucket with Object Lock (tests and first setup).
    pub async fn create_bucket_with_lock(&self) -> Result<()> {
        self.client
            .create_bucket()
            .bucket(&self.bucket)
            .object_lock_enabled_for_bucket(true)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("create bucket {}: {}", self.bucket, aws_sdk_s3::error::DisplayErrorContext(e)))?;
        Ok(())
    }
}

fn smithy_time(t: &aws_smithy_types::DateTime) -> Option<DateTime<Utc>> {
    DateTime::from_timestamp(t.secs(), t.subsec_nanos())
}

#[async_trait]
impl ObjectStore for S3Store {
    async fn put(&self, key: &str, data: Vec<u8>, lock: Option<(LockMode, DateTime<Utc>)>) -> Result<Receipt> {
        use base64::Engine;
        use sha2::Digest;
        let raw = sha2::Sha256::digest(&data);
        let sha = hex::encode(raw);
        let size = data.len() as u64;
        let mut req = self
            .client
            .put_object()
            .bucket(&self.bucket)
            .key(self.k(key))
            .if_none_match("*")
            .checksum_sha256(base64::engine::general_purpose::STANDARD.encode(raw))
            .metadata("sha256", &sha)
            .body(aws_sdk_s3::primitives::ByteStream::from(data));
        if let Some((mode, until)) = lock {
            let m = match mode {
                LockMode::Compliance => aws_sdk_s3::types::ObjectLockMode::Compliance,
                LockMode::Governance => aws_sdk_s3::types::ObjectLockMode::Governance,
            };
            req = req
                .object_lock_mode(m)
                .object_lock_retain_until_date(aws_smithy_types::DateTime::from_secs(until.timestamp()));
        }
        match req.send().await {
            Ok(out) => Ok(Receipt {
                key: key.into(),
                sha256: sha,
                size,
                version_id: out.version_id().map(String::from),
                retain_until: lock.map(|l| l.1),
                existed: false,
            }),
            Err(e) => {
                let precondition = e.raw_response().map(|r| r.status().as_u16() == 412).unwrap_or(false);
                if !precondition {
                    bail!("put {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e));
                }
                let have = self.head(key).await?.with_context(|| format!("put {key}: refused as existing, but not found"))?;
                check_same(key, &have, &sha)?;
                Ok(Receipt {
                    key: key.into(),
                    sha256: sha,
                    size: have.size,
                    version_id: None,
                    retain_until: have.retain_until,
                    existed: true,
                })
            }
        }
    }

    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        match self.client.get_object().bucket(&self.bucket).key(self.k(key)).send().await {
            Ok(out) => Ok(Some(out.body.collect().await.with_context(|| format!("read {key}"))?.into_bytes().to_vec())),
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => Ok(None),
            Err(e) => bail!("get {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)),
        }
    }

    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        match self.client.head_object().bucket(&self.bucket).key(self.k(key)).send().await {
            Ok(out) => Ok(Some(Meta {
                size: out.content_length().unwrap_or(0) as u64,
                sha256: out.metadata().and_then(|m| m.get("sha256")).cloned(),
                retain_until: out.object_lock_retain_until_date().and_then(smithy_time),
            })),
            Err(e) if e.as_service_error().is_some_and(|s| s.is_not_found()) => Ok(None),
            Err(e) => bail!("head {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)),
        }
    }

    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut req = self.client.list_objects_v2().bucket(&self.bucket).prefix(self.k(prefix));
            if let Some(s) = start_after {
                req = req.start_after(self.k(s));
            }
            if let Some(t) = &token {
                req = req.continuation_token(t);
            }
            let res = req
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("list {prefix}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
            for o in res.contents() {
                if let Some(k) = o.key() {
                    out.push(k.strip_prefix(&self.prefix).unwrap_or(k).to_string());
                }
            }
            match (res.is_truncated(), res.next_continuation_token()) {
                (Some(true), Some(t)) => token = Some(t.to_string()),
                _ => break,
            }
        }
        out.sort();
        Ok(out)
    }

    async fn lock_enabled(&self) -> Result<bool> {
        match self.client.get_object_lock_configuration().bucket(&self.bucket).send().await {
            Ok(out) => Ok(out
                .object_lock_configuration()
                .and_then(|c| c.object_lock_enabled())
                .is_some_and(|e| *e == aws_sdk_s3::types::ObjectLockEnabled::Enabled)),
            Err(e) => {
                let code = e.as_service_error().and_then(|s| aws_sdk_s3::error::ProvideErrorMetadata::code(s).map(String::from));
                if code.as_deref() == Some("ObjectLockConfigurationNotFoundError") {
                    Ok(false)
                } else {
                    bail!("object lock configuration of {}: {}", self.bucket, aws_sdk_s3::error::DisplayErrorContext(e))
                }
            }
        }
    }

    async fn delete(&self, key: &str) -> Result<()> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(self.k(key))
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("delete {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        Ok(())
    }

    async fn delete_version(&self, key: &str, version: &str) -> Result<()> {
        self.client
            .delete_object()
            .bucket(&self.bucket)
            .key(self.k(key))
            .version_id(version)
            .send()
            .await
            .map_err(|e| {
                // a refusal of the store in one line (code and message), the rest only otherwise
                match e.as_service_error().map(|s| (aws_sdk_s3::error::ProvideErrorMetadata::code(s), aws_sdk_s3::error::ProvideErrorMetadata::message(s))) {
                    Some((Some(c), m)) => anyhow::anyhow!("delete {key} version {version}: {c}: {}", m.unwrap_or_default()),
                    _ => anyhow::anyhow!("delete {key} version {version}: {}", aws_sdk_s3::error::DisplayErrorContext(e)),
                }
            })?;
        Ok(())
    }

    async fn list_prefixes(&self, prefix: &str) -> Result<Vec<String>> {
        let mut out = vec![];
        let mut token: Option<String> = None;
        loop {
            let mut req = self.client.list_objects_v2().bucket(&self.bucket).prefix(self.k(prefix)).delimiter("/");
            if let Some(t) = &token {
                req = req.continuation_token(t);
            }
            let res = req
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("list {prefix}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
            for p in res.common_prefixes() {
                if let Some(k) = p.prefix() {
                    out.push(k.strip_prefix(&self.prefix).unwrap_or(k).to_string());
                }
            }
            match (res.is_truncated(), res.next_continuation_token()) {
                (Some(true), Some(t)) => token = Some(t.to_string()),
                _ => break,
            }
        }
        out.sort();
        Ok(out)
    }

    async fn extend_retention(&self, key: &str, lock: (LockMode, DateTime<Utc>)) -> Result<()> {
        if let Some(m) = self.head(key).await?
            && m.retain_until.is_some_and(|u| u >= lock.1)
        {
            return Ok(());
        }
        let mode = match lock.0 {
            LockMode::Compliance => aws_sdk_s3::types::ObjectLockRetentionMode::Compliance,
            LockMode::Governance => aws_sdk_s3::types::ObjectLockRetentionMode::Governance,
        };
        let r = aws_sdk_s3::types::ObjectLockRetention::builder()
            .mode(mode)
            .retain_until_date(aws_smithy_types::DateTime::from_secs(lock.1.timestamp()))
            .build();
        self.client
            .put_object_retention()
            .bucket(&self.bucket)
            .key(self.k(key))
            .retention(r)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("extend retention of {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        Ok(())
    }

    async fn list_versions(&self, prefix: &str) -> Result<Vec<(String, String)>> {
        let mut out = vec![];
        let (mut km, mut vm): (Option<String>, Option<String>) = (None, None);
        loop {
            let mut req = self.client.list_object_versions().bucket(&self.bucket).prefix(self.k(prefix));
            if let Some(k) = &km {
                req = req.key_marker(k);
            }
            if let Some(v) = &vm {
                req = req.version_id_marker(v);
            }
            let res = req
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("list versions {prefix}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
            let strip = |k: &str| k.strip_prefix(&self.prefix).unwrap_or(k).to_string();
            for v in res.versions() {
                if let (Some(k), Some(id)) = (v.key(), v.version_id()) {
                    out.push((strip(k), id.to_string()));
                }
            }
            for m in res.delete_markers() {
                if let (Some(k), Some(id)) = (m.key(), m.version_id()) {
                    out.push((strip(k), id.to_string()));
                }
            }
            if res.is_truncated() == Some(true) {
                km = res.next_key_marker().map(String::from);
                vm = res.next_version_id_marker().map(String::from);
                if km.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
        out.sort();
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn put_only_new() {
        let s = MemStore::new(true);
        let until = Utc::now() + chrono::Duration::days(1);
        let r = s.put("a", b"x".to_vec(), Some((LockMode::Compliance, until))).await.unwrap();
        assert!(!r.existed);
        assert!(s.put("a", b"x".to_vec(), None).await.unwrap().existed);
        assert!(s.put("a", b"y".to_vec(), None).await.unwrap_err().to_string().contains("fork"));
        assert!(s.delete("a").await.is_err());
        assert_eq!(s.list("", Some("a")).await.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn sub_store_keeps_its_prefix() {
        let m: std::sync::Arc<dyn ObjectStore> = std::sync::Arc::new(MemStore::new(false));
        let a = Sub::new(m.clone(), "sets/a/");
        let b = Sub::new(m.clone(), "sets/b/");
        a.put("heads/1", b"x".to_vec(), None).await.unwrap();
        b.put("heads/1", b"y".to_vec(), None).await.unwrap();
        assert_eq!(a.list("heads/", None).await.unwrap(), vec!["heads/1"]);
        assert_eq!(a.get("heads/1").await.unwrap().unwrap(), b"x");
        assert_eq!(m.list("sets/", None).await.unwrap().len(), 2);
        assert_eq!(a.list_versions("").await.unwrap().len(), 1);
        assert_eq!(m.list_prefixes("sets/").await.unwrap(), vec!["sets/a/", "sets/b/"]);
    }
}
