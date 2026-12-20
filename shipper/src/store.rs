//! Targets: S3-compatible object stores with Object Lock, and an in-memory stand-in with the same
//! rules for tests.
//!
//! Writing is "put only new": a key that exists with the same content is a repeat (no harm), one
//! with other content is a fork and an error. A record written whole carries its SHA-256
//! (metadata `sha256`, and `x-amz-checksum-sha256` so the store checks the upload); a record in
//! parts is a multipart upload whose every part carries its SHA-256, completed only with
//! `If-None-Match: *`. Every record carries a retention date where the target says so (Object
//! Lock).

use crate::layout::PartRef;
use anyhow::{Context, Result, bail};
use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub key: String,
    /// SHA-256 of a record written whole, composite checksum of one in parts.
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
    /// SHA-256 of a record written whole.
    pub sha256: Option<String>,
    pub retain_until: Option<DateTime<Utc>>,
    /// Size and SHA-256 of every part of a record in parts.
    pub parts: Vec<PartRef>,
}

impl Meta {
    /// The checksum the record is known by: its SHA-256, or the composite one over its parts.
    pub fn checksum(&self) -> Option<String> {
        match &self.sha256 {
            Some(s) => Some(s.clone()),
            None if !self.parts.is_empty() => Some(crate::layout::composite(&self.parts.iter().map(|p| p.sha256.clone()).collect::<Vec<_>>())),
            None => None,
        }
    }
}

/// A part uploaded, with the tag the store gave it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Uploaded {
    pub n: u32,
    pub etag: String,
    pub part: PartRef,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum LockMode {
    #[default]
    Compliance,
    Governance,
}

pub type Lock = Option<(LockMode, DateTime<Utc>)>;

#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Write a new object (or confirm the same one), with a retention date if given.
    async fn put(&self, key: &str, data: Vec<u8>, lock: Lock) -> Result<Receipt>;
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>>;
    /// `len` bytes of an object from `offset` (a part of a record in parts).
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Option<Vec<u8>>>;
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
    /// Begin a record in parts; retention and mode are set here. Returns the upload's id.
    async fn multipart_start(&self, key: &str, lock: Lock) -> Result<String>;
    /// Upload part `n` (from 1) with its SHA-256.
    async fn multipart_part(&self, key: &str, upload: &str, n: u32, data: Vec<u8>) -> Result<Uploaded>;
    /// Complete the record, only if the key is free (`If-None-Match: *`); a key that holds the
    /// same parts is a repeat.
    async fn multipart_complete(&self, key: &str, upload: &str, parts: &[Uploaded]) -> Result<Receipt>;
    async fn multipart_abort(&self, key: &str, upload: &str) -> Result<()>;
    /// Uploads begun and neither completed nor aborted below `prefix`: key, upload id and when
    /// it began, if the store says.
    async fn multipart_list(&self, prefix: &str) -> Result<Vec<(String, String, Option<DateTime<Utc>>)>>;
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
    fn strip(&self, keys: Vec<String>) -> Vec<String> {
        keys.into_iter().filter_map(|k| k.strip_prefix(&self.prefix).map(String::from)).collect()
    }
}

#[async_trait]
impl ObjectStore for Sub {
    async fn put(&self, key: &str, data: Vec<u8>, lock: Lock) -> Result<Receipt> {
        let mut r = self.inner.put(&self.k(key), data, lock).await?;
        r.key = key.into();
        Ok(r)
    }
    async fn get(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.inner.get(&self.k(key)).await
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Option<Vec<u8>>> {
        self.inner.get_range(&self.k(key), offset, len).await
    }
    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        self.inner.head(&self.k(key)).await
    }
    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        let after = start_after.map(|s| self.k(s));
        Ok(self.strip(self.inner.list(&self.k(prefix), after.as_deref()).await?))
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
        Ok(self.strip(self.inner.list_prefixes(&self.k(prefix)).await?))
    }
    async fn extend_retention(&self, key: &str, lock: (LockMode, DateTime<Utc>)) -> Result<()> {
        self.inner.extend_retention(&self.k(key), lock).await
    }
    async fn multipart_start(&self, key: &str, lock: Lock) -> Result<String> {
        self.inner.multipart_start(&self.k(key), lock).await
    }
    async fn multipart_part(&self, key: &str, upload: &str, n: u32, data: Vec<u8>) -> Result<Uploaded> {
        self.inner.multipart_part(&self.k(key), upload, n, data).await
    }
    async fn multipart_complete(&self, key: &str, upload: &str, parts: &[Uploaded]) -> Result<Receipt> {
        let mut r = self.inner.multipart_complete(&self.k(key), upload, parts).await?;
        r.key = key.into();
        Ok(r)
    }
    async fn multipart_abort(&self, key: &str, upload: &str) -> Result<()> {
        self.inner.multipart_abort(&self.k(key), upload).await
    }
    async fn multipart_list(&self, prefix: &str) -> Result<Vec<(String, String, Option<DateTime<Utc>>)>> {
        Ok(self
            .inner
            .multipart_list(&self.k(prefix))
            .await?
            .into_iter()
            .filter_map(|(k, u, t)| k.strip_prefix(&self.prefix).map(|k| (k.to_string(), u, t)))
            .collect())
    }
}

fn check_same(key: &str, have: &Meta, sum: &str) -> Result<()> {
    match have.checksum() {
        Some(h) if h == sum => Ok(()),
        Some(h) => bail!("fork: {key} exists with other content (checksum {h}, new {sum})"),
        None => bail!("{key} exists without a checksum; refusing to treat it as the same"),
    }
}

#[derive(Debug, Clone)]
struct MemObj {
    data: Vec<u8>,
    until: Option<DateTime<Utc>>,
    parts: Vec<PartRef>,
}

impl MemObj {
    fn meta(&self) -> Meta {
        Meta {
            size: self.data.len() as u64,
            sha256: self.parts.is_empty().then(|| crate::journal::sha256_hex(&self.data)),
            retain_until: self.until,
            parts: self.parts.clone(),
        }
    }
}

struct MemUpload {
    key: String,
    started: DateTime<Utc>,
    lock: Lock,
    parts: BTreeMap<u32, Vec<u8>>,
}

/// In-memory target that behaves like a bucket with Object Lock: objects under retention cannot
/// be deleted or replaced. Switches make it misbehave for tests.
#[derive(Default)]
pub struct MemStore {
    objects: Mutex<BTreeMap<String, MemObj>>,
    uploads: Mutex<BTreeMap<String, MemUpload>>,
    pub lock: bool,
    /// Puts that fail (for tests of retries): number of puts still to fail.
    pub fail_puts: Mutex<u32>,
    /// Heads that fail (an ambiguous write: stored, but not confirmed).
    pub fail_heads: Mutex<u32>,
    /// Every request fails (target not reachable).
    pub down: Mutex<bool>,
    /// `put` replaces an object instead of refusing (a store without conditional writes).
    pub overwrite: bool,
    /// `multipart_complete` replaces an object instead of refusing.
    pub overwrite_multipart: bool,
    /// `extend_retention` is refused.
    pub refuse_retention: Mutex<bool>,
    /// Retention may be bypassed when deleting (governance mode with the right to bypass).
    pub bypass: bool,
    /// Parts uploaded, over all uploads (tests of records in parts).
    pub parts_uploaded: Mutex<u32>,
    /// Puts of keys that contain this text fail, this many times.
    pub fail_puts_matching: Mutex<Option<(String, u32)>>,
    /// The most bytes one read returned (tests of the memory bound).
    pub largest_read: Mutex<u64>,
    /// Reads of keys that contain this text fail, this many times.
    pub fail_gets_matching: Mutex<Option<(String, u32)>>,
}

impl MemStore {
    pub fn new(lock: bool) -> MemStore {
        MemStore { lock, ..Default::default() }
    }
    pub fn keys(&self) -> Vec<String> {
        self.objects.lock().unwrap().keys().cloned().collect()
    }
    pub fn tamper(&self, key: &str, f: impl FnOnce(&mut Vec<u8>)) {
        if let Some(o) = self.objects.lock().unwrap().get_mut(key) {
            f(&mut o.data)
        }
    }
    pub fn set_down(&self, down: bool) {
        *self.down.lock().unwrap() = down;
    }
    /// Retention dates of every object.
    pub fn retention(&self) -> BTreeMap<String, Option<DateTime<Utc>>> {
        self.objects.lock().unwrap().iter().map(|(k, o)| (k.clone(), o.until)).collect()
    }
    /// Let every open upload have begun `d` earlier.
    pub fn age_uploads(&self, d: chrono::Duration) {
        for u in self.uploads.lock().unwrap().values_mut() {
            u.started -= d;
        }
    }
    /// Uploads begun and not completed.
    pub fn open_uploads(&self) -> usize {
        self.uploads.lock().unwrap().len()
    }
    /// Let every retention end now (tests of retiring a set).
    pub fn expire_all(&self) {
        for o in self.objects.lock().unwrap().values_mut() {
            o.until = None;
        }
    }
    /// Let the retention of the objects below `prefix` end.
    pub fn expire(&self, prefix: &str) {
        for (_, o) in self.objects.lock().unwrap().iter_mut().filter(|(k, _)| k.starts_with(prefix)) {
            o.until = None;
        }
    }
    fn get_fails(&self, key: &str) -> Result<()> {
        let mut m = self.fail_gets_matching.lock().unwrap();
        if let Some((text, n)) = m.as_mut()
            && *n > 0
            && key.contains(text.as_str())
        {
            *n -= 1;
            bail!("simulated failure reading {key}");
        }
        Ok(())
    }
    fn read(&self, n: usize) {
        let mut l = self.largest_read.lock().unwrap();
        *l = (*l).max(n as u64);
    }
    fn up(&self, what: &str) -> Result<()> {
        if *self.down.lock().unwrap() {
            bail!("target not reachable ({what})");
        }
        Ok(())
    }
    fn until(&self, lock: Lock) -> Option<DateTime<Utc>> {
        if self.lock { lock.map(|l| l.1) } else { None }
    }
}

#[async_trait]
impl ObjectStore for MemStore {
    async fn put(&self, key: &str, data: Vec<u8>, lock: Lock) -> Result<Receipt> {
        self.up(key)?;
        {
            let mut f = self.fail_puts.lock().unwrap();
            if *f > 0 {
                *f -= 1;
                bail!("simulated failure writing {key}");
            }
            let mut m = self.fail_puts_matching.lock().unwrap();
            if let Some((text, n)) = m.as_mut()
                && *n > 0
                && key.contains(text.as_str())
            {
                *n -= 1;
                bail!("simulated failure writing {key}");
            }
        }
        let sha = crate::journal::sha256_hex(&data);
        let mut o = self.objects.lock().unwrap();
        if let Some(have) = o.get(key)
            && !self.overwrite
        {
            check_same(key, &have.meta(), &sha)?;
            return Ok(Receipt {
                key: key.into(),
                sha256: sha,
                size: have.data.len() as u64,
                version_id: None,
                retain_until: have.until,
                existed: true,
            });
        }
        let until = self.until(lock);
        let size = data.len() as u64;
        o.insert(key.into(), MemObj { data, until, parts: vec![] });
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
        self.up(key)?;
        self.get_fails(key)?;
        let d = self.objects.lock().unwrap().get(key).map(|o| o.data.clone());
        self.read(d.as_ref().map_or(0, |d| d.len()));
        Ok(d)
    }
    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Option<Vec<u8>>> {
        self.up(key)?;
        self.get_fails(key)?;
        let d = self.objects.lock().unwrap().get(key).map(|o| {
            let a = (offset as usize).min(o.data.len());
            let b = (offset.saturating_add(len) as usize).min(o.data.len());
            o.data[a..b].to_vec()
        });
        self.read(d.as_ref().map_or(0, |d| d.len()));
        Ok(d)
    }
    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        self.up(key)?;
        {
            let mut f = self.fail_heads.lock().unwrap();
            if *f > 0 {
                *f -= 1;
                bail!("simulated failure reading {key}");
            }
        }
        Ok(self.objects.lock().unwrap().get(key).map(|o| o.meta()))
    }
    async fn list(&self, prefix: &str, start_after: Option<&str>) -> Result<Vec<String>> {
        self.up(prefix)?;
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
        self.up("lock")?;
        Ok(self.lock)
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.up(key)?;
        let mut o = self.objects.lock().unwrap();
        if let Some(MemObj { until: Some(until), .. }) = o.get(key)
            && *until > Utc::now()
            && !self.bypass
        {
            bail!("AccessDenied: {key} is under retention until {until}");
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
        self.up(key)?;
        if *self.refuse_retention.lock().unwrap() {
            bail!("AccessDenied: PutObjectRetention on {key}");
        }
        if !self.lock {
            return Ok(());
        }
        let mut o = self.objects.lock().unwrap();
        let obj = o.get_mut(key).with_context(|| format!("{key} not found"))?;
        if obj.until.is_none_or(|u| u < lock.1) {
            obj.until = Some(lock.1);
        }
        Ok(())
    }
    async fn multipart_start(&self, key: &str, lock: Lock) -> Result<String> {
        self.up(key)?;
        let id = crate::crypto::random_key_hex()[..16].to_string();
        self.uploads.lock().unwrap().insert(
            id.clone(),
            MemUpload {
                key: key.into(),
                started: Utc::now(),
                lock,
                parts: BTreeMap::new(),
            },
        );
        Ok(id)
    }
    async fn multipart_part(&self, key: &str, upload: &str, n: u32, data: Vec<u8>) -> Result<Uploaded> {
        self.up(key)?;
        {
            let mut f = self.fail_puts.lock().unwrap();
            if *f > 0 {
                *f -= 1;
                bail!("simulated failure writing part {n} of {key}");
            }
        }
        let part = PartRef {
            size: data.len() as u64,
            sha256: crate::journal::sha256_hex(&data),
        };
        let mut u = self.uploads.lock().unwrap();
        let up = u.get_mut(upload).filter(|u| u.key == key).with_context(|| format!("no upload {upload} of {key}"))?;
        up.parts.insert(n, data);
        *self.parts_uploaded.lock().unwrap() += 1;
        Ok(Uploaded {
            n,
            etag: format!("\"{}\"", &part.sha256[..16]),
            part,
        })
    }
    async fn multipart_complete(&self, key: &str, upload: &str, parts: &[Uploaded]) -> Result<Receipt> {
        self.up(key)?;
        let up = self
            .uploads
            .lock()
            .unwrap()
            .remove(upload)
            .filter(|u| u.key == key)
            .with_context(|| format!("no upload {upload} of {key}"))?;
        let mut data = vec![];
        let mut refs = vec![];
        for (i, p) in parts.iter().enumerate() {
            anyhow::ensure!(p.n == i as u32 + 1, "parts of {key} out of order");
            let d = up.parts.get(&p.n).with_context(|| format!("part {} of {key} was not uploaded", p.n))?;
            anyhow::ensure!(crate::journal::sha256_hex(d) == p.part.sha256, "part {} of {key}: checksum differs", p.n);
            data.extend_from_slice(d);
            refs.push(p.part.clone());
        }
        let obj = MemObj {
            data,
            until: self.until(up.lock),
            parts: refs,
        };
        let sum = obj.meta().checksum().unwrap_or_default();
        let mut o = self.objects.lock().unwrap();
        if let Some(have) = o.get(key)
            && !self.overwrite_multipart
        {
            // If-None-Match: the store refuses; the same parts are a repeat
            check_same(key, &have.meta(), &sum)?;
            return Ok(Receipt {
                key: key.into(),
                sha256: sum,
                size: have.data.len() as u64,
                version_id: None,
                retain_until: have.until,
                existed: true,
            });
        }
        let (size, until) = (obj.data.len() as u64, obj.until);
        o.insert(key.into(), obj);
        Ok(Receipt {
            key: key.into(),
            sha256: sum,
            size,
            version_id: Some(format!("v{}", o.len())),
            retain_until: until,
            existed: false,
        })
    }
    async fn multipart_abort(&self, _key: &str, upload: &str) -> Result<()> {
        self.up(upload)?;
        self.uploads.lock().unwrap().remove(upload);
        Ok(())
    }
    async fn multipart_list(&self, prefix: &str) -> Result<Vec<(String, String, Option<DateTime<Utc>>)>> {
        self.up(prefix)?;
        Ok(self
            .uploads
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, u)| u.key.starts_with(prefix))
            .map(|(id, u)| (u.key.clone(), id.clone(), Some(u.started)))
            .collect())
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct S3Config {
    pub endpoint: String,
    #[serde(default = "default_region")]
    pub region: String,
    pub bucket: String,
    /// Prefix of all keys of this instance in the bucket (e.g. `i3cm/<instance>/`).
    #[serde(default)]
    pub prefix: String,
    /// Files with the access key and the secret key (by hand); in the drone the keys come from
    /// the secret `s3-credentials`.
    #[serde(default)]
    pub access_key_file: Option<std::path::PathBuf>,
    #[serde(default)]
    pub secret_key_file: Option<std::path::PathBuf>,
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

/// An access key pair for a target; never printed.
#[derive(Clone, PartialEq, Eq)]
pub struct S3Keys {
    pub access_key: String,
    pub secret_key: String,
}

impl std::fmt::Debug for S3Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("S3Keys(..)")
    }
}

impl S3Store {
    /// A store with the keys from `access_key_file` and `secret_key_file`; `ca` adds certificates
    /// (PEM) to the roots of the system.
    pub fn new(c: &S3Config, ca: Option<&[u8]>) -> Result<S3Store> {
        let read = |f: &Option<std::path::PathBuf>, what: &str| -> Result<String> {
            let f = f.as_ref().with_context(|| format!("s3.{what} is not set"))?;
            std::fs::read_to_string(f).with_context(|| format!("cannot read {}", f.display()))
        };
        let keys = S3Keys {
            access_key: read(&c.access_key_file, "access_key_file")?.trim().to_string(),
            secret_key: read(&c.secret_key_file, "secret_key_file")?.trim().to_string(),
        };
        Self::with_keys(c, &keys, ca)
    }

    pub fn with_keys(c: &S3Config, keys: &S3Keys, ca: Option<&[u8]>) -> Result<S3Store> {
        let creds = aws_sdk_s3::config::Credentials::new(&keys.access_key, &keys.secret_key, None, None, "i3cm-shipper");
        let mut conf = aws_sdk_s3::config::Builder::new()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .endpoint_url(&c.endpoint)
            .region(aws_sdk_s3::config::Region::new(c.region.clone()))
            .credentials_provider(creds)
            .force_path_style(c.path_style);
        if let Some(pem) = ca {
            use aws_smithy_http_client::tls;
            let trust = tls::TrustStore::default().with_pem_certificate(pem.to_vec());
            let ctx = tls::TlsContext::builder().with_trust_store(trust).build().context("TLS context with the own CA")?;
            let http = aws_smithy_http_client::Builder::new()
                .tls_provider(tls::Provider::Rustls(tls::rustls_provider::CryptoMode::AwsLc))
                .tls_context(ctx)
                .build_https();
            conf = conf.http_client(http);
        }
        Ok(S3Store {
            client: aws_sdk_s3::Client::from_conf(conf.build()),
            bucket: c.bucket.clone(),
            prefix: c.prefix.clone(),
        })
    }

    fn k(&self, key: &str) -> String {
        format!("{}{}", self.prefix, key)
    }

    /// Size and SHA-256 of every part of a record in parts.
    async fn parts_of(&self, key: &str) -> Result<Vec<PartRef>> {
        use base64::Engine;
        let out = self
            .client
            .get_object_attributes()
            .bucket(&self.bucket)
            .key(self.k(key))
            .object_attributes(aws_sdk_s3::types::ObjectAttributes::ObjectParts)
            .max_parts(10_000)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("parts of {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        let mut parts = vec![];
        if let Some(op) = out.object_parts() {
            for p in op.parts() {
                let sum = p.checksum_sha256().with_context(|| format!("part {:?} of {key} has no SHA-256", p.part_number()))?;
                // a part's checksum is the base64 of its SHA-256
                let raw = base64::engine::general_purpose::STANDARD
                    .decode(sum)
                    .with_context(|| format!("checksum of a part of {key}"))?;
                parts.push(PartRef {
                    size: p.size().unwrap_or(0) as u64,
                    sha256: hex::encode(raw),
                });
            }
        }
        Ok(parts)
    }

    fn mode(m: LockMode) -> aws_sdk_s3::types::ObjectLockMode {
        match m {
            LockMode::Compliance => aws_sdk_s3::types::ObjectLockMode::Compliance,
            LockMode::Governance => aws_sdk_s3::types::ObjectLockMode::Governance,
        }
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
    async fn put(&self, key: &str, data: Vec<u8>, lock: Lock) -> Result<Receipt> {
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

    async fn get_range(&self, key: &str, offset: u64, len: u64) -> Result<Option<Vec<u8>>> {
        if len == 0 {
            return Ok(Some(vec![]));
        }
        let range = format!("bytes={offset}-{}", offset + len - 1);
        match self.client.get_object().bucket(&self.bucket).key(self.k(key)).range(range).send().await {
            Ok(out) => {
                let d = out.body.collect().await.with_context(|| format!("read {key}"))?.into_bytes().to_vec();
                anyhow::ensure!(d.len() as u64 == len, "read {key}: {} bytes of the range, {len} asked", d.len());
                Ok(Some(d))
            }
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => Ok(None),
            Err(e) => bail!("get {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)),
        }
    }

    async fn head(&self, key: &str) -> Result<Option<Meta>> {
        match self
            .client
            .head_object()
            .bucket(&self.bucket)
            .key(self.k(key))
            .checksum_mode(aws_sdk_s3::types::ChecksumMode::Enabled)
            .send()
            .await
        {
            Ok(out) => {
                let sha256 = out.metadata().and_then(|m| m.get("sha256")).cloned();
                // a record in parts carries no sha256 mark: its parts are asked for
                let parts = if sha256.is_none() && out.parts_count().unwrap_or(0) > 0 {
                    self.parts_of(key).await?
                } else {
                    vec![]
                };
                Ok(Some(Meta {
                    size: out.content_length().unwrap_or(0) as u64,
                    sha256,
                    retain_until: out.object_lock_retain_until_date().and_then(smithy_time),
                    parts,
                }))
            }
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
                match e
                    .as_service_error()
                    .map(|s| (aws_sdk_s3::error::ProvideErrorMetadata::code(s), aws_sdk_s3::error::ProvideErrorMetadata::message(s)))
                {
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

    async fn multipart_start(&self, key: &str, lock: Lock) -> Result<String> {
        let mut req = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(self.k(key))
            .checksum_algorithm(aws_sdk_s3::types::ChecksumAlgorithm::Sha256);
        if let Some((mode, until)) = lock {
            req = req
                .object_lock_mode(Self::mode(mode))
                .object_lock_retain_until_date(aws_smithy_types::DateTime::from_secs(until.timestamp()));
        }
        let out = req
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("begin {key} in parts: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        out.upload_id().map(String::from).with_context(|| format!("begin {key} in parts: no upload id"))
    }

    async fn multipart_part(&self, key: &str, upload: &str, n: u32, data: Vec<u8>) -> Result<Uploaded> {
        use base64::Engine;
        use sha2::Digest;
        let raw = sha2::Sha256::digest(&data);
        let part = PartRef {
            size: data.len() as u64,
            sha256: hex::encode(raw),
        };
        let out = self
            .client
            .upload_part()
            .bucket(&self.bucket)
            .key(self.k(key))
            .upload_id(upload)
            .part_number(n as i32)
            .checksum_sha256(base64::engine::general_purpose::STANDARD.encode(raw))
            .body(aws_sdk_s3::primitives::ByteStream::from(data))
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("part {n} of {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        Ok(Uploaded {
            n,
            etag: out.e_tag().unwrap_or_default().to_string(),
            part,
        })
    }

    async fn multipart_complete(&self, key: &str, upload: &str, parts: &[Uploaded]) -> Result<Receipt> {
        use base64::Engine;
        let done = aws_sdk_s3::types::CompletedMultipartUpload::builder()
            .set_parts(Some(
                parts
                    .iter()
                    .map(|p| {
                        aws_sdk_s3::types::CompletedPart::builder()
                            .part_number(p.n as i32)
                            .e_tag(&p.etag)
                            .checksum_sha256(base64::engine::general_purpose::STANDARD.encode(hex::decode(&p.part.sha256).unwrap_or_default()))
                            .build()
                    })
                    .collect(),
            ))
            .build();
        let refs: Vec<PartRef> = parts.iter().map(|p| p.part.clone()).collect();
        let sum = crate::layout::composite(&refs.iter().map(|p| p.sha256.clone()).collect::<Vec<_>>());
        let size = refs.iter().map(|p| p.size).sum();
        match self
            .client
            .complete_multipart_upload()
            .bucket(&self.bucket)
            .key(self.k(key))
            .upload_id(upload)
            .multipart_upload(done)
            .if_none_match("*")
            .send()
            .await
        {
            Ok(out) => Ok(Receipt {
                key: key.into(),
                sha256: sum,
                size,
                version_id: out.version_id().map(String::from),
                retain_until: None,
                existed: false,
            }),
            Err(e) => {
                let precondition = e.raw_response().map(|r| r.status().as_u16() == 412).unwrap_or(false);
                if !precondition {
                    bail!("complete {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e));
                }
                let _ = self.multipart_abort(key, upload).await;
                let have = self.head(key).await?.with_context(|| format!("complete {key}: refused as existing, but not found"))?;
                check_same(key, &have, &sum)?;
                Ok(Receipt {
                    key: key.into(),
                    sha256: sum,
                    size: have.size,
                    version_id: None,
                    retain_until: have.retain_until,
                    existed: true,
                })
            }
        }
    }

    async fn multipart_abort(&self, key: &str, upload: &str) -> Result<()> {
        self.client
            .abort_multipart_upload()
            .bucket(&self.bucket)
            .key(self.k(key))
            .upload_id(upload)
            .send()
            .await
            .map_err(|e| anyhow::anyhow!("abort {key}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
        Ok(())
    }

    async fn multipart_list(&self, prefix: &str) -> Result<Vec<(String, String, Option<DateTime<Utc>>)>> {
        let mut out = vec![];
        let (mut km, mut um): (Option<String>, Option<String>) = (None, None);
        loop {
            let mut req = self.client.list_multipart_uploads().bucket(&self.bucket).prefix(self.k(prefix));
            if let Some(k) = &km {
                req = req.key_marker(k);
            }
            if let Some(u) = &um {
                req = req.upload_id_marker(u);
            }
            let res = req
                .send()
                .await
                .map_err(|e| anyhow::anyhow!("list uploads {prefix}: {}", aws_sdk_s3::error::DisplayErrorContext(e)))?;
            for u in res.uploads() {
                if let (Some(k), Some(id)) = (u.key(), u.upload_id()) {
                    let started = u.initiated().and_then(|t| DateTime::<Utc>::from_timestamp(t.secs(), 0));
                    out.push((k.strip_prefix(&self.prefix).unwrap_or(k).to_string(), id.to_string(), started));
                }
            }
            if res.is_truncated() == Some(true) {
                km = res.next_key_marker().map(String::from);
                um = res.next_upload_id_marker().map(String::from);
                if km.is_none() {
                    break;
                }
            } else {
                break;
            }
        }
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
    async fn records_in_parts() {
        let s = MemStore::new(true);
        let lock = Some((LockMode::Compliance, Utc::now() + chrono::Duration::days(1)));
        let up = s.multipart_start("k", lock).await.unwrap();
        let a = s.multipart_part("k", &up, 1, b"abc".to_vec()).await.unwrap();
        let b = s.multipart_part("k", &up, 2, b"de".to_vec()).await.unwrap();
        assert!(s.head("k").await.unwrap().is_none(), "nothing visible before completion");
        let r = s.multipart_complete("k", &up, &[a.clone(), b.clone()]).await.unwrap();
        let m = s.head("k").await.unwrap().unwrap();
        assert_eq!(m.parts.len(), 2);
        assert_eq!(m.checksum().unwrap(), r.sha256);
        assert!(m.sha256.is_none() && m.retain_until.is_some());
        // a second upload under the same key: refused unless it is the same
        let up2 = s.multipart_start("k", lock).await.unwrap();
        let c = s.multipart_part("k", &up2, 1, b"xyz".to_vec()).await.unwrap();
        assert!(s.multipart_complete("k", &up2, &[c]).await.is_err());
        let up3 = s.multipart_start("k2", lock).await.unwrap();
        s.multipart_abort("k2", &up3).await.unwrap();
        assert_eq!(s.open_uploads(), 0);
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
        let up = a.multipart_start("c/x", None).await.unwrap();
        let l = a.multipart_list("c/").await.unwrap();
        assert_eq!(l.iter().map(|x| (x.0.clone(), x.1.clone())).collect::<Vec<_>>(), vec![("c/x".to_string(), up)]);
    }

    #[tokio::test]
    async fn s3_client_with_an_own_ca() {
        let c: S3Config = toml::from_str("endpoint = \"https://s3.example.org\"\nbucket = \"b\"").unwrap();
        assert!(c.path_style && c.access_key_file.is_none());
        let keys = S3Keys {
            access_key: "a".into(),
            secret_key: "s".into(),
        };
        assert_eq!(format!("{keys:?}"), "S3Keys(..)");
        S3Store::with_keys(&c, &keys, Some(include_bytes!("../tests/support/test-ca.pem"))).unwrap();
        S3Store::with_keys(&c, &keys, None).unwrap();
        // by hand the keys come from files, and a missing one is named
        let e = format!("{:#}", S3Store::new(&c, None).err().unwrap());
        assert!(e.contains("access_key_file"), "{e}");
    }
}
