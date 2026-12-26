//! Sets on a target: listing, descriptors, opening a set with a holder's identity, and
//! retiring a set whose retention has passed.

use crate::crypto::{Identity, SetKey};
use crate::layout::{self, KIND_SET, SetDescriptor, Signed};
use crate::store::ObjectStore;
use anyhow::{Context, Result, bail};
use chrono::{DateTime, Utc};
use serde::Serialize;

/// Ids of the sets on a target, oldest first.
pub async fn list(root: &dyn ObjectStore) -> Result<Vec<String>> {
    let mut out = std::collections::BTreeSet::new();
    for k in root.list_prefixes(layout::SETS).await? {
        if let Some(id) = k.strip_prefix(layout::SETS).and_then(|r| r.strip_suffix('/'))
            && layout::valid_set_id(id)
        {
            out.insert(id.to_string());
        }
    }
    Ok(out.into_iter().collect())
}

/// Whether `new`, which names `old` as its predecessor, has replaced it. While a new set is built
/// beside the old one, the old one still runs: its drone writes head states until the new one
/// caught up, and the last names the successor. Without such a last head state the old set is
/// replaced only when its drone cannot go on with it: another signing key began the new set (the
/// volume was lost), or the old one got no head state since the new one began.
pub(crate) fn has_replaced(new: &SetDescriptor, old: &SetDescriptor, old_heads: &layout::HeadsBody) -> bool {
    old_heads.successor.as_deref() == Some(new.set.as_str()) || new.signing_key != old.signing_key || old_heads.at < new.created_at
}

/// Sets with a valid descriptor and a valid head state, without those another of them replaced
/// ([`has_replaced`]) and without those still being built: the current ones (normally one). Set
/// names alone do not decide: a clock that went back at `new-set` must not make the old set the
/// newest.
pub async fn current(root: std::sync::Arc<dyn ObjectStore>, trusted: &[String], now: DateTime<Utc>) -> Result<Vec<String>> {
    let mut live: std::collections::BTreeMap<String, (SetDescriptor, layout::HeadsBody)> = Default::default();
    for set in list(&*root).await? {
        let Ok(Some(d)) = descriptor(&*root, &set, trusted).await else { continue };
        let sub = crate::store::Sub::new(root.clone(), layout::set_prefix(&set));
        if let Some(h) = crate::replicate::latest_heads(&sub, &set, trusted, now).await.ok().and_then(|x| x.0) {
            live.insert(d.set.clone(), (d, h.body));
        }
    }
    let mut out: std::collections::BTreeSet<String> = live.keys().cloned().collect();
    for (new, _) in live.values() {
        let Some((old, heads)) = new.predecessor.as_ref().and_then(|p| live.get(p)) else {
            continue;
        };
        if has_replaced(new, old, heads) {
            out.remove(&old.set);
        } else {
            tracing::info!(set = %new.set, "being built beside set {}, which still runs", old.set);
            out.remove(&new.set);
        }
    }
    Ok(out.into_iter().collect())
}

/// The set that replaced `set`: a valid set naming it as predecessor, with a valid head state,
/// that is no longer being built ([`has_replaced`]).
pub async fn successor(root: std::sync::Arc<dyn ObjectStore>, set: &str, trusted: &[String], now: DateTime<Utc>) -> Result<Option<String>> {
    let old = descriptor(&*root, set, trusted).await.ok().flatten();
    let sub = crate::store::Sub::new(root.clone(), layout::set_prefix(set));
    let heads = crate::replicate::latest_heads(&sub, set, trusted, now).await?.0;
    for s in list(&*root).await? {
        if s == set {
            continue;
        }
        let Ok(Some(d)) = descriptor(&*root, &s, trusted).await else { continue };
        if d.predecessor.as_deref() != Some(set) {
            continue;
        }
        if let (Some(old), Some(h)) = (&old, &heads)
            && !has_replaced(&d, old, &h.body)
        {
            continue;
        }
        let sub = crate::store::Sub::new(root.clone(), layout::set_prefix(&s));
        if crate::replicate::latest_heads(&sub, &s, trusted, now).await.ok().and_then(|x| x.0).is_some() {
            return Ok(Some(s));
        }
    }
    Ok(None)
}

/// The descriptor of a set, verified with the keys trusted for the instance; `None` if there is
/// none (a set being written, or retired).
pub async fn descriptor(root: &dyn ObjectStore, set: &str, trusted: &[String]) -> Result<Option<SetDescriptor>> {
    let Some(bytes) = root.get(&(layout::set_prefix(set) + layout::DESCRIPTOR)).await? else {
        return Ok(None);
    };
    let d: SetDescriptor = serde_json::from_slice(&Signed::open(&bytes, KIND_SET, trusted).with_context(|| format!("descriptor of set {set}"))?)?;
    anyhow::ensure!(d.v == layout::VERSION, "descriptor of set {set}: unknown version {}", d.v);
    anyhow::ensure!(d.set == set, "descriptor of set {set} names set {}", d.set);
    Ok(Some(d))
}

/// The descriptor of a set, verified only with the signing key it names itself: whose set it is
/// (a drone decides by it whether a set on its target is its own, a lost predecessor's or
/// another drone's). Says nothing about whether that key is trusted.
pub async fn descriptor_self(root: &dyn ObjectStore, set: &str) -> Result<Option<SetDescriptor>> {
    let Some(bytes) = root.get(&(layout::set_prefix(set) + layout::DESCRIPTOR)).await? else {
        return Ok(None);
    };
    descriptor_of(&bytes, set).map(Some)
}

/// The same, for deciding whose set it is: `None` for a descriptor that is missing or does not
/// verify, an error only when the read failed, which is no answer.
pub async fn descriptor_named(root: &dyn ObjectStore, set: &str) -> Result<Option<SetDescriptor>> {
    let bytes = root
        .get(&(layout::set_prefix(set) + layout::DESCRIPTOR))
        .await
        .with_context(|| format!("descriptor of set {set}"))?;
    Ok(bytes.and_then(|b| descriptor_of(&b, set).ok()))
}

/// The same from the bytes of the descriptor.
fn descriptor_of(bytes: &[u8], set: &str) -> Result<SetDescriptor> {
    let s: Signed = serde_json::from_slice(bytes).context("not a signed object")?;
    let claimed: SetDescriptor = serde_json::from_slice(&s.body).with_context(|| format!("descriptor of set {set}"))?;
    let d: SetDescriptor = serde_json::from_slice(&Signed::open(bytes, KIND_SET, std::slice::from_ref(&claimed.signing_key))?)?;
    anyhow::ensure!(d.v == layout::VERSION && d.set == set, "descriptor of set {set}: other version or set");
    Ok(d)
}

/// The key to read a set: none needed for a plain set; for an encrypted one, the data key
/// unwrapped from any holder file one of the identities opens (also holders added later).
pub async fn reader(root: &dyn ObjectStore, d: &SetDescriptor, ids: &[Identity]) -> Result<SetKey> {
    if !d.encrypted {
        return Ok(SetKey::plain_reader(&d.set));
    }
    anyhow::ensure!(!ids.is_empty(), "set {} is encrypted: give a holder's identity", d.set);
    let prefix = layout::set_prefix(&d.set);
    let mut tried = 0;
    for k in root.list(&(prefix.clone() + "holders/"), None).await? {
        let Some(w) = root.get(&k).await? else { continue };
        tried += 1;
        if let Ok(key) = SetKey::unwrap(&d.set, &w, ids, &d.check, true) {
            return Ok(key);
        }
    }
    bail!("none of the identities is a holder of set {} ({tried} holder files tried)", d.set)
}

#[derive(Debug, Serialize)]
pub struct SetInfo {
    pub set: String,
    pub descriptor: Option<SetDescriptor>,
    pub problem: Option<String>,
    pub holder_files: usize,
    pub heads_at: Option<DateTime<Utc>>,
    pub successor: Option<String>,
    pub objects: usize,
}

/// What lies on a target, set by set.
pub async fn info(root: std::sync::Arc<dyn ObjectStore>, trusted: &[String], now: DateTime<Utc>) -> Result<Vec<SetInfo>> {
    let mut out = vec![];
    for set in list(&*root).await? {
        let prefix = layout::set_prefix(&set);
        let (descriptor, problem) = match descriptor(&*root, &set, trusted).await {
            Ok(d) => (d, None),
            Err(e) => (None, Some(format!("{e:#}"))),
        };
        let sub = crate::store::Sub::new(root.clone(), prefix.clone());
        let (h, _) = crate::replicate::latest_heads(&sub, &set, trusted, now).await.unwrap_or((None, vec![]));
        out.push(SetInfo {
            holder_files: root.list(&(prefix.clone() + "holders/"), None).await?.len(),
            objects: root.list(&prefix, None).await?.len(),
            heads_at: h.as_ref().map(|h| h.body.at),
            successor: h.and_then(|h| h.body.successor),
            set,
            descriptor,
            problem,
        });
    }
    Ok(out)
}

#[derive(Debug, Default, Serialize)]
pub struct Retired {
    pub set: String,
    pub successor: Option<String>,
    pub deleted: usize,
    pub refused: usize,
    pub first_refusal: Option<String>,
}

/// Delete every version of a set: the records first, and only when none of them was refused
/// (Object Lock while the retention runs) the holder files and the descriptor, so a set is never
/// left with records but without the means to open them. Stops at the first refusal.
pub async fn retire(root: &dyn ObjectStore, set: &str) -> Result<Retired> {
    anyhow::ensure!(layout::valid_set_id(set), "invalid set id {set:?}");
    let prefix = layout::set_prefix(set);
    let mut r = Retired {
        set: set.into(),
        ..Default::default()
    };
    let meta = |k: &str| k.starts_with(&(prefix.clone() + "holders/")) || k == prefix.clone() + layout::DESCRIPTOR;
    let (keep, records): (Vec<_>, Vec<_>) = root.list_versions(&prefix).await?.into_iter().partition(|(k, _)| meta(k));
    for (k, v) in records.into_iter().chain(keep) {
        match root.delete_version(&k, &v).await {
            Ok(()) => r.deleted += 1,
            Err(e) => {
                r.refused += 1;
                r.first_refusal = Some(format!("{k}: {e:#}"));
                break;
            }
        }
    }
    Ok(r)
}

/// Retire a set that is no longer written: one a newer set replaced, or one at rest (sealed, or
/// every chain closed). Never a set the drone writes now.
pub async fn retire_replaced(root: std::sync::Arc<dyn ObjectStore>, set: &str, trusted: &[String], st: &crate::state::TargetState, now: DateTime<Utc>) -> Result<Retired> {
    let running = [st.cur.as_ref(), st.next.as_ref()].into_iter().flatten().any(|s| s.set == set);
    anyhow::ensure!(!running, "set {set} is being written; it cannot be retired");
    let succ = successor(root.clone(), set, trusted, now).await?;
    let sub = crate::store::Sub::new(root.clone(), layout::set_prefix(set));
    let at_rest = crate::replicate::latest_heads(&sub, set, trusted, now)
        .await?
        .0
        .is_some_and(|h| h.body.at_rest() || h.body.successor.is_some());
    anyhow::ensure!(succ.is_some() || at_rest, "set {set} was not replaced and is not at rest");
    let mut r = retire(&*root, set).await?;
    r.successor = succ;
    Ok(r)
}
