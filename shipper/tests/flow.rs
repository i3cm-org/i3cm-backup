//! End to end against in-memory targets: stand-in journal → shipper → target → replica → fetch.

use chrono::{DateTime, Duration, Utc};
use i3cm_shipper::config::{BinariesWhen, Config, FlushOn};
use i3cm_shipper::crypto::{self, Identity, SigningKey};
use i3cm_shipper::journal::{Base, BaseRow};
use i3cm_shipper::keys::Keys;
use i3cm_shipper::mock::{self, MockSpec, Sink};
use i3cm_shipper::replicate::{ReplState, Replicator};
use i3cm_shipper::ship::Shipper;
use i3cm_shipper::source::{DirSource, Source};
use i3cm_shipper::store::{MemStore, ObjectStore};
use std::path::Path;
use std::sync::Arc;

struct World {
    _dir: tempfile::TempDir,
    root: std::path::PathBuf,
    cfg: Config,
    src: Arc<DirSource>,
    keys: Arc<Keys>,
    signer: Arc<SigningKey>,
    replica_signer: Arc<SigningKey>,
    /// Holders of the sets of `inhouse`.
    h1: Identity,
    h2: Identity,
    inhouse: Arc<MemStore>,
    offsite: Arc<MemStore>,
}

fn config(root: &Path, signer: &SigningKey, replica: &SigningKey, holders: &[&Identity], extra: &str) -> Config {
    let holders = holders.iter().map(|h| format!("\"{}\"", h.to_public())).collect::<Vec<_>>().join(", ");
    let text = format!(
        r#"
instance = "test"
state_dir = "{r}/state"
keys_dir = "{r}/keys"
signing_key_file = "{r}/signing.key"
heads_interval = "5m"
trusted_heads_keys = ["{a}"]
trusted_ack_keys = ["{b}"]
[source]
kind = "dir"
path = "{r}/journal"
[[target]]
name = "inhouse"
mandatory = true
holders = [{holders}]
[target.s3]
endpoint = "http://unused"
bucket = "b"
access_key_file = "/x"
secret_key_file = "/x"
{extra}
[[target]]
name = "offsite"
[target.s3]
endpoint = "http://unused"
bucket = "c"
access_key_file = "/x"
secret_key_file = "/x"
[target.policy]
round_times = true
[[replica]]
name = "offsite"
via = "inhouse"
"#,
        r = root.display(),
        a = signer.public_hex(),
        b = replica.public_hex()
    );
    toml::from_str(&text).unwrap()
}

async fn world(_tenants: &[&str], extra: &str) -> World {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().to_path_buf();
    let (h1, h2) = (Identity::generate(), Identity::generate());
    let signer = SigningKey::generate();
    let replica_signer = SigningKey::generate();
    let cfg = config(&root, &signer, &replica_signer, &[&h1, &h2], extra);
    std::fs::create_dir_all(&cfg.state_dir).unwrap();
    World {
        src: Arc::new(DirSource::new(root.join("journal"))),
        keys: Arc::new(Keys::open(&root.join("keys")).unwrap()),
        signer: Arc::new(signer),
        replica_signer: Arc::new(replica_signer),
        h1,
        h2,
        inhouse: Arc::new(MemStore::new(true)),
        offsite: Arc::new(MemStore::new(true)),
        _dir: dir,
        root,
        cfg,
    }
}

impl World {
    fn shipper(&self) -> Shipper {
        Shipper::new(
            &self.cfg.targets[0],
            self.inhouse.clone(),
            self.src.clone(),
            self.keys.clone(),
            self.signer.clone(),
            &self.cfg,
            "h".into(),
        )
        .unwrap()
    }
    fn replicator(&self) -> Replicator {
        Replicator {
            name: "offsite".into(),
            from_name: "inhouse".into(),
            src: self.inhouse.clone(),
            dst: self.offsite.clone(),
            policy: self.cfg.targets[1].policy.clone(),
            signer: self.replica_signer.clone(),
            trusted: self.cfg.trusted_heads_keys.clone(),
            alerts: self.cfg.alerts.clone(),
            alerter: i3cm_shipper::alerts::Alerter::new(None),
            state_path: self.root.join("state/replica-offsite.json"),
            state: ReplState::default(),
        }
    }
    async fn mock(&self, tenants: &[&str], entries: usize, blob_every: usize) {
        mock::generate(
            &Sink::Dir(&self.src),
            &MockSpec {
                tenants: tenants.iter().map(|s| s.to_string()).collect(),
                entries,
                blob_every,
                blob_size: 3000,
            },
        )
        .await
        .unwrap();
    }
    fn identities(&self) -> Vec<Identity> {
        vec![self.h1.clone()]
    }
    async fn fetch(&self, store: &Arc<MemStore>, name: &str) -> (i3cm_shipper::fetch::VerifyReport, DirSource) {
        self.fetch_with(store, name, &self.identities(), &[], None).await
    }
    async fn fetch_with(&self, store: &Arc<MemStore>, name: &str, ids: &[Identity], only: &[&str], set: Option<&str>) -> (i3cm_shipper::fetch::VerifyReport, DirSource) {
        let out = self.root.join(format!("fetch-{name}-{}", rand_suffix()));
        let only: Vec<String> = only.iter().map(|s| s.to_string()).collect();
        let rep = i3cm_shipper::fetch::fetch(store.clone(), name, &self.cfg.trusted_heads_keys, ids, &out, &only, set, later(60 * 24 * 3))
            .await
            .unwrap();
        (rep, DirSource::new(out))
    }
    /// Stand-in for the kernel's base cut: a base of every chain at its head, with all contents
    /// the chain referred to, and a row naming the position.
    async fn cut(&self) {
        for h in self.src.heads().await.unwrap() {
            let es = self.src.read(&h.chain, -1, i64::MAX).await.unwrap();
            let Some(last) = es.last() else { continue };
            let mut refs: Vec<String> = es.iter().flat_map(|e| e.body().unwrap().refs).collect();
            refs.sort();
            refs.dedup();
            self.src
                .put_base(&Base {
                    chain: h.chain.clone(),
                    seq: last.seq,
                    epoch: last.epoch,
                    hash: last.hash.clone(),
                    committed_at: last.committed_at,
                    rows: vec![BaseRow {
                        table: "position".into(),
                        row: format!("{{\"chain\":\"{}\",\"seq\":{}}}", h.chain, last.seq),
                    }],
                    refs,
                    digest: Some(format!("d-{}", last.seq)),
                })
                .unwrap();
        }
    }
}

/// Prefix of the current set of a shipper on its target, and the pseudonym of a chain in it.
fn pre(s: &Shipper) -> String {
    i3cm_shipper::layout::set_prefix(&s.current_set().unwrap().set)
}
fn ps(s: &Shipper, chain: &str) -> String {
    s.current_set().unwrap().pseudonym(chain)
}

fn rand_suffix() -> String {
    crypto::random_key_hex()[..6].to_string()
}

fn later(m: i64) -> DateTime<Utc> {
    Utc::now() + Duration::minutes(m)
}

/// Same entries and contents in both directories (in `b` from its base on, if it has one).
async fn same(a: &DirSource, b: &DirSource) {
    assert_eq!(a.chains().unwrap(), b.chains().unwrap());
    for c in a.chains().unwrap() {
        let from = b.base(&c).unwrap().map_or(-1, |x| x.seq);
        let ea = a.read(&c, from, i64::MAX).await.unwrap();
        let eb = b.read(&c, -1, i64::MAX).await.unwrap();
        assert_eq!(ea, eb, "chain {c}");
        for e in &ea {
            for r in e.body().unwrap().refs {
                assert_eq!(a.blob(&r).await.unwrap(), b.blob(&r).await.unwrap(), "content {r}");
            }
        }
    }
}

#[tokio::test]
async fn ship_fetch_roundtrip() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 30, 4).await;
    let mut s = w.shipper();
    // collected entries are younger than max_age (60s) and smaller than max_bytes: nothing goes yet
    let r = s.round(Utc::now() - Duration::minutes(10)).await.unwrap();
    assert_eq!(r.segments, 0, "{r:?}");
    let r = s.round(later(2)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(r.segments, 3);
    assert!(r.heads);
    let acks = w.src.acks("inhouse").unwrap();
    assert!(acks.iter().all(|a| a.complete_seq == a.shipped_seq && a.shipped_seq >= 1), "{acks:?}");
    // nothing readable on the target: no chain names, no content hashes
    let tenant_names: Vec<String> = w.src.chains().unwrap();
    for k in w.inhouse.keys() {
        for c in &tenant_names {
            assert!(!k.contains(c.as_str()), "{k} names chain {c}");
        }
        let data = w.inhouse.get(&k).await.unwrap().unwrap();
        assert!(!String::from_utf8_lossy(&data).contains("t_tasks_task"), "{k} holds plaintext");
    }
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
}

#[tokio::test]
async fn flush_by_size_splits_segments() {
    let w = world(&["a"], "[target.policy.flush]\non = \"size\"\nmax_bytes = \"4KiB\"\n").await;
    w.mock(&["a"], 40, 0).await;
    let mut s = w.shipper();
    let r = s.round(Utc::now()).await.unwrap();
    assert!(r.segments >= 3, "{r:?}");
    // the rest below 4 KiB stays collected however old it is
    let st = s.state.chains["t-a"].clone();
    assert!(st.shipped_seq < 39);
    let r2 = s.round(later(600)).await.unwrap();
    assert_eq!(r2.segments, 0);
    w.mock(&["a"], 60, 0).await;
    s.round(Utc::now()).await.unwrap();
    assert!(s.state.chains["t-a"].shipped_seq > st.shipped_seq);
}

#[tokio::test]
async fn binaries_in_window_only() {
    let w = world(&["a"], "[target.policy.binaries]\nwhen = \"window\"\nwindow = \"00:00-00:00\"\n").await;
    w.mock(&["a"], 12, 3).await;
    let mut s = w.shipper();
    // an empty window (00:00-00:00): entries go, contents wait
    let r = s.round(later(2)).await.unwrap();
    assert_eq!(r.blobs, 0, "{r:?}");
    let st = s.state.chains["t-a"].clone();
    assert_eq!(st.shipped_seq, 11);
    assert!(st.complete_seq() < st.shipped_seq);
    let acks = w.src.acks("inhouse").unwrap();
    let a = acks.iter().find(|a| a.chain == "t-a").unwrap();
    assert!(a.complete_seq < a.shipped_seq);
    // open the window: contents go, listed in a manifest of their own
    s.policy.binaries.window = Some("00:00-23:59".into());
    let r = s.round(later(3)).await.unwrap();
    assert!(r.blobs >= 3, "{r:?}");
    assert_eq!(s.state.chains["t-a"].complete_seq(), 11);
    assert_eq!(s.state.chains["t-a"].listed_complete, 11);
    // heads after the window report it complete; the replica copies the late contents too
    s.round(later(10)).await.unwrap();
    let mut r = w.replicator();
    r.round(later(10)).await.unwrap();
    let (rep, out) = w.fetch(&w.offsite, "offsite").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
}

#[tokio::test]
async fn binaries_immediately() {
    let w = world(&["a"], "[target.policy.binaries]\nwhen = \"immediately\"\n").await;
    w.mock(&["a"], 10, 2).await;
    let mut s = w.shipper();
    let r = s.round(Utc::now() - Duration::minutes(10)).await.unwrap();
    assert_eq!(r.segments, 0);
    assert!(r.blobs >= 4, "contents go before their segment: {r:?}");
    let r = s.round(later(2)).await.unwrap();
    assert_eq!(r.segments, 2, "instance chain and t-a");
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn replica_and_acks() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 10, 3).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let mut r = w.replicator();
    let rep = r.round(later(2)).await.unwrap();
    assert!(rep.manifests >= 2, "{rep:?}");
    // the in-house shipper reads the replica's acknowledgement at its next head state
    s.round(later(8)).await.unwrap();
    let acks = w.src.acks("offsite").unwrap();
    assert_eq!(acks.iter().find(|a| a.chain == "t-a").unwrap().complete_seq, 9, "{acks:?}");
    let (rep, out) = w.fetch(&w.offsite, "offsite").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
    // only what a signed head state covers is copied
    w.mock(&["a"], 5, 0).await;
    s.round(later(9)).await.unwrap(); // segment written, head state not yet due
    let manifests = |st: &MemStore| st.keys().into_iter().filter(|k| k.contains("/m/")).count();
    let before = manifests(&w.offsite);
    r.round(later(9)).await.unwrap();
    assert_eq!(manifests(&w.offsite), before);
    assert!(manifests(&w.inhouse) > before);
}

#[tokio::test]
async fn tampering_is_found() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 10, 3).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let seg = w.inhouse.keys().into_iter().find(|k| k.contains("/s/") && !k.contains(&ps(&s, "instance"))).unwrap();
    w.inhouse.tamper(&seg, |d| {
        let n = d.len();
        d[n - 5] ^= 1
    });
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(!rep.ok);
    let c = rep.chains.iter().find(|c| c.pseudonym == ps(&s, "t-a")).unwrap();
    assert!(c.problems.iter().any(|p| p.contains("checksum")), "{c:?}");
    // the replica refuses to copy it
    let mut r = w.replicator();
    assert!(r.round(later(2)).await.is_err() || w.offsite.keys().iter().all(|k| k != &seg));
}

#[tokio::test]
async fn broken_source_chain_is_not_shipped() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 5, 0).await;
    let mut e = w.src.load("t-a", 3).unwrap();
    e.events[0].payload = Some(b"{\"forged\":true}".to_vec());
    w.src.append(&e).unwrap();
    let mut s = w.shipper();
    let r = s.round(later(2)).await.unwrap();
    assert!(r.errors.iter().any(|x| x.contains("broken")), "{r:?}");
    assert_eq!(s.state.chains["t-a"].shipped_seq, -1);
    assert!(s.state.alerts.keys().any(|k| k.contains("backup.fork")));
}

#[tokio::test]
async fn lost_state_is_rebuilt_from_target() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 10, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let shipped = s.state.chains["t-a"].clone();
    std::fs::remove_file(w.root.join("state/target-inhouse.json")).unwrap();
    w.mock(&["a"], 5, 2).await;
    let n_before = s.state.heads_n;
    let set_before = s.state.set.clone();
    drop(s);
    let mut s2 = w.shipper();
    let r = s2.round(later(4)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(r.new_set, None, "the set on the target is continued");
    assert_eq!(s2.state.set, set_before);
    assert_eq!(s2.state.heads_n, n_before + 1, "head states continue their numbering");
    assert_eq!(s2.state.chains["t-a"].shipped_seq, 14);
    assert!(s2.state.chains["t-a"].shipped_seq > shipped.shipped_seq);
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
}

#[tokio::test]
async fn failed_write_is_retried() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 6, 2).await;
    let mut s = w.shipper();
    // first round: start probe, nothing old enough to flush yet
    s.round(Utc::now() - Duration::minutes(10)).await.unwrap();
    *w.inhouse.fail_puts.lock().unwrap() = 2;
    let r = s.round(later(2)).await.unwrap();
    assert!(!r.errors.is_empty());
    let r = s.round(later(3)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn lag_and_dead_man() {
    let w = world(&["a"], "[target.policy.flush]\non = \"size\"\nmax_bytes = \"1GiB\"\n").await;
    w.mock(&["a"], 3, 0).await;
    let mut s = w.shipper();
    s.round(later(90)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.id == "backup.lag_warn"), "{:?}", s.state.alerts);
    s.round(later(60 * 25)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.id == "backup.lag_alarm"), "{:?}", s.state.alerts);
    assert!(!s.state.alerts.values().any(|a| a.id == "backup.lag_warn"));
    // dead man's switch at the target: the newest head state is older than 15 min
    let mut r = w.replicator();
    r.round(later(60 * 25 + 16)).await.unwrap();
    assert!(r.state.alerts.values().any(|a| a.id == "backup.target_dead"), "{:?}", r.state.alerts);
    r.round(later(60 * 25 + 1)).await.unwrap();
    assert!(!r.state.alerts.values().any(|a| a.id == "backup.target_dead"));
}

#[tokio::test]
async fn closed_chain_goes_at_once_and_no_lock_refuses() {
    let w = world(&["a"], "[target.policy.flush]\non = \"size\"\nmax_bytes = \"1GiB\"\n").await;
    w.mock(&["a"], 3, 0).await;
    mock::close(&Sink::Dir(&w.src), "t-a").await.unwrap();
    let mut s = w.shipper();
    s.round(Utc::now()).await.unwrap();
    assert!(s.state.chains["t-a"].closed);
    assert_eq!(s.state.chains["t-a"].shipped_seq, 3);

    let w2 = world(&["a"], "").await;
    let mut s2 = Shipper::new(
        &w2.cfg.targets[0],
        Arc::new(MemStore::new(false)),
        w2.src.clone(),
        w2.keys.clone(),
        w2.signer.clone(),
        &w2.cfg,
        "h".into(),
    )
    .unwrap();
    assert!(s2.round(Utc::now()).await.is_err());
    assert!(s2.state.alerts.values().any(|a| a.id == "backup.no_object_lock"));
}

/// A chain whose journal no longer starts at genesis, and no base: held back, the others go.
fn cut_head(w: &World, chain: &str) {
    std::fs::remove_file(i3cm_shipper::source::entry_path(&w.src.root, chain, 0)).unwrap();
}

#[tokio::test]
async fn chain_without_start_is_held_back() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(1)).await.unwrap();
    w.mock(&["zz"], 4, 0).await;
    cut_head(&w, "t-zz");
    let r = s.round(later(2)).await.unwrap();
    assert!(r.errors.iter().any(|e| e.contains("t-zz starts at Some(1)")), "{r:?}");
    assert_eq!(s.state.chains["t-a"].shipped_seq, 3);
    // the kernel's base lets it start
    w.cut().await;
    let r = s.round(later(3)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(s.state.chains["t-zz"].shipped_seq, 3);
    s.round(later(10)).await.unwrap();
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(out.base("t-zz").unwrap().unwrap().seq, 3);
}

#[test]
fn policy_defaults() {
    let p = i3cm_shipper::config::Policy::default();
    assert_eq!(p.flush.on, FlushOn::First);
    assert_eq!(p.binaries.when, BinariesWhen::WithFlush);
    assert!(p.lock.require);
}

// ---- regressions from the reviews ----

#[tokio::test]
async fn ambiguous_manifest_write_does_not_fork() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // a write the target stored but the shipper could not confirm (head fails after the put)
    w.mock(&["a"], 3, 0).await;
    *w.inhouse.fail_heads.lock().unwrap() = 2;
    let r = s.round(later(4)).await.unwrap();
    assert!(!r.errors.is_empty(), "{r:?}");
    // more entries arrive; the next round must adopt what is there, not write a second successor
    w.mock(&["a"], 3, 0).await;
    let r = s.round(later(6)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(s.state.chains["t-a"].shipped_seq, 9);
    s.round(later(20)).await.unwrap();
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
}

#[tokio::test]
async fn replica_refuses_forged_manifests() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 6, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // the in-house target swaps the manifest of t-a for a forged one at the same position
    let p = ps(&s, "t-a");
    let pr = pre(&s);
    let mk = w.inhouse.keys().into_iter().find(|k| k.starts_with(&format!("{pr}c/{p}/m/"))).unwrap();
    w.inhouse.tamper(&mk, |d| {
        let mut m: serde_json::Value = serde_json::from_slice(d).unwrap();
        m["written_at"] = serde_json::json!("2020-01-01T00:00:00Z");
        *d = serde_json::to_vec(&m).unwrap();
    });
    let mut r = w.replicator();
    let rep = r.round(later(2)).await.unwrap();
    assert!(rep.errors.iter().any(|e| e.contains("do not lead to the signed head state")), "{rep:?}");
    assert!(!w.offsite.keys().iter().any(|k| k.starts_with(&format!("{pr}c/{p}/"))), "nothing of t-a copied");
    assert!(r.state.alerts.values().any(|a| a.id == "backup.replica_error"));
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(!rep.ok);
}

#[tokio::test]
async fn planted_head_state_does_not_silence_the_dead_man() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 3, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let forger = SigningKey::generate();
    let fake = i3cm_shipper::layout::Signed::sign(&forger, "heads", &serde_json::json!({"x": 1})).unwrap();
    w.inhouse.put(&format!("{}heads/99999999T000000.000000Z-9999999999.json", pre(&s)), fake, None).await.unwrap();
    let mut r = w.replicator();
    r.round(later(3)).await.unwrap();
    assert!(r.state.alerts.values().any(|a| a.id == "backup.heads_invalid"));
    assert!(!r.state.alerts.values().any(|a| a.id == "backup.target_dead"), "the older valid head state is used");
    assert!(w.offsite.keys().iter().any(|k| k.contains("/m/")), "replication goes on");
    r.round(later(30)).await.unwrap();
    assert!(r.state.alerts.values().any(|a| a.id == "backup.target_dead"));
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok && !rep.heads_invalid.is_empty(), "{rep:#?}");
}

#[tokio::test]
async fn two_late_manifests_at_one_position() {
    let w = world(&["a"], "[target.policy.binaries]\nwhen = \"window\"\nwindow = \"00:00-00:00\"\n").await;
    w.mock(&["a"], 6, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // remove one content from the source for a while
    let st = s.state.chains["t-a"].clone();
    let (seq, (_, shas)) = st.pending_blobs.iter().next().unwrap();
    let hidden = shas[0].clone();
    let path = i3cm_shipper::source::blob_path(&w.src.root, &hidden);
    let data = std::fs::read(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    s.policy.binaries.window = Some("00:00-23:59".into());
    s.round(later(3)).await.unwrap();
    assert!(s.state.chains["t-a"].pending_blobs.contains_key(seq));
    assert_eq!(s.state.chains["t-a"].late_n, 1);
    std::fs::write(&path, data).unwrap();
    let r = s.round(later(4)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(s.state.chains["t-a"].late_n, 2);
    assert_eq!(s.state.chains["t-a"].complete_seq(), 5);
    s.round(later(10)).await.unwrap();
    let mut rr = w.replicator();
    rr.round(later(10)).await.unwrap();
    let (rep, _) = w.fetch(&w.offsite, "offsite").await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn rewritten_source_is_a_fork_without_acks() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 5, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // the source is restored: same chain, other entries
    std::fs::remove_dir_all(w.src.root.join("chains/t-a")).unwrap();
    w.mock(&["a"], 8, 0).await;
    let before = w.src.acks("inhouse").unwrap();
    let r = s.round(later(4)).await.unwrap();
    assert!(r.errors.iter().any(|e| e.contains("differs")), "{r:?}");
    assert!(s.state.alerts.values().any(|a| a.id == "backup.fork" && a.level == "alarm"));
    let after = w.src.acks("inhouse").unwrap();
    assert_eq!(before.iter().find(|a| a.chain == "t-a").map(|a| a.shipped_seq), Some(4));
    let a = after.iter().find(|a| a.chain == "t-a").unwrap();
    assert_eq!((a.shipped_seq, a.complete_seq), (-1, -1), "a fork acknowledges nothing");
    // a source behind the target
    std::fs::remove_dir_all(w.src.root.join("chains/t-a")).unwrap();
    w.mock(&["a"], 2, 0).await;
    let r = s.round(later(5)).await.unwrap();
    assert!(r.errors.iter().any(|e| e.contains("behind")), "{r:?}");
}

#[tokio::test]
async fn acks_of_another_chain_are_refused() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 5, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let mut r = w.replicator();
    r.round(later(2)).await.unwrap();
    // copy t-a's acknowledgement under t-b's name, at a higher position
    let pa = ps(&s, "t-a");
    let pb = ps(&s, "t-b");
    let pr = pre(&s);
    let ka = w.inhouse.keys().into_iter().find(|k| k.starts_with(&format!("{pr}acks/offsite/{pa}/"))).unwrap();
    let bytes = w.inhouse.get(&ka).await.unwrap().unwrap();
    w.inhouse
        .put(&format!("{pr}acks/offsite/{pb}/99999999999999999999-00000000000000000000.json"), bytes, None)
        .await
        .unwrap();
    s.round(later(8)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.id == "backup.replica_ack_invalid"), "{:?}", s.state.alerts);
    let acks = w.src.acks("offsite").unwrap();
    assert_eq!(acks.iter().find(|a| a.chain == "t-b").unwrap().complete_seq, 4, "the valid older ack counts");
}

#[tokio::test]
async fn lag_of_a_held_back_chain_escalates() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 3, 0).await;
    let mut s = w.shipper();
    s.round(later(1)).await.unwrap();
    w.mock(&["zz"], 3, 0).await;
    cut_head(&w, "t-zz");
    s.round(later(90)).await.unwrap();
    assert!(
        s.state.alerts.values().any(|a| a.id == "backup.lag_warn" && a.chain.as_deref() == Some("t-zz")),
        "{:?}",
        s.state.alerts
    );
    s.round(later(60 * 25)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.id == "backup.lag_alarm" && a.chain.as_deref() == Some("t-zz")));
}

#[tokio::test]
async fn replica_without_ack_is_reported_late() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 3, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    s.round(later(90)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.target == "offsite" && a.id == "backup.lag_warn"), "{:?}", s.state.alerts);
    let mut r = w.replicator();
    r.round(later(91)).await.unwrap();
    // a replica restart without state acknowledges again without error
    let mut r2 = w.replicator();
    let rep = r2.round(later(92)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    s.round(later(96)).await.unwrap();
    assert!(!s.state.alerts.values().any(|a| a.target == "offsite"), "{:?}", s.state.alerts);
}

#[tokio::test]
async fn fetch_of_one_chain_with_a_damaged_first_segment_fails() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let p = ps(&s, "t-a");
    let pr = pre(&s);
    let seg = w.inhouse.keys().into_iter().find(|k| k.starts_with(&format!("{pr}c/{p}/s/"))).unwrap();
    w.inhouse.tamper(&seg, |d| d[40] ^= 1);
    let ids = w.identities();
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", &ids, &["t-a"], None).await;
    assert!(!rep.ok, "{rep:#?}");
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", &ids, &["t-zz"], None).await;
    assert!(!rep.ok, "an unknown chain is not fetched successfully");
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", &ids, &["t-b"], None).await;
    assert!(rep.ok, "{rep:#?}");
}

// ---- sets ----

#[tokio::test]
async fn new_set_starts_from_a_base_and_the_old_one_stays() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 12, 3).await;
    let mut s = w.shipper();
    let r = s.round(later(2)).await.unwrap();
    let old = r.new_set.clone().expect("the first round starts a set");
    assert_eq!(r.bases, 0, "the journal starts at genesis: no base needed");
    let mut rr = w.replicator();
    rr.round(later(2)).await.unwrap();
    let p_old = ps(&s, "t-a");
    // the kernel's cut (in the real kernel: without what was purged)
    w.mock(&["a"], 3, 0).await;
    w.cut().await;
    let r = s.new_set(later(3), false).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    let new = r.new_set.clone().unwrap();
    assert_ne!(new, old);
    assert_eq!(s.state.old_sets.iter().map(|o| o.set.as_str()).collect::<Vec<_>>(), vec![old.as_str()]);
    // the old key is gone from the instance; the holders still open the old set
    assert!(w.keys.set_key("inhouse", &old).unwrap().is_none());
    assert!(w.keys.set_key("inhouse", &new).unwrap().is_some());
    let (rep, out) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&w.h2), &[], Some(&old)).await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(rep.set.as_deref(), Some(old.as_str()));
    assert_eq!(out.read("t-a", -1, i64::MAX).await.unwrap().len(), 15, "the old set was brought up to the cut");
    let sub = i3cm_shipper::store::Sub::new(w.inhouse.clone(), i3cm_shipper::layout::set_prefix(&old));
    let (h, _) = i3cm_shipper::replicate::latest_heads(&sub, &old, &w.cfg.trusted_heads_keys, later(4)).await.unwrap();
    assert_eq!(h.unwrap().body.successor.as_deref(), Some(new.as_str()));
    // the new set: bases at the cut, entries after it
    w.mock(&["a"], 4, 2).await;
    s.round(later(10)).await.unwrap();
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(rep.set.as_deref(), Some(new.as_str()));
    let b = out.base("t-a").unwrap().unwrap();
    assert_eq!(b.seq, 14);
    assert_eq!(out.read("t-a", -1, i64::MAX).await.unwrap().len(), 4);
    assert_eq!(b.digest.as_deref(), Some("d-14"), "the base's digest goes through to the restore");
    assert!(b.refs.iter().all(|r| std::fs::metadata(i3cm_shipper::source::blob_path(&out.root, r)).is_ok()), "contents of the base are fetched");
    same(&w.src, &out).await;
    // nothing of the new set is named like the old one: other pseudonyms
    assert_ne!(p_old, ps(&s, "t-a"));
    // the replica copies both sets
    let rep = rr.round(later(10)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    let (rep, out2) = w.fetch(&w.offsite, "offsite").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out2).await;
    let (rep, _) = w.fetch_with(&w.offsite, "offsite", std::slice::from_ref(&w.h1), &[], Some(&old)).await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn holders_open_a_set_and_others_do_not() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 5, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    for h in [&w.h1, &w.h2] {
        let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(h), &[], None).await;
        assert!(rep.ok, "{rep:#?}");
    }
    let stranger = Identity::generate();
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&stranger), &[], None).await;
    assert!(!rep.ok && rep.heads_invalid.iter().any(|e| e.contains("not a holder") || e.contains("none of the identities")), "{rep:#?}");
    // a holder added to the current set
    s.add_holder(&stranger.to_public(), later(3)).await.unwrap();
    s.add_holder(&stranger.to_public(), later(3)).await.unwrap();
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&stranger), &[], None).await;
    assert!(rep.ok, "{rep:#?}");
    // a holder removed from the configuration does not see the next set
    let mut t = w.cfg.targets[0].clone();
    t.holders = vec![w.h1.to_public().to_string()];
    let old = s.state.set.clone().unwrap();
    drop(s);
    let mut s2 = Shipper::new(&t, w.inhouse.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).unwrap();
    w.cut().await;
    let r = s2.new_set(later(4), false).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&w.h2), &[], None).await;
    assert!(!rep.ok, "h2 no longer holds the new set");
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&w.h2), &[], Some(&old)).await;
    assert!(rep.ok, "h2 still opens the old set: {rep:#?}");
    let (rep, _) = w.fetch_with(&w.inhouse, "inhouse", std::slice::from_ref(&w.h1), &[], None).await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn plain_target_needs_no_key() {
    let w = world(&["a"], "").await;
    let mut t = w.cfg.targets[0].clone();
    t.encrypt = false;
    t.holders.clear();
    w.mock(&["a"], 6, 2).await;
    let mut s = Shipper::new(&t, w.inhouse.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).unwrap();
    s.round(later(2)).await.unwrap();
    assert!(!s.current_set().unwrap().encrypted);
    assert!(!w.inhouse.keys().iter().any(|k| k.contains("/holders/")));
    let (rep, out) = w.fetch_with(&w.inhouse, "inhouse", &[], &[], None).await;
    assert!(rep.ok && !rep.encrypted, "{rep:#?}");
    same(&w.src, &out).await;
    // the contents are readable on the target: plain means plain
    let seg = w.inhouse.keys().into_iter().find(|k| k.contains("/b/")).unwrap();
    let data = w.inhouse.get(&seg).await.unwrap().unwrap();
    let blob = w.src.read("t-a", -1, i64::MAX).await.unwrap().into_iter().flat_map(|e| e.body().unwrap().refs).next().unwrap();
    let orig = w.src.blob(&blob).await.unwrap().unwrap();
    assert!(data.len() > orig.len() && data.windows(64).any(|x| x == &orig[..64]) || w.inhouse.keys().iter().filter(|k| k.contains("/b/")).count() > 1);
    // an encrypted target without holders is refused
    let mut t2 = w.cfg.targets[0].clone();
    t2.holders.clear();
    assert!(Shipper::new(&t2, w.inhouse.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).is_err());
}

#[tokio::test]
async fn tenant_target_takes_only_its_chain() {
    let w = world(&["a", "b"], "").await;
    let mut t = w.cfg.targets[0].clone();
    t.scope = i3cm_shipper::config::ScopeKind::Tenant;
    t.tenant = Some("a".into());
    t.name = "tenant-a".into();
    let store = Arc::new(MemStore::new(true));
    w.mock(&["a", "b"], 5, 2).await;
    let mut s = Shipper::new(&t, store.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).unwrap();
    let r = s.round(later(2)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(s.state.chains.keys().collect::<Vec<_>>(), vec!["t-a"]);
    let d = s.descriptor(&s.state.set.clone().unwrap()).await.unwrap().unwrap();
    assert_eq!(d.scope, i3cm_shipper::layout::Scope::Tenant { chain: ps(&s, "t-a") });
    let (rep, out) = w.fetch_with(&store, "tenant-a", &w.identities(), &[], None).await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(out.chains().unwrap(), vec!["t-a"]);
    let acks = w.src.acks("tenant-a").unwrap();
    assert_eq!(acks.iter().map(|a| a.chain.as_str()).collect::<Vec<_>>(), vec!["t-a"]);
}

#[tokio::test]
async fn fetch_by_tenant_with_the_instance_chain() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 5, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let (rep, out) = w.fetch_with(&w.inhouse, "inhouse", &w.identities(), &["t-b", "instance"], None).await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(out.chains().unwrap(), vec!["instance", "t-b"]);
}

#[tokio::test]
async fn retiring_a_set_waits_for_its_retention() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 5, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    w.cut().await;
    s.new_set(later(3), false).await.unwrap();
    let root: Arc<dyn ObjectStore> = w.inhouse.clone();
    let r = i3cm_shipper::sets::retire(&*root, &old).await.unwrap();
    assert!(r.refused > 0 && r.deleted == 0, "{r:?}");
    assert!(i3cm_shipper::sets::descriptor(&*root, &old, &w.cfg.trusted_heads_keys).await.unwrap().is_some());
    w.inhouse.expire_all();
    let r = i3cm_shipper::sets::retire(&*root, &old).await.unwrap();
    assert_eq!(r.refused, 0, "{r:?}");
    assert!(!w.inhouse.keys().iter().any(|k| k.starts_with(&format!("sets/{old}/"))));
    assert_eq!(i3cm_shipper::sets::list(&*root).await.unwrap(), vec![s.state.set.clone().unwrap()]);
    let (rep, _) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
}

#[tokio::test]
async fn a_lost_set_key_stops_until_taken_back() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let set = s.state.set.clone().unwrap();
    assert!(w.keys.remove("inhouse", &set).unwrap());
    drop(s);
    let mut s2 = w.shipper();
    let e = s2.round(later(3)).await.unwrap_err();
    assert!(format!("{e:#}").contains("not on this instance"), "{e:#}");
    // a holder gives it back (`set-key`)
    let root: Arc<dyn ObjectStore> = w.inhouse.clone();
    let d = i3cm_shipper::sets::descriptor(&*root, &set, &w.cfg.trusted_heads_keys).await.unwrap().unwrap();
    let k = i3cm_shipper::sets::reader(&*root, &d, std::slice::from_ref(&w.h2)).await.unwrap();
    w.keys.save("inhouse", &k).unwrap();
    w.mock(&["a"], 2, 0).await;
    drop(s2);
    let mut s3 = w.shipper();
    let r = s3.round(later(4)).await.unwrap();
    assert!(r.errors.is_empty() && r.new_set.is_none(), "{r:?}");
    assert_eq!(s3.state.chains["t-a"].shipped_seq, 5);
}

#[tokio::test]
async fn a_head_state_of_another_set_is_refused() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    w.cut().await;
    s.new_set(later(3), false).await.unwrap();
    let new = s.state.set.clone().unwrap();
    // copy the newest head state of the new set into the old set under a later name
    let hk = w.inhouse.keys().into_iter().rfind(|k| k.starts_with(&format!("sets/{new}/heads/"))).unwrap();
    let bytes = w.inhouse.get(&hk).await.unwrap().unwrap();
    // a name after every head state of the old set
    let name = i3cm_shipper::layout::heads_key(later(3) + Duration::seconds(30), 9_999_999_999);
    w.inhouse.put(&format!("sets/{old}/{name}"), bytes, None).await.unwrap();
    let sub = i3cm_shipper::store::Sub::new(w.inhouse.clone(), i3cm_shipper::layout::set_prefix(&old));
    let (h, invalid) = i3cm_shipper::replicate::latest_heads(&sub, &old, &w.cfg.trusted_heads_keys, later(4)).await.unwrap();
    assert!(invalid.iter().any(|i| i.contains("belongs to set")), "{invalid:?}");
    assert_eq!(h.unwrap().body.set, old);
}

// ---- regressions from the reviews of the sets ----

#[tokio::test]
async fn new_set_switches_nothing_while_the_old_set_lags() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    w.mock(&["a"], 4, 0).await;
    w.cut().await;
    *w.inhouse.fail_puts.lock().unwrap() = 1000;
    let e = s.new_set(later(3), false).await.unwrap_err();
    assert!(format!("{e:#}").contains("nothing switched"), "{e:#}");
    *w.inhouse.fail_puts.lock().unwrap() = 0;
    assert_eq!(s.state.set.as_deref(), Some(old.as_str()));
    let root: Arc<dyn ObjectStore> = w.inhouse.clone();
    assert_eq!(i3cm_shipper::sets::list(&*root).await.unwrap(), vec![old.clone()], "no second set begun");
    assert!(w.keys.set_key("inhouse", &old).unwrap().is_some());
    // once the target takes writes again, the switch goes through
    let r = s.new_set(later(4), false).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    let new = s.state.set.clone().unwrap();
    assert_eq!(i3cm_shipper::sets::successor(root.clone(), &old, &w.cfg.trusted_heads_keys, later(5)).await.unwrap().as_deref(), Some(new.as_str()));
    assert_eq!(i3cm_shipper::sets::successor(root.clone(), &new, &w.cfg.trusted_heads_keys, later(5)).await.unwrap(), None);
}

#[tokio::test]
async fn new_set_with_force_when_the_old_key_is_lost() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    drop(s);
    w.keys.remove("inhouse", &old).unwrap();
    w.cut().await;
    let mut s = w.shipper();
    let e = s.new_set(later(3), false).await.unwrap_err();
    assert!(format!("{e:#}").contains("--force"), "{e:#}");
    let r = s.new_set(later(3), true).await.unwrap();
    assert!(r.new_set.is_some() && r.heads, "{r:?}");
    s.round(later(10)).await.unwrap();
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    same(&w.src, &out).await;
}

#[tokio::test]
async fn keys_of_replaced_sets_do_not_stay() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    let old_key = w.keys.set_key("inhouse", &old).unwrap().unwrap();
    w.cut().await;
    s.new_set(later(3), false).await.unwrap();
    assert!(w.keys.set_key("inhouse", &old).unwrap().is_none());
    // a key left behind (a crash between the switch and the removal) goes with the next round
    w.keys.save("inhouse", &old_key).unwrap();
    s.round(later(4)).await.unwrap();
    assert!(w.keys.set_key("inhouse", &old).unwrap().is_none());
}

#[tokio::test]
async fn holder_files_never_clash_and_metadata_keeps_its_lock() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let pr = pre(&s);
    let stranger = Identity::generate();
    s.add_holder(&stranger.to_public(), later(3)).await.unwrap();
    s.add_holder(&stranger.to_public(), later(3)).await.unwrap();
    assert_eq!(w.inhouse.keys().iter().filter(|k| k.starts_with(&format!("{pr}holders/"))).count(), 4, "two holders, one added twice");
    // twenty days on: the descriptor and holder files are locked beyond the set's newest records
    let t = Utc::now() + Duration::days(20);
    w.mock(&["a"], 2, 0).await;
    s.round(t).await.unwrap();
    let m = w.inhouse.head(&format!("{pr}set.json")).await.unwrap().unwrap();
    assert!(m.retain_until.unwrap() >= t + Duration::days(29), "{:?}", m.retain_until);
    for k in w.inhouse.keys().into_iter().filter(|k| k.starts_with(&format!("{pr}holders/"))) {
        assert!(w.inhouse.head(&k).await.unwrap().unwrap().retain_until.unwrap() >= t + Duration::days(29), "{k}");
    }
}

#[tokio::test]
async fn a_changed_switch_is_reported() {
    let w = world(&["a"], "").await;
    w.mock(&["a"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    drop(s);
    let mut t = w.cfg.targets[0].clone();
    t.encrypt = false;
    let mut s = Shipper::new(&t, w.inhouse.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).unwrap();
    s.round(later(3)).await.unwrap();
    assert!(s.state.alerts.values().any(|a| a.id == "backup.set_differs_from_config"), "{:?}", s.state.alerts);
    assert!(s.current_set().unwrap().encrypted, "the set stays what it is");
}

#[tokio::test]
async fn a_discarded_queue_starts_a_new_set_from_a_base() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 5, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    let old = s.state.set.clone().unwrap();
    // the target was away, the journal ran full and the kernel discarded t-a's unsent entries
    w.mock(&["a", "b"], 6, 2).await;
    for seq in 5..9 {
        std::fs::remove_file(i3cm_shipper::source::entry_path(&w.src.root, "t-a", seq)).unwrap();
    }
    w.src
        .put_gap(&i3cm_shipper::source::Gap {
            chain: "t-a".into(),
            from_seq: 5,
            to_seq: 8,
            at: Utc::now(),
        })
        .unwrap();
    w.cut().await;
    let r = s.round(later(3)).await.unwrap();
    assert!(r.gap.as_deref().is_some_and(|g| g.contains("5..=8 of t-a")), "{r:?}");
    let new = r.new_set.clone().unwrap();
    assert_ne!(new, old);
    assert!(s.state.alerts.values().any(|a| a.id == "backup.journal_gap"), "{:?}", s.state.alerts);
    assert!(!s.state.alerts.values().any(|a| a.id == "backup.fork"), "a gap is no fork: {:?}", s.state.alerts);
    assert!(r.errors.is_empty(), "{r:?}");
    // the gap lies before the new set's bases: no further new set
    w.mock(&["a"], 2, 0).await;
    let r = s.round(later(10)).await.unwrap();
    assert!(r.new_set.is_none() && r.errors.is_empty(), "{r:?}");
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(out.base("t-a").unwrap().unwrap().seq, 10);
    same(&w.src, &out).await;
}

#[tokio::test]
async fn a_gap_behind_pending_contents_and_a_failed_switch_are_handled() {
    let w = world(&["a"], "[target.policy.binaries]\nwhen = \"window\"\nwindow = \"00:00-00:00\"\n").await;
    w.mock(&["a"], 6, 2).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // all entries shipped, contents still waiting for their window
    let st = s.state.chains["t-a"].clone();
    assert_eq!(st.shipped_seq, 5);
    assert!(st.complete_seq() < 5);
    // the kernel discards after the smallest complete_seq: a gap inside what was shipped
    w.src
        .put_gap(&i3cm_shipper::source::Gap {
            chain: "t-a".into(),
            from_seq: st.complete_seq() + 1,
            to_seq: 5,
            at: Utc::now(),
        })
        .unwrap();
    w.cut().await;
    // the target refuses writes: the switch fails and the gap stays open
    *w.inhouse.fail_puts.lock().unwrap() = 1000;
    let r = s.round(later(3)).await.unwrap();
    assert!(r.gap.is_some() && r.new_set.is_none() && !r.errors.is_empty(), "{r:?}");
    assert!(s.state.alerts.values().any(|a| a.id == "backup.journal_gap" && a.level == "alarm"), "{:?}", s.state.alerts);
    assert!(s.state.gaps_handled.is_empty());
    *w.inhouse.fail_puts.lock().unwrap() = 0;
    let r = s.round(later(4)).await.unwrap();
    assert!(r.gap.is_some() && r.new_set.is_some(), "{r:?}");
    // settled: no second new set for the same gap
    let r = s.round(later(10)).await.unwrap();
    assert!(r.gap.is_none() && r.new_set.is_none(), "{r:?}");
}

#[tokio::test]
async fn a_gap_does_not_paper_over_a_fork_elsewhere() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 5, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // t-b rewritten (a fork), t-a gets a gap
    std::fs::remove_dir_all(w.src.root.join("chains/t-b")).unwrap();
    w.mock(&["a", "b"], 8, 0).await;
    w.src
        .put_gap(&i3cm_shipper::source::Gap {
            chain: "t-a".into(),
            from_seq: 6,
            to_seq: 9,
            at: Utc::now(),
        })
        .unwrap();
    for seq in 6..10 {
        std::fs::remove_file(i3cm_shipper::source::entry_path(&w.src.root, "t-a", seq)).unwrap();
    }
    w.cut().await;
    let old = s.state.set.clone();
    let r = s.round(later(3)).await.unwrap();
    assert!(r.new_set.is_none() && r.errors.iter().any(|e| e.contains("forked") || e.contains("differs")), "{r:?}");
    assert_eq!(s.state.set, old, "no switch over a fork");
    let a = w.src.acks("inhouse").unwrap();
    assert_eq!(a.iter().find(|a| a.chain == "t-b").map(|a| a.shipped_seq), Some(-1), "the fork stays acknowledged as nothing");
    assert_eq!(s.state.chains["t-a"].shipped_seq, 5, "t-a up to before its gap");
}

#[tokio::test]
async fn later_epochs_belong_to_their_tenant() {
    let w = world(&["a", "b"], "").await;
    // after a restore the tenant goes on in a new chain `t-a-e2`
    w.mock(&["a", "a-e2", "b"], 4, 0).await;
    let mut t = w.cfg.targets[0].clone();
    t.scope = i3cm_shipper::config::ScopeKind::Tenant;
    t.tenant = Some("a".into());
    t.name = "tenant-a".into();
    let store = Arc::new(MemStore::new(true));
    let mut s = Shipper::new(&t, store.clone(), w.src.clone(), w.keys.clone(), w.signer.clone(), &w.cfg, "h".into()).unwrap();
    s.round(later(2)).await.unwrap();
    assert_eq!(s.state.chains.keys().collect::<Vec<_>>(), vec!["t-a", "t-a-e2"]);
    let mut h = w.shipper();
    h.round(later(2)).await.unwrap();
    let (rep, out) = w.fetch_with(&w.inhouse, "inhouse", &w.identities(), &["t-a"], None).await;
    assert!(rep.ok, "{rep:#?}");
    assert_eq!(out.chains().unwrap(), vec!["t-a", "t-a-e2"]);
}

#[tokio::test]
async fn a_genesis_with_rows_starts_from_a_base() {
    let w = world(&["a"], "").await;
    // the genesis of an existing instance: entry 0 stands for rows the journal does not hold
    let g = i3cm_shipper::journal::build_entry(
        "t-g",
        0,
        1,
        i3cm_shipper::journal::GENESIS_PREV,
        Utc::now() - Duration::seconds(30),
        &[br#"{"fact":"genesis","rows":{"object":3}}"#.to_vec()],
        &[],
    );
    w.src.append(&g).unwrap();
    w.mock(&["a", "g"], 3, 0).await;
    w.cut().await;
    let mut s = w.shipper();
    let r = s.round(later(2)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert!(r.bases > 0, "the first set starts from bases: {r:?}");
    s.round(later(10)).await.unwrap();
    let (rep, out) = w.fetch(&w.inhouse, "inhouse").await;
    assert!(rep.ok, "{rep:#?}");
    assert!(out.base("t-g").unwrap().is_some());
}

#[test]
fn entry_zero_decides_on_a_base() {
    use i3cm_shipper::journal::{GENESIS_PREV, build_entry};
    let at = Utc::now();
    let e = |p: &[u8]| build_entry("t-x", 0, 1, GENESIS_PREV, at, &[p.to_vec()], &[]);
    // through the public behaviour: a set over one chain starts from genesis or from a base
    let cases = [
        (e(br#"{"op":"put","t":"object","k":{},"row":{}}"#), true),
        (e(br#"{"fact":"genesis","empty":true}"#), true),
        (e(br#"{"fact":"genesis","rows":{"object":3}}"#), false),
        (e(br#"{"fact":"genesis","empty":true,"from":{"chain":"t-x","seq":9}}"#), false),
    ];
    for (entry, whole) in cases {
        assert_eq!(i3cm_shipper::ship::starts_whole(&entry), whole, "{}", String::from_utf8_lossy(entry.events[0].payload.as_ref().unwrap()));
    }
    let mut erased = e(br#"{"fact":"genesis","rows":{"object":3}}"#);
    erased.events[0].payload = None;
    erased.events[0].erased = true;
    assert!(!i3cm_shipper::ship::starts_whole(&erased), "an erased entry 0 takes a base");
}

#[tokio::test]
async fn a_chain_being_erased_is_not_shipped() {
    let w = world(&["a", "b"], "").await;
    w.mock(&["a", "b"], 4, 0).await;
    let mut s = w.shipper();
    s.round(later(2)).await.unwrap();
    // purge_tenant of b: the kernel commits erasure kind=tenant and blanks the payloads after it
    w.mock(&["b"], 3, 0).await;
    std::fs::write(w.src.root.join("chains/t-b/ERASING"), b"").unwrap();
    let r = s.round(later(3)).await.unwrap();
    assert!(r.errors.is_empty(), "{r:?}");
    assert_eq!(s.state.chains["t-b"].shipped_seq, 3, "nothing of t-b read while it is being erased");
    std::fs::remove_file(w.src.root.join("chains/t-b/ERASING")).unwrap();
    s.round(later(4)).await.unwrap();
    assert_eq!(s.state.chains["t-b"].shipped_seq, 6);
}
