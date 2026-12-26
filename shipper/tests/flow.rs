//! Flow tests: the drone against the stand-in of the kernel (served over HTTP on a free port)
//! and in-memory targets with Object Lock.

use chrono::{DateTime, Duration, Utc};
use i3cm_shipper::config::Config;
use i3cm_shipper::mock::{self, MockKernel};
use i3cm_shipper::ship::Drone;
use i3cm_shipper::source::HttpSource;
use i3cm_shipper::store::{MemStore, ObjectStore};
use i3cm_shipper::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

const TOKEN: &str = "drone-token-1";

struct World {
    dir: tempfile::TempDir,
    k: Arc<MockKernel>,
    base: String,
    stores: BTreeMap<String, Arc<MemStore>>,
    cfg: Config,
    drone: Option<Drone>,
    /// Holder identity of encrypted targets.
    ids: Vec<crypto::Identity>,
}

fn cfg_text(dir: &std::path::Path, targets: &[&str], recipient: Option<&str>) -> String {
    let mut t = format!(
        "instance = \"demo\"\nstate_dir = \"{0}/state\"\nkeys_dir = \"{0}/keys\"\nsigning_key_file = \"{0}/signing.key\"\n",
        dir.display()
    );
    for n in targets {
        t.push_str(&format!(
            "[[target]]\nname = \"{n}\"\n{}\n[target.s3]\nendpoint = \"http://unused\"\nbucket = \"{n}\"\naccess_key_file = \"/a\"\nsecret_key_file = \"/s\"\n",
            match recipient {
                Some(r) => format!("holders = [\"{r}\"]"),
                None => "encrypt = false".into(),
            }
        ));
    }
    t
}

impl World {
    async fn new(targets: &[&str], encrypted: bool, tweak: impl FnOnce(&mut Config)) -> World {
        let dir = tempfile::tempdir().unwrap();
        let id = crypto::Identity::generate();
        let r = id.to_public().to_string();
        let mut cfg = Config::parse(&cfg_text(dir.path(), targets, encrypted.then_some(r.as_str()))).unwrap();
        tweak(&mut cfg);
        let k = MockKernel::new(TOKEN);
        let base = mock::serve(k.clone(), "127.0.0.1:0").await.unwrap();
        std::fs::write(dir.path().join("token"), TOKEN).unwrap();
        let sk = crypto::SigningKey::generate();
        crypto::write_secret(&cfg.signing_key_file, hex::encode(sk.key.to_bytes()).as_bytes()).unwrap();
        let stores = targets.iter().map(|n| (n.to_string(), Arc::new(MemStore::new(true)))).collect();
        let mut w = World {
            dir,
            k,
            base,
            stores,
            cfg,
            drone: None,
            ids: vec![id],
        };
        w.start();
        w
    }

    fn start(&mut self) {
        self.drone = None;
        let source = Arc::new(HttpSource::new(&self.base, &self.dir.path().join("token"), true).unwrap());
        let stores = self.stores.clone();
        self.drone = Some(Drone::new(&self.cfg, source, &|n| Ok(stores[n].clone() as Arc<dyn ObjectStore>)).unwrap());
    }

    fn d(&mut self) -> &mut Drone {
        self.drone.as_mut().unwrap()
    }

    async fn round(&mut self, now: DateTime<Utc>) -> Vec<ship::RoundReport> {
        self.d().round(now).await.unwrap()
    }

    fn store(&self, t: &str) -> Arc<MemStore> {
        self.stores[t].clone()
    }

    fn shipper(&mut self, t: &str) -> &mut ship::Shipper {
        self.d().shipper(t).unwrap()
    }

    fn alerts(&mut self, t: &str) -> Vec<(String, Option<String>, String)> {
        self.shipper(t).state.alerts.values().map(|a| (a.id.clone(), a.chain.clone(), a.level.clone())).collect()
    }

    fn has_alert(&mut self, t: &str, id: &str) -> bool {
        self.alerts(t).iter().any(|a| a.0 == id)
    }

    fn chain(&mut self, t: &str, tenant: &str) -> state::ChainState {
        self.shipper(t).cur.as_ref().unwrap().st.chains[tenant].clone()
    }

    /// Fetch the target's current set and return the lines of a tenant as written.
    async fn fetched(&self, t: &str, tenant: &str) -> Vec<String> {
        let out = tempfile::tempdir().unwrap();
        let trusted = vec![crypto::SigningKey::read(&self.cfg.signing_key_file).unwrap().public_hex()];
        let rep = fetch::fetch(self.store(t), t, &trusted, &self.ids, out.path(), &[], None, Utc::now() + Duration::days(30))
            .await
            .unwrap();
        assert!(rep.ok, "{:?}", rep.chains);
        let mut lines = vec![];
        let dir = out.path().join("changes").join(tenant);
        if dir.exists() {
            let mut files: Vec<_> = std::fs::read_dir(&dir).unwrap().map(|e| e.unwrap().path()).collect();
            files.sort();
            for f in files {
                lines.extend(std::fs::read_to_string(f).unwrap().lines().map(String::from));
            }
        }
        assert!(fetch::verify_export(out.path(), false).unwrap().is_empty());
        lines
    }

    fn manifests(&self, t: &str) -> Vec<String> {
        self.store(t).keys().into_iter().filter(|k| k.contains("/m/")).collect()
    }
}

fn later(s: i64) -> DateTime<Utc> {
    Utc::now() + Duration::seconds(s)
}

#[tokio::test]
async fn first_round_ships_every_tenant_from_seq_1() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    for i in 0..5 {
        w.k.put_object(&a, &format!("a{i}"), None);
        w.k.put_object(&b, &format!("b{i}"), None);
    }
    w.k.module_state(&a, "f", "1.2.0");
    let r = w.round(later(60)).await;
    assert!(r[0].new_set.is_some() && r[0].heads && r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 6);
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
    assert_eq!(w.fetched("inhouse", &b).await, w.k.lines(&b, 0));
}

#[tokio::test]
async fn transactions_stay_whole_across_answers() {
    let mut w = World::new(&["inhouse"], false, |c| c.max_rows = 5).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "one", None);
    w.k.big_txn(&a, 11, 10);
    w.k.put_object(&a, "three", None);
    for i in 0..4 {
        w.round(later(60 + i)).await;
    }
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 3);
    let lines = w.fetched("inhouse", &a).await;
    assert_eq!(lines, w.k.lines(&a, 0), "every transaction lies whole in one entry");
    assert_eq!(lines.iter().filter(|l| l.contains("\"seq\":2,")).count(), 12);
}

#[tokio::test]
async fn answer_without_end_line_writes_nothing() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..6 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.k.faults().truncate = 1;
    w.round(later(60)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0);
    assert!(w.manifests("inhouse").is_empty());
    w.round(later(120)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 6);
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "no entry twice");
}

#[tokio::test]
async fn gap_in_the_answer_writes_nothing_and_alarms() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..6 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.k.faults().gap = 1;
    w.round(later(60)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0);
    assert!(w.manifests("inhouse").is_empty());
    assert!(w.has_alert("inhouse", "backup.source_gap"));
    w.round(later(120)).await;
    assert!(!w.has_alert("inhouse", "backup.source_gap"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn crash_after_a_segment_adopts_it() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    let state_path = w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")));
    let before = std::fs::read(&state_path).unwrap();
    for i in 0..3 {
        w.k.put_object(&a, &format!("y{i}"), None);
    }
    w.round(later(120)).await;
    // the state of before the second segment: as if the drone died before saving
    w.drone = None;
    std::fs::write(&state_path, before).unwrap();
    w.start();
    w.k.put_object(&a, "z", None);
    let r = w.round(later(180)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let ms = w.manifests("inhouse");
    let firsts: std::collections::BTreeSet<String> = ms.iter().map(|k| k.rsplit('/').next().unwrap()[..20].to_string()).collect();
    assert_eq!(firsts.len(), ms.len(), "no second manifest for the same position: {ms:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 7);
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn purged_tenant_writes_what_was_read_and_closes() {
    let mut w = World::new(&["inhouse"], false, |c| {
        c.targets[0].policy.flush.on = Some(config::FlushOn::Size);
    })
    .await;
    let a = w.k.add_tenant("acme");
    w.k.set_clock(Some(Utc::now() - Duration::hours(2)));
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.k.set_clock(None);
    w.round(later(10)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0, "collected, not written");
    assert!(w.has_alert("inhouse", "backup.lag_warn"));
    w.k.purge_tenant(&a);
    let r = w.round(later(20)).await;
    assert!(r[0].heads);
    let ch = w.chain("inhouse", &a);
    assert!(ch.closed && ch.shipped_seq == 3 && ch.closed_incomplete.is_none());
    assert!(w.alerts("inhouse").is_empty(), "{:?}", w.alerts("inhouse"));
    let h = w.fetched("inhouse", &a).await;
    assert_eq!(h, w.k.lines(&a, 0));
    let c0 = w.k.counters().changes;
    w.round(later(30)).await;
    assert_eq!(w.k.counters().changes, c0, "no further attempt");
}

#[tokio::test]
async fn purged_tenant_behind_warns_with_both_numbers() {
    let mut w = World::new(&["inhouse"], false, |c| c.max_rows = 50).await;
    let a = w.k.add_tenant("acme");
    for i in 0..150 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    let at = w.chain("inhouse", &a).shipped_seq;
    assert!(at < 150 && at > 0);
    w.k.purge_tenant(&a);
    w.round(later(120)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.closed);
    assert_eq!(ch.closed_incomplete, Some((at, 150)));
    let a2 = w
        .shipper("inhouse")
        .state
        .alerts
        .values()
        .find(|x| x.id == "backup.tenant_closed_incomplete")
        .cloned()
        .unwrap();
    assert!(a2.detail.contains(&at.to_string()) && a2.detail.contains("150"), "{}", a2.detail);
}

#[tokio::test]
async fn purged_id_that_comes_back_stays_closed() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    w.k.purge_tenant(&a);
    w.round(later(120)).await;
    let ms = w.manifests("inhouse").len();
    w.k.restore_same_id(&a, 1, 3);
    w.round(later(180)).await;
    assert!(w.chain("inhouse", &a).closed);
    assert!(w.has_alert("inhouse", "backup.source_rewound"));
    assert_eq!(w.manifests("inhouse").len(), ms, "nothing hung onto the old chain");
}

#[tokio::test]
async fn tenant_out_of_scope_rests_and_comes_back() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    w.k.set_scope(&a, false);
    w.round(later(120)).await;
    assert!(w.has_alert("inhouse", "backup.tenant_out_of_scope"));
    w.k.set_scope(&a, true);
    w.k.put_object(&a, "y", None);
    w.round(later(180)).await;
    assert!(!w.has_alert("inhouse", "backup.tenant_out_of_scope"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "no gap");
}

#[tokio::test]
async fn rolled_back_source_that_ran_past_the_position_is_seen() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    for i in 0..10 {
        w.k.put_object(&a, &format!("x{i}"), None);
        w.k.put_object(&b, &format!("y{i}"), None);
    }
    w.round(later(60)).await;
    w.k.truncate(&a, 5);
    for i in 0..10 {
        w.k.put_object(&a, &format!("new timeline {i}"), None);
    }
    w.k.put_object(&b, "more", None);
    let c0 = w.k.counters().changes;
    w.round(later(120)).await;
    assert_eq!(w.k.counters().changes - c0, 2, "one request per tenant, none of its own for the anchor");
    assert!(w.has_alert("inhouse", "backup.source_rewound"));
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 10);
    assert!(!w.fetched("inhouse", &a).await.iter().any(|l| l.contains("new timeline")));
    assert_eq!(w.chain("inhouse", &b).shipped_seq, 11, "the others go on");
}

#[tokio::test]
async fn renumbered_source_or_new_life_is_seen() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    for i in 0..5 {
        w.k.put_object(&a, &format!("x{i}"), None);
        w.k.put_object(&b, &format!("y{i}"), None);
    }
    w.round(later(60)).await;
    // the same transactions numbered anew (one fewer), then more, so the source passes the position
    w.k.renumber(&a, false);
    w.k.put_object(&a, "p", None);
    w.k.put_object(&a, "q", None);
    w.k.new_life(&b);
    w.k.put_object(&b, "r", None);
    w.round(later(120)).await;
    let al = w.alerts("inhouse");
    let rew: Vec<_> = al.iter().filter(|a| a.0 == "backup.source_rewound").collect();
    assert_eq!(rew.len(), 2, "{al:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 5);
    assert_eq!(w.chain("inhouse", &b).shipped_seq, 5);
}

#[tokio::test]
async fn redaction_at_the_position_is_no_rewind() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..4 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    w.k.change_in_place(&a, 4);
    w.k.put_object(&a, "y", None);
    w.round(later(120)).await;
    assert!(!w.has_alert("inhouse", "backup.source_rewound"));
    let lines = w.fetched("inhouse", &a).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 5);
    assert_eq!(
        lines.iter().filter(|l| l.starts_with("{\"seq\":4,\"txn\"")).count(),
        1,
        "the transaction at the position lies once"
    );
}

#[tokio::test]
async fn refused_account_and_empty_scope_and_bad_token() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    w.k.faults().refuse = Some((403, "backup.right_required".into()));
    w.k.faults().refuse_count = 1;
    w.round(later(60)).await;
    assert!(w.has_alert("inhouse", "backup.source_denied"));
    assert!(w.store("inhouse").keys().is_empty(), "nothing written");
    // no tenant in the scope: an empty round with a head state
    let r = w.round(later(120)).await;
    assert!(r[0].heads, "{r:?}");
    assert!(!w.has_alert("inhouse", "backup.source_denied"));
    // the token is refused and the file holds no other
    *w.k.token.lock().unwrap() = "other".into();
    let e = w.d().round(later(180)).await.unwrap_err();
    assert!(source::unauthorized_in(&e).is_some_and(|u| u.token_refused()));
    // a new token in the file is read at once
    std::fs::write(w.dir.path().join("token"), "other").unwrap();
    assert!(w.d().round(later(240)).await.is_ok());
}

#[tokio::test]
async fn refusals_of_changes_alone() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    // too many answers at once: wait and ask again, no alert
    w.k.faults().too_many_changes = 3;
    let r = w.round(later(60)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 1);
    assert!(w.alerts("inhouse").is_empty());
    // the right ends between the tenant list and the changes
    w.k.put_object(&a, "y", None);
    w.k.faults().refuse = Some((403, "backup.right_required".into()));
    w.k.faults().refuse_changes = 1;
    w.round(later(120)).await;
    assert!(w.has_alert("inhouse", "backup.source_denied"));
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 1, "nothing written");
    w.round(later(180)).await;
    assert!(!w.has_alert("inhouse", "backup.source_denied"));
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 2);
    // the token is refused at the changes, also after reading the file again: the drone ends,
    // what it wrote before is kept
    w.k.put_object(&a, "z", None);
    w.k.faults().refuse = Some((401, "auth.invalid_token".into()));
    w.k.faults().refuse_changes = 2;
    let e = w.d().round(later(240)).await.unwrap_err();
    assert!(source::unauthorized_in(&e).is_some_and(|u| u.token_refused()));
    w.round(later(300)).await;
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn kernel_down_two_hours() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    w.k.faults().down = true;
    w.k.put_object(&a, "y", None);
    let t0 = later(120);
    w.round(t0).await;
    assert!(w.alerts("inhouse").is_empty());
    let r = w.round(t0 + Duration::minutes(61)).await;
    assert!(r[0].heads, "the dead man's switch goes on");
    assert!(w.has_alert("inhouse", "backup.source_unreachable"));
    w.round(t0 + Duration::minutes(120)).await;
    assert!(!w.alerts("inhouse").iter().any(|a| a.0.starts_with("backup.lag_")), "lag unknown while the kernel is away");
    w.k.faults().down = false;
    w.round(t0 + Duration::minutes(122)).await;
    assert!(!w.has_alert("inhouse", "backup.source_unreachable"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn drone_stopped_two_days() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let t0 = later(60);
    w.round(t0).await;
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    w.drone = None;
    w.k.set_clock(Some(t0 + Duration::minutes(5)));
    for i in 0..20 {
        w.k.put_object(&a, &format!("while away {i}"), None);
    }
    w.k.set_clock(None);
    // the dead man's switch sees the pause
    let t1 = t0 + Duration::days(2);
    let root: Arc<dyn ObjectStore> = w.store("inhouse");
    let set = fetch::newest_set(root.clone(), &trusted, t1).await.unwrap().unwrap();
    let sub = store::Sub::new(root, layout::set_prefix(&set));
    let (h, _) = replicate::latest_heads(&sub, &set, &trusted, t1).await.unwrap();
    assert!(replicate::deadman("inhouse", h.as_ref().map(|x| &x.body), &w.cfg.alerts, t1).is_some());
    w.start();
    w.round(t1).await;
    let log = w.shipper("inhouse").alerter.log.lock().unwrap().clone();
    assert!(log.iter().any(|e| e["event"] == "raised" && e["alert"]["id"] == "backup.lag_alarm"), "{log:?}");
    assert!(log.iter().any(|e| e["event"] == "cleared" && e["alert"]["id"] == "backup.lag_alarm"), "{log:?}");
    assert!(!w.has_alert("inhouse", "backup.lag_alarm"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn one_large_backlog_does_not_hold_up_the_others() {
    let mut w = World::new(&["inhouse"], false, |c| c.max_rows = 100).await;
    let big = w.k.add_tenant("big");
    let s1 = w.k.add_tenant("small1");
    let s2 = w.k.add_tenant("small2");
    for i in 0..200 {
        w.k.put_object(&big, &format!("b{i}"), None);
    }
    w.k.put_object(&s1, "x", None);
    w.k.put_object(&s2, "y", None);
    w.round(later(60)).await;
    assert_eq!(w.chain("inhouse", &s1).shipped_seq, 1);
    assert_eq!(w.chain("inhouse", &s2).shipped_seq, 1);
    let first = w.chain("inhouse", &big).shipped_seq;
    assert!(first > 0 && first < 200);
    for i in 0..14 {
        w.k.put_object(&s1, &format!("x{i}"), None);
        w.round(later(120 + 60 * i)).await;
        assert_eq!(w.chain("inhouse", &s1).shipped_seq, 2 + i, "the small one keeps its cadence");
    }
    assert_eq!(w.chain("inhouse", &big).shipped_seq, 200, "the large one caught up in parts");
}

#[tokio::test]
async fn lost_state_with_key_continues_the_set() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    w.k.put_object(&a, "y", None);
    let r = w.round(later(120)).await;
    assert!(r[0].new_set.is_none() && r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.shipper("inhouse").state.set().unwrap(), set);
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn target_without_lock_or_conditional_put_gets_nothing() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    w.stores.insert("inhouse".into(), Arc::new(MemStore::new(false)));
    w.start();
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    assert!(w.has_alert("inhouse", "backup.no_object_lock"));
    assert!(w.store("inhouse").keys().is_empty());
    let mut m = MemStore::new(true);
    m.overwrite = true;
    w.stores.insert("inhouse".into(), Arc::new(m));
    w.start();
    w.round(later(120)).await;
    assert!(w.has_alert("inhouse", "backup.no_conditional_put"));
    assert!(w.store("inhouse").keys().iter().all(|k| k.starts_with("probe/")));
}

// ---- records in parts, contents, waivers, budget ----

fn small_parts(c: &mut Config) {
    c.inline_max = 32 << 10;
    c.part_size = 64 << 10;
}

fn bytes(n: usize, seed: u8) -> Vec<u8> {
    (0..n).map(|i| (i as u8).wrapping_mul(31).wrapping_add(seed)).collect()
}

impl World {
    fn blob_keys(&self, t: &str) -> Vec<String> {
        self.store(t).keys().into_iter().filter(|k| k.contains("/b/")).collect()
    }
}

/// Sizes scaled down: a content in parts is 300 KiB with 64 KiB parts
#[tokio::test]
async fn contents_of_every_kind_lie_once_per_chain() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    *w.k.part_size.lock().unwrap() = 64 << 10;
    let a = w.k.add_tenant("acme");
    let (o1, _) = w.k.put_object(&a, "one", Some(bytes(1000, 1)));
    w.k.update_object(&a, &o1, "one v2", Some(bytes(2000, 2)));
    let (o2, _) = w.k.put_object(&a, "same", Some(bytes(1000, 1)));
    let (_o3, _) = w.k.put_object(&a, "large", Some(bytes(300 << 10, 3)));
    w.k.purge_object(&a, &o2);
    let r = w.round(later(60)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty(), "{:?}", ch.contents);
    assert_eq!(ch.complete_seq(), ch.shipped_seq);
    assert_eq!(w.blob_keys("inhouse").len(), 3, "the same content lies once");
    // the large one lies in parts, and the manifest names them
    let ms: Vec<layout::Manifest> = {
        let s = w.store("inhouse");
        let mut v = vec![];
        for k in w.manifests("inhouse") {
            v.push(layout::Manifest::parse(&s.get(&k).await.unwrap().unwrap()).unwrap());
        }
        v
    };
    assert!(ms.iter().flat_map(|m| &m.blobs).any(|b| b.parts.len() == 5), "{ms:?}");
    let out = tempfile::tempdir().unwrap();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let rep = fetch::fetch(w.store("inhouse"), "inhouse", &trusted, &w.ids, out.path(), &[], None, later(3600))
        .await
        .unwrap();
    assert!(rep.ok && rep.chains[0].pending.is_empty(), "{:?}", rep.chains);
    let sha = journal::sha256_hex(&bytes(300 << 10, 3));
    assert_eq!(
        std::fs::read(out.path().join("blobs").join(&sha[..2]).join(&sha[2..4]).join(&sha)).unwrap(),
        bytes(300 << 10, 3)
    );
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
}

#[tokio::test]
async fn content_that_changes_midway_is_not_written() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    *w.k.part_size.lock().unwrap() = 64 << 10;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "large", Some(bytes(300 << 10, 3)));
    w.k.faults().differ_from_range.insert(o.clone(), 2);
    w.round(later(60)).await;
    assert!(w.blob_keys("inhouse").is_empty());
    assert_eq!(w.store("inhouse").open_uploads(), 0, "no open upload");
    let ch = w.chain("inhouse", &a);
    assert_eq!(ch.contents.len(), 1);
    assert!(ch.complete_seq() < ch.shipped_seq);
    // a redaction of attributes leaves the content as it was: still missing
    w.k.redact(&a, &o, None);
    w.round(later(120)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.len() == 1 && ch.redacted == 1 && ch.complete_seq() < ch.shipped_seq);
    w.k.purge_object(&a, &o);
    w.round(later(180)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == ch.shipped_seq, "waived after the purge");
}

#[tokio::test]
async fn upload_left_open_by_a_crash_is_cleared() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    *w.k.part_size.lock().unwrap() = 64 << 10;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    // a crash in the middle of a record in parts
    let s = w.store("inhouse");
    let up = s.multipart_start(&format!("{}c/p/b/x.age", layout::set_prefix(&set)), None).await.unwrap();
    s.multipart_part(&format!("{}c/p/b/x.age", layout::set_prefix(&set)), &up, 1, vec![1; 10]).await.unwrap();
    // a fresh one may belong to another writer: left alone
    w.drone = None;
    w.start();
    w.round(later(90)).await;
    assert_eq!(s.open_uploads(), 1);
    s.age_uploads(Duration::hours(2));
    w.drone = None;
    w.start();
    w.k.put_object(&a, "large", Some(bytes(200 << 10, 4)));
    w.round(later(120)).await;
    assert_eq!(s.open_uploads(), 0);
    assert_eq!(w.blob_keys("inhouse").len(), 1);
}

/// Scaled down: a transaction of 20,000 rows above max_bytes; many chains above a small budget
#[tokio::test]
async fn oversized_transaction_goes_in_parts_and_the_budget_holds() {
    let mut w = World::new(&["inhouse"], true, |c| {
        small_parts(c);
        c.max_rows = 100_000;
        c.targets[0].policy.flush.max_bytes = Some(256 << 10);
        c.targets[0].policy.flush.on = Some(config::FlushOn::Time);
    })
    .await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "before", None);
    // the probes of the first round are done
    w.round(later(1)).await;
    let probed = *w.store("inhouse").parts_uploaded.lock().unwrap();
    w.k.big_txn(&a, 20_000, 40);
    w.k.put_object(&a, "after", None);
    // the answer breaks off in the middle of the large transaction: nothing of it is visible
    w.k.faults().truncate = 1;
    w.round(later(1)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0);
    assert!(w.manifests("inhouse").is_empty());
    assert!(*w.store("inhouse").parts_uploaded.lock().unwrap() > probed, "parts went while the answer was read");
    assert_eq!(w.store("inhouse").open_uploads(), 0, "the upload begun while reading is aborted");
    assert!(!w.store("inhouse").keys().iter().any(|k| k.contains("/s/")), "no segment");
    w.round(later(1)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.shipped_seq >= 2, "the large one went at once, while it was read");
    let s = w.store("inhouse");
    let mut parted = 0;
    for k in w.manifests("inhouse") {
        let m = layout::Manifest::parse(&s.get(&k).await.unwrap().unwrap()).unwrap();
        if m.segment.as_ref().is_some_and(|o| o.parts.len() > 1) {
            assert_eq!((m.first, m.last), (2, 2), "one entry in a segment of its own");
            parted += 1;
        }
    }
    assert_eq!(parted, 1);
    w.round(later(120)).await;
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));

    // many chains with one collected entry each, above a small budget
    let mut w = World::new(&["inhouse"], false, |c| {
        c.buffer_budget = 64 << 10;
        c.targets[0].policy.flush.max_bytes = Some(32 << 10);
        c.targets[0].policy.flush.on = Some(config::FlushOn::Time);
    })
    .await;
    let ids: Vec<String> = (0..200).map(|i| w.k.add_tenant(&format!("t{i}"))).collect();
    for id in &ids {
        w.k.put_object(id, &"y".repeat(500), None);
    }
    w.round(later(1)).await;
    let shipped = ids.iter().filter(|id| w.chain("inhouse", id).shipped_seq > 0).count();
    assert!(shipped > 0, "written before their time once the budget was reached");
    assert!(w.d().collected_bytes() <= 64 << 10);
}

#[tokio::test]
async fn content_purged_before_download_is_waived_once_purged_is_read() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.k.faults().missing.insert(o.clone());
    w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.complete_seq() < ch.shipped_seq, "incomplete until the purge is read");
    w.k.faults().missing.clear();
    w.k.purge_object(&a, &o);
    w.round(later(120)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == ch.shipped_seq);
    assert_eq!(ch.purged, 1);
    let out = tempfile::tempdir().unwrap();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let rep = fetch::fetch(w.store("inhouse"), "inhouse", &trusted, &[], out.path(), &[], None, later(3600))
        .await
        .unwrap();
    // at the end of the set the object is purged: the restore never loads its content
    assert_eq!((rep.chains[0].skipped_count, rep.chains[0].waived_count), (1, 0), "{:?}", rep.chains[0]);
    assert!(rep.chains[0].skipped[0].contains(&o));
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
}

#[tokio::test]
async fn content_replaced_before_download_is_waived_and_the_replacement_comes() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    // read, but not yet written (the flush waits)
    w.round(later(1)).await;
    w.k.redact(&a, &o, Some(bytes(50, 9)));
    w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == ch.shipped_seq, "{:?}", ch.contents);
    assert_eq!(w.blob_keys("inhouse").len(), 1, "only the replacement");
    assert_eq!(w.k.counters().content.get(&o).copied(), Some(1), "fetched once, the replacement");
}

#[tokio::test]
async fn redaction_writes_an_entry_and_the_replacement() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "secret title", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let before: BTreeMap<String, Option<String>> = {
        let s = w.store("inhouse");
        let mut m = BTreeMap::new();
        for k in s.keys() {
            m.insert(k.clone(), s.head_full(&k).await.unwrap().unwrap().checksum());
        }
        m
    };
    w.k.redact(&a, &o, Some(bytes(40, 7)));
    w.round(later(120)).await;
    let s = w.store("inhouse");
    for (k, sum) in &before {
        assert_eq!(&s.head_full(k).await.unwrap().unwrap().checksum(), sum, "{k} unchanged");
    }
    assert_eq!(w.blob_keys("inhouse").len(), 2, "the replacement lies beside the old content");
    let lines = w.fetched("inhouse", &a).await;
    assert!(lines.iter().any(|l| l.contains("\"op\":\"redacted\"")));
    assert!(lines.iter().any(|l| l.contains("secret title")), "the old values stay in the set");
    assert_eq!(w.chain("inhouse", &a).redacted, 1);
}

#[tokio::test]
async fn content_missing_without_waiver_alarms_after_a_day() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.k.faults().missing.insert(o.clone());
    w.round(later(60)).await;
    assert!(!w.has_alert("inhouse", "backup.content_unavailable"));
    w.round(later(60) + Duration::hours(25)).await;
    let al = w.shipper("inhouse").state.alerts.values().find(|x| x.id == "backup.content_unavailable").cloned().unwrap();
    assert_eq!(al.level, "alarm");
    assert!(al.detail.contains(&o) && !al.detail.contains(&journal::sha256_hex(&bytes(100, 1))));
    assert_eq!(w.chain("inhouse", &a).contents.len(), 1, "no waiver");
    // content.lost: at once
    let (o2, _) = w.k.put_object(&a, "y", Some(bytes(10, 2)));
    w.k.faults().lost.insert(o2.clone());
    w.round(later(60) + Duration::hours(26)).await;
    assert!(
        w.shipper("inhouse")
            .state
            .alerts
            .values()
            .any(|x| x.id == "backup.content_unavailable" && x.detail.contains(&o2))
    );
}

#[tokio::test]
async fn too_many_downloads_wait_and_fetch_everything() {
    let mut w = World::new(&["inhouse"], false, |c| c.downloads = 8).await;
    let a = w.k.add_tenant("acme");
    for i in 0..9 {
        w.k.put_object(&a, &format!("x{i}"), Some(bytes(100, i as u8)));
    }
    w.k.faults().too_many = 12;
    let r = w.round(later(60)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert!(w.alerts("inhouse").is_empty());
    assert_eq!(w.blob_keys("inhouse").len(), 9);
}

#[tokio::test]
async fn two_targets_fetch_each_content_once() {
    let mut w = World::new(&["inhouse", "second"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..50 {
        w.k.put_object(&a, &format!("x{i}"), Some(bytes(64, i as u8)));
    }
    w.round(later(60)).await;
    assert!(w.k.counters().content.values().all(|n| *n == 1), "{:?}", w.k.counters().content);
    assert_eq!(w.blob_keys("inhouse").len(), 50);
    assert_eq!(w.blob_keys("second").len(), 50);
}

/// Encrypted target: no content hash in alerts, addresses, object names, or anything stored
#[tokio::test]
async fn no_content_hash_leaves_the_drone() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    let a = w.k.add_tenant("acme");
    let mut shas = vec![];
    for i in 0..5 {
        let d = bytes(1000 + i * 70_000, i as u8);
        shas.push(journal::sha256_hex(&d));
        w.k.put_object(&a, &format!("x{i}"), Some(d));
    }
    let (o, _) = w.k.put_object(&a, "gone", Some(bytes(10, 99)));
    shas.push(journal::sha256_hex(&bytes(10, 99)));
    w.k.faults().lost.insert(o);
    w.round(later(60)).await;
    let s = w.store("inhouse");
    let mut text = String::new();
    for k in s.keys() {
        text.push_str(&k);
        text.push_str(&String::from_utf8_lossy(&s.get(&k).await.unwrap().unwrap()));
    }
    text.push_str(&serde_json::to_string(&w.shipper("inhouse").alerter.log.lock().unwrap().clone()).unwrap());
    text.push_str(&serde_json::to_string(&w.shipper("inhouse").state.alerts).unwrap());
    for sha in &shas {
        assert!(!text.contains(sha.as_str()), "a content hash left the drone");
    }
}

/// Window for contents
#[tokio::test]
async fn contents_wait_for_their_window() {
    let h = (Utc::now() + Duration::hours(3)).format("%H:00").to_string();
    let h2 = (Utc::now() + Duration::hours(5)).format("%H:00").to_string();
    let mut w = World::new(&["inhouse"], false, |c| {
        c.targets[0].policy.binaries.when = config::BinariesWhen::Window;
        c.targets[0].policy.binaries.window = Some(format!("{h}-{h2}"));
    })
    .await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert_eq!(ch.shipped_seq, 1);
    assert_eq!(ch.complete_seq(), 0, "outside the window the content waits");
    w.round(later(3 * 3600 + 600)).await;
    assert_eq!(w.chain("inhouse", &a).complete_seq(), 1);
}

/// Store refuses writes; no conditional completion of a record in parts
#[tokio::test]
async fn failing_target_does_not_move_the_position() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    *w.store("inhouse").fail_puts.lock().unwrap() = 1000;
    w.k.put_object(&a, "y", None);
    w.round(later(120)).await;
    assert!(w.has_alert("inhouse", "backup.ship_error"));
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 1);
    *w.store("inhouse").fail_puts.lock().unwrap() = 0;
    w.round(later(180)).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 2);

    let mut m = MemStore::new(true);
    m.overwrite_multipart = true;
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    w.stores.insert("inhouse".into(), Arc::new(m));
    w.start();
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    assert!(w.has_alert("inhouse", "backup.no_conditional_put"));
    assert!(w.store("inhouse").keys().iter().all(|k| k.starts_with("probe/")));
}

#[tokio::test]
async fn a_lost_state_rebuilds_pending_contents() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.k.faults().missing.insert(o.clone());
    w.round(later(60)).await;
    assert_eq!(w.chain("inhouse", &a).contents.len(), 1);
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    w.drone = None;
    let h = keys::target_hash("inhouse");
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{h}.json"))).unwrap();
    w.k.faults().missing.clear();
    w.start();
    let r = w.round(later(120)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.shipper("inhouse").state.set().unwrap(), set, "the same set goes on");
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == 1);
    assert_eq!(w.blob_keys("inhouse").len(), 1);
}

// ---- sets: ownership, new set with overlap, retention, snapshot, tenant targets ----

async fn set_keys(w: &World, t: &str, set: &str) -> BTreeMap<String, String> {
    let s = w.store(t);
    let p = layout::set_prefix(set);
    let mut out = BTreeMap::new();
    for k in s.keys().into_iter().filter(|k| k.starts_with(&p)) {
        let d = s.get(&k).await.unwrap().unwrap();
        out.insert(k.clone(), journal::sha256_hex(&d));
    }
    out
}

async fn sets_on(w: &World, t: &str) -> Vec<String> {
    i3cm_shipper::sets::list(&*w.store(t)).await.unwrap()
}

/// Counter-check with another drone name
#[tokio::test]
async fn empty_volume_starts_a_new_set_naming_the_old_one() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    let before = set_keys(&w, "inhouse", &old).await;
    // state, keys and signing key gone
    w.drone = None;
    std::fs::remove_dir_all(w.dir.path().join("state")).unwrap();
    std::fs::remove_dir_all(w.dir.path().join("keys")).unwrap();
    let sk = crypto::SigningKey::generate();
    std::fs::remove_file(&w.cfg.signing_key_file).unwrap();
    crypto::write_secret(&w.cfg.signing_key_file, hex::encode(sk.key.to_bytes()).as_bytes()).unwrap();
    w.start();
    w.k.put_object(&a, "y", None);
    let r = w.round(later(120)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old);
    assert!(!w.has_alert("inhouse", "backup.target_foreign"));
    let d = i3cm_shipper::sets::descriptor_self(&*w.store("inhouse"), &new).await.unwrap().unwrap();
    assert_eq!(d.predecessor.as_deref(), Some(old.as_str()));
    assert_eq!(set_keys(&w, "inhouse", &old).await, before, "nothing written to the old set");
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "the new set from seq 1");

    // the volume is lost again and the oldest set can no longer be read: the newest one is the
    // drone's own, so that holds nothing up
    w.drone = None;
    std::fs::remove_dir_all(w.dir.path().join("state")).unwrap();
    std::fs::remove_dir_all(w.dir.path().join("keys")).unwrap();
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = Some((layout::set_prefix(&old), u32::MAX));
    w.start();
    let r = w.round(later(150)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let third = w.shipper("inhouse").state.set().unwrap().to_string();
    assert!(third != new && third != old);
    let d = i3cm_shipper::sets::descriptor_self(&*w.store("inhouse"), &third).await.unwrap().unwrap();
    assert_eq!(d.predecessor.as_deref(), Some(new.as_str()));
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = None;

    // another drone name: nothing written, target_foreign
    let mut w2 = World::new(&["inhouse"], true, |c| c.drone = Some("other-drone".into())).await;
    w2.stores.insert("inhouse".into(), w.store("inhouse"));
    w2.start();
    let keys = |w: &World| w.store("inhouse").keys().into_iter().collect::<Vec<_>>();
    // an old upload of the owner, left open: not another drone's to abort
    w.store("inhouse").multipart_start("sets/x", None).await.unwrap();
    w.store("inhouse").age_uploads(Duration::hours(2));
    let n = keys(&w);
    w2.k.add_tenant("acme");
    w2.round(later(180)).await;
    assert!(w2.has_alert("inhouse", "backup.target_foreign"));
    assert_eq!(keys(&w), n, "the other drone wrote nothing, no probe either");
    assert_eq!(w.store("inhouse").open_uploads(), 1, "and aborted nothing");

    // the same drone name on another instance, no state: the same
    let mut w3 = World::new(&["inhouse"], true, |c| {
        c.drone = Some(c.drone_name());
        c.instance = "other-instance".into();
    })
    .await;
    assert_eq!(w3.cfg.drone_name(), w.cfg.drone_name());
    w3.stores.insert("inhouse".into(), w.store("inhouse"));
    w3.start();
    w3.k.add_tenant("acme");
    w3.round(later(240)).await;
    assert!(w3.has_alert("inhouse", "backup.target_foreign"));
    assert_eq!(keys(&w), n, "the other instance wrote nothing");
    assert_eq!(w.store("inhouse").open_uploads(), 1);

    // the descriptor cannot be read: nothing is decided and nothing written until it can
    w3.start();
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = Some((layout::DESCRIPTOR.into(), u32::MAX));
    let r = w3.round(later(270)).await;
    assert!(!r[0].errors.is_empty(), "{r:?}");
    assert!(!w3.has_alert("inhouse", "backup.target_foreign"));
    assert_eq!(keys(&w), n, "nothing written while the owner is unknown");
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = None;
    w3.round(later(280)).await;
    assert!(w3.has_alert("inhouse", "backup.target_foreign"));

    // a drone with a state of its own whose target is moved to this bucket: the same
    let mut w4 = World::new(&["inhouse"], true, |c| c.drone = Some("moved-drone".into())).await;
    let b = w4.k.add_tenant("beta");
    w4.k.put_object(&b, "x", None);
    let r = w4.round(later(300)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    w4.drone = None;
    w4.stores.insert("inhouse".into(), w.store("inhouse"));
    w4.start();
    w4.k.put_object(&b, "y", None);
    w4.round(later(360)).await;
    assert!(w4.has_alert("inhouse", "backup.target_foreign"));
    assert_eq!(keys(&w), n, "the moved drone wrote nothing");
    assert_eq!(w.store("inhouse").open_uploads(), 1);
}

/// The state is there, but the target points to an empty bucket: a new, complete set there; back at the
/// old bucket the old set goes on.
#[tokio::test]
async fn a_target_moved_to_an_empty_store_begins_a_new_set() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    let first = w.store("inhouse");
    let before = set_keys(&w, "inhouse", &old).await;

    w.drone = None;
    w.stores.insert("inhouse".into(), Arc::new(MemStore::new(true)));
    w.start();
    w.k.put_object(&a, "y", None);
    let r = w.round(later(120)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old);
    assert_eq!(sets_on(&w, "inhouse").await, std::slice::from_ref(&new), "nothing of the old set in the new store");
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "complete from seq 1");

    w.drone = None;
    w.stores.insert("inhouse".into(), first);
    assert_eq!(set_keys(&w, "inhouse", &old).await, before, "the old set untouched");
    w.start();
    let r = w.round(later(180)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.shipper("inhouse").state.set(), Some(old.as_str()), "the old set goes on");
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

/// An unfinished snapshot whose target points to an empty bucket: nothing is written there, also not in
/// a later round; back at the old bucket it is finished with its point.
#[tokio::test]
async fn an_unfinished_snapshot_moved_to_an_empty_store_is_reported() {
    let mut w = World::new(&["inhouse"], true, |c| c.mode = config::Mode::Snapshot).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let point = w.k.lines(&a, 0).len();
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some(("/s/".into(), u32::MAX));
    w.round(later(60)).await;
    let st = w.shipper("inhouse").cur.as_ref().unwrap().st.clone();
    assert!(st.snapshot.is_some() && !st.sealed);
    let first = w.store("inhouse");

    w.drone = None;
    w.stores.insert("inhouse".into(), Arc::new(MemStore::new(true)));
    w.start();
    w.k.put_object(&a, "after the point", None);
    for i in 0..2 {
        w.round(later(120 + i * 60)).await;
        assert!(w.has_alert("inhouse", "backup.snapshot_incomplete"));
        assert!(w.store("inhouse").keys().is_empty(), "nothing written, no probe either");
        // and a restart changes nothing
        w.start();
    }

    w.drone = None;
    *first.fail_puts_matching.lock().unwrap() = None;
    w.stores.insert("inhouse".into(), first);
    w.start();
    for i in 0..3 {
        w.round(later(300 + i * 60)).await;
    }
    assert!(!w.has_alert("inhouse", "backup.snapshot_incomplete"));
    let now = &w.shipper("inhouse").cur.as_ref().unwrap().st;
    assert!(now.sealed && now.set == st.set && now.snapshot == st.snapshot);
    assert_eq!(w.fetched("inhouse", &a).await.len(), point);
}

/// The state is there, but the key of its set is gone: one round fails and says so, the next begins a
/// new set that names the old one.
#[tokio::test]
async fn a_lost_key_with_the_state_kept_begins_a_new_set() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    let before = set_keys(&w, "inhouse", &old).await;
    w.drone = None;
    std::fs::remove_dir_all(w.dir.path().join("keys")).unwrap();
    w.start();
    let r = w.round(later(120)).await;
    assert!(r[0].errors.iter().any(|e| e.contains("set-key")), "{r:?}");
    let r = w.round(later(180)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    let d = i3cm_shipper::sets::descriptor_self(&*w.store("inhouse"), &new).await.unwrap().unwrap();
    assert!(new != old && d.predecessor.as_deref() == Some(old.as_str()));
    assert_eq!(set_keys(&w, "inhouse", &old).await, before, "nothing written to the old set");
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "complete from seq 1");
}

/// The state is there, but `drone` or `instance` changed: nothing is written until the name is back.
#[tokio::test]
async fn a_renamed_drone_does_not_write_on_into_its_set() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    let before = set_keys(&w, "inhouse", &set).await;
    let all: Vec<_> = w.store("inhouse").keys().into_iter().collect();
    let (drone, instance) = (w.cfg.drone.clone(), w.cfg.instance.clone());
    w.k.put_object(&a, "y", None);
    for (i, (d, n)) in [(Some("renamed".to_string()), instance.clone()), (drone.clone(), "renamed".to_string())]
        .into_iter()
        .enumerate()
    {
        w.drone = None;
        w.cfg.drone = d.or_else(|| Some(instance.clone()));
        w.cfg.instance = n;
        w.start();
        w.round(later(120 + 60 * i as i64)).await;
        assert!(w.has_alert("inhouse", "backup.target_foreign"));
        assert_eq!(set_keys(&w, "inhouse", &set).await, before, "nothing written under another name");
        assert_eq!(w.store("inhouse").keys().into_iter().collect::<Vec<_>>(), all, "no probe either");
        assert_eq!(sets_on(&w, "inhouse").await, std::slice::from_ref(&set), "no new set");
    }
    w.drone = None;
    w.cfg.drone = drone;
    w.cfg.instance = instance;
    w.start();
    let r = w.round(later(300)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert!(!w.has_alert("inhouse", "backup.target_foreign"));
    assert_eq!(w.shipper("inhouse").state.set(), Some(set.as_str()));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0), "the old name goes on");
}

#[tokio::test]
async fn new_tenant_gets_a_chain_and_the_tenant_list_names_it() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let list1 = w.shipper("inhouse").cur.as_ref().unwrap().st.tenants_obj.clone().unwrap();
    let b = w.k.add_tenant("beta");
    w.k.put_object(&b, "y", None);
    w.round(later(120)).await;
    let list2 = w.shipper("inhouse").cur.as_ref().unwrap().st.tenants_obj.clone().unwrap();
    assert_ne!(list1.key, list2.key, "a new tenant list");
    assert_eq!(w.chain("inhouse", &b).shipped_seq, w.k.seq(&b));
    assert_eq!(w.fetched("inhouse", &b).await, w.k.lines(&b, 0));
    let out = tempfile::tempdir().unwrap();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    fetch::fetch(w.store("inhouse"), "inhouse", &trusted, &w.ids, out.path(), &[], None, later(3600))
        .await
        .unwrap();
    let t = std::fs::read_to_string(out.path().join("tenants.json")).unwrap();
    assert!(t.contains(&a) && t.contains(&b));
}

/// `on_rewind = "new-set"`
#[tokio::test]
async fn rewound_source_starts_a_new_set_when_told_to() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.set.on_rewind = config::OnRewind::NewSet).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    for i in 0..4 {
        w.k.put_object(&a, &format!("a{i}"), None);
        w.k.put_object(&b, &format!("b{i}"), None);
    }
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.k.truncate(&a, 1);
    w.k.put_object(&b, "more", None);
    w.round(later(120)).await;
    assert!(w.has_alert("inhouse", "backup.source_rewound"));
    assert_eq!(w.chain("inhouse", &b).shipped_seq, w.k.seq(&b), "the other chain goes on");
    for i in 0..4 {
        w.round(later(180 + i * 60)).await;
    }
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old, "a new set took over");
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
    assert!(!w.has_alert("inhouse", "backup.source_rewound"));
}

/// `max_age`, and a crash before the old key is removed
#[tokio::test]
async fn new_set_by_generation_overlaps_then_takes_over() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (gone, _) = w.k.put_object(&a, "to be purged", None);
    let (red, _) = w.k.put_object(&a, "secret title", None);
    w.k.put_object(&a, "z", None);
    w.round(later(60)).await;
    w.k.purge_object(&a, &gone);
    w.k.redact(&a, &red, None);
    w.round(later(120)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    let old_key = w.shipper("inhouse").current_set().unwrap().clone();
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    w.round(later(180)).await;
    assert!(w.shipper("inhouse").next.is_some(), "the new set is built beside the old one");
    assert_eq!(w.shipper("inhouse").state.set().unwrap(), old, "the old one still runs");
    for i in 0..3 {
        w.round(later(240 + i * 60)).await;
    }
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old);
    let succ = i3cm_shipper::sets::successor(
        w.store("inhouse"),
        &old,
        &[crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()],
        later(600),
    )
    .await
    .unwrap();
    assert_eq!(succ.as_deref(), Some(new.as_str()), "the old set names its successor");
    let lines = w.fetched("inhouse", &a).await;
    assert!(
        lines.iter().all(|l| !l.contains(&gone) || l.contains("purge_log")),
        "the purged object is in no row of the new set"
    );
    assert!(lines.iter().all(|l| !l.contains("secret title")), "the redacted one only with its replacement");
    let keys = keys::Keys::open(&w.cfg.keys_dir).unwrap();
    assert!(keys.set_key("inhouse", &old).unwrap().is_none(), "old key removed");
    // a crash after the switch, before the key was removed: removed at the next start
    keys.save("inhouse", &old_key).unwrap();
    w.start();
    w.round(later(900)).await;
    assert!(keys.set_key("inhouse", &old).unwrap().is_none());
}

/// `new-set` refused while the current set is incomplete, and `--force`
#[tokio::test]
async fn new_set_on_an_incomplete_set_needs_force() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(vec![7; 100]));
    w.k.faults().missing.insert(o);
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    assert!(w.d().plan_new_set("inhouse", false, later(70)).await.is_err());
    w.d().plan_new_set("inhouse", true, later(80)).await.unwrap();
    w.round(later(120)).await;
    w.round(later(180)).await;
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old, "switched with --force");
}

#[tokio::test]
async fn max_age_starts_a_new_set_and_without_it_none_comes() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.lock.days = 2).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    for d in 0..6 {
        w.round(later(60) + Duration::days(d)).await;
    }
    assert!(w.shipper("inhouse").next.is_none() && w.shipper("inhouse").old_sets().is_empty());
    assert!(w.alerts("inhouse").is_empty(), "{:?}", w.alerts("inhouse"));
    w.cfg.targets[0].policy.set.max_age = Some(std::time::Duration::from_secs(86400 * 7));
    w.start();
    w.round(later(60) + Duration::days(7)).await;
    assert!(w.shipper("inhouse").next.is_some());
    w.round(later(120) + Duration::days(7)).await;
    assert_eq!(w.shipper("inhouse").old_sets().len(), 1);
}

/// Retention renewed over three times `lock.days`; refused renewal
#[tokio::test]
async fn retention_of_the_running_set_is_renewed() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.lock.days = 4).await;
    let a = w.k.add_tenant("acme");
    let base = later(60);
    let set = {
        w.k.put_object(&a, "x", None);
        w.round(base).await;
        w.shipper("inhouse").state.set().unwrap().to_string()
    };
    for d in 1..=12 {
        let now = base + Duration::days(d);
        w.k.put_object(&a, &format!("d{d}"), None);
        w.round(now).await;
        for (k, until) in w.store("inhouse").retention() {
            if k.starts_with(&layout::set_prefix(&set)) {
                let left = until.unwrap() - now;
                assert!(left > Duration::days(1), "{k}: {left} left on day {d}");
            }
        }
    }
    // a day later every record still has a quarter of its time: a warning; two days later less
    *w.store("inhouse").refuse_retention.lock().unwrap() = true;
    w.round(base + Duration::days(13)).await;
    let al = w.shipper("inhouse").state.alerts.values().find(|x| x.id == "backup.retention_error").cloned();
    assert_eq!(al.map(|a| a.level), Some("warn".to_string()));
    w.round(base + Duration::days(15)).await;
    let al = w.shipper("inhouse").state.alerts.values().find(|x| x.id == "backup.retention_error").cloned();
    assert_eq!(al.map(|a| a.level), Some("alarm".to_string()));
}

/// Lost state midway
#[tokio::test]
async fn snapshot_ends_at_its_point_and_seals() {
    let mut w = World::new(&["inhouse"], true, |c| {
        c.mode = config::Mode::Snapshot;
        c.max_rows = 5;
    })
    .await;
    let a = w.k.add_tenant("acme");
    for i in 0..12 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    let point = w.k.seq(&a);
    w.round(later(60)).await;
    assert!(w.chain("inhouse", &a).shipped_seq < point, "not all in one round");
    w.k.put_object(&a, "after the point", None);
    let late = w.k.add_tenant("late");
    w.k.put_object(&late, "y", None);
    // the state is lost midway
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    // one answer per tenant and round: a transaction of five lines per round
    for i in 0..14 {
        w.round(later(120 + i * 60)).await;
    }
    let st = w.shipper("inhouse").cur.as_ref().unwrap().st.clone();
    assert!(st.sealed);
    assert_eq!(st.chains[&a].shipped_seq, point);
    assert!(!st.chains.contains_key(&late), "the new tenant is not in the snapshot");
    let calls = w.k.counters();
    w.round(later(900)).await;
    w.round(later(900) + Duration::days(3)).await;
    let after = w.k.counters();
    assert_eq!((calls.tenants, calls.changes), (after.tenants, after.changes), "no request after sealing");
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let set = st.set.clone();
    let sub = store::Sub::new(w.store("inhouse"), layout::set_prefix(&set));
    let (h, _) = replicate::latest_heads(&sub, &set, &trusted, later(86400 * 4)).await.unwrap();
    let h = h.unwrap();
    assert!(h.body.sealed && h.body.snapshot.is_some());
    assert!(
        w.shipper("inhouse")
            .alerter
            .log
            .lock()
            .unwrap()
            .iter()
            .any(|a| a["alert"]["id"] == "backup.snapshot_complete")
    );
}

/// Only the tenants a target names; a tenant target holds its own chain only
#[tokio::test]
async fn targets_take_only_their_tenants() {
    let mut w = World::new(&["inhouse", "own"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    let c = w.k.add_tenant("gamma");
    w.cfg.targets[0].tenants = vec![a.clone(), b.clone()];
    w.cfg.targets[1].scope = config::ScopeKind::Tenant;
    w.cfg.targets[1].tenant = Some(c.clone());
    w.start();
    for t in [&a, &b, &c] {
        w.k.put_object(t, "x", None);
    }
    let r = w.round(later(60)).await;
    assert!(r.iter().all(|r| r.errors.is_empty()), "{r:?}");
    let chains: Vec<String> = w.shipper("inhouse").cur.as_ref().unwrap().st.chains.keys().cloned().collect();
    assert_eq!(chains, {
        let mut v = vec![a.clone(), b.clone()];
        v.sort();
        v
    });
    let own: Vec<String> = w.shipper("own").cur.as_ref().unwrap().st.chains.keys().cloned().collect();
    assert_eq!(own, vec![c.clone()]);
}

#[tokio::test]
async fn purged_tenant_of_a_tenant_target_closes_its_chain() {
    let mut w = World::new(&["own"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.cfg.targets[0].scope = config::ScopeKind::Tenant;
    w.cfg.targets[0].tenant = Some(a.clone());
    w.start();
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    w.k.purge_tenant(&a);
    w.round(later(120)).await;
    assert!(w.chain("own", &a).closed);
    let set = w.shipper("own").state.set().unwrap().to_string();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let sub = store::Sub::new(w.store("own"), layout::set_prefix(&set));
    let (h, _) = replicate::latest_heads(&sub, &set, &trusted, later(200)).await.unwrap();
    assert!(h.unwrap().body.chains.iter().all(|c| c.closed));
}

#[tokio::test]
async fn one_target_down_does_not_hold_up_the_other() {
    let mut w = World::new(&["inhouse", "second"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    w.store("second").set_down(true);
    for i in 0..6 {
        w.k.put_object(&a, &format!("y{i}"), None);
        w.round(later(120 + i * 600)).await;
        assert_eq!(w.chain("inhouse", &a).shipped_seq, w.k.seq(&a));
    }
    assert!(w.has_alert("second", "backup.ship_error"));
    w.store("second").set_down(false);
    w.round(later(4000)).await;
    assert_eq!(w.chain("second", &a).shipped_seq, w.k.seq(&a));
    assert_eq!(w.fetched("second", &a).await, w.k.lines(&a, 0));
}

/// A copier from the drone's target `from` to the in-memory replica `to`.
fn replicator(w: &World, from: &str, to: Arc<MemStore>, days: u32) -> (replicate::Replicator, String) {
    let signer = crypto::SigningKey::generate();
    let public = signer.public_hex();
    let mut policy = w.cfg.target(from).unwrap().policy.clone();
    policy.lock.days = days;
    let r = replicate::Replicator {
        name: "offsite".into(),
        from_name: from.into(),
        src: w.store(from),
        dst: to,
        policy,
        signer: Arc::new(signer),
        trusted: vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()],
        alerts: w.cfg.alerts.clone(),
        alerter: alerts::Alerter::new(None),
        state_path: w.dir.path().join("replica.json"),
        state: Default::default(),
    };
    (r, public)
}

#[tokio::test]
async fn replica_copies_records_in_parts_and_acknowledges() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    *w.k.part_size.lock().unwrap() = 64 << 10;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "small", Some(bytes(1000, 1)));
    w.k.put_object(&a, "large", Some(bytes(300 << 10, 2)));
    w.k.big_txn(&a, 20_000, 40);
    let base = later(60);
    let r = w.round(base).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    let off = Arc::new(MemStore::new(true));
    let (mut rp, signer) = replicator(&w, "inhouse", off.clone(), 4);
    let rep = rp.round(base + Duration::seconds(10)).await.unwrap();
    assert!(rep.errors.is_empty() && rep.manifests > 0, "{rep:?}");
    // everything of the set lies on the replica, the records in parts with the same checksums
    let src = w.store("inhouse");
    for k in src.keys().into_iter().filter(|k| k.starts_with("sets/") && !k.contains("/acks/")) {
        let (a, b) = (src.head_full(&k).await.unwrap().unwrap(), off.head_full(&k).await.unwrap());
        let b = b.unwrap_or_else(|| panic!("{k} not on the replica"));
        assert_eq!(a.checksum(), b.checksum(), "{k}");
        assert!(b.retain_until.is_some(), "{k} has no retention on the replica");
    }
    // a signed acknowledgement per chain went back into the target
    let acks: Vec<String> = src.keys().into_iter().filter(|k| k.contains("/acks/offsite/")).collect();
    assert_eq!(acks.len(), 1, "{acks:?}");
    let body = layout::Signed::open(&src.get(&acks[0]).await.unwrap().unwrap(), layout::KIND_ACK, &[signer]).unwrap();
    let ack: layout::ReplicaAck = serde_json::from_slice(&body).unwrap();
    assert_eq!(ack.last, w.chain("inhouse", &a).shipped_seq);
    // the replica alone restores the tenant
    let out = tempfile::tempdir().unwrap();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let f = fetch::fetch(off.clone(), "inhouse", &trusted, &w.ids, out.path(), &[], None, base + Duration::hours(1))
        .await
        .unwrap();
    assert!(f.ok && f.chains[0].pending.is_empty(), "{:?}", f.chains);
    // read under the replica's own name: the descriptor names the target it is filled from
    for (via, ok) in [(vec![], false), (vec!["inhouse".to_string()], true)] {
        let out = tempfile::tempdir().unwrap();
        let mut r = fetch::Request::new("offsite", &trusted, &w.ids, out.path(), base + Duration::hours(1));
        r.via = via.clone();
        let f = fetch::run(off.clone(), &r).await.unwrap();
        assert_eq!(f.ok, ok, "via {via:?}: {:?}", f.findings);
    }
    // a second pass copies nothing
    let again = rp.round(base + Duration::seconds(20)).await.unwrap();
    assert_eq!((again.manifests, again.objects), (0, 0), "{again:?}");
    // a record that rots on the target is not copied
    w.k.put_object(&a, "later", Some(bytes(2000, 3)));
    w.round(base + Duration::seconds(30)).await;
    let seg = src
        .keys()
        .into_iter()
        .find(|k| k.contains("/s/") && off.keys().iter().all(|o| o != k))
        .expect("a new segment");
    src.tamper(&seg, |d| {
        let i = d.len() / 2;
        d[i] ^= 1;
    });
    let bad = rp.round(base + Duration::seconds(40)).await.unwrap();
    assert!(!bad.errors.is_empty(), "{bad:?}");
    assert!(!off.keys().contains(&seg));
    assert!(rp.state.alerts.values().any(|x| x.id == "backup.replica_error"));
}

#[tokio::test]
async fn replica_renews_retention_and_the_dead_mans_switch_watches_the_target() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.lock.days = 4).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    w.round(base).await;
    let off = Arc::new(MemStore::new(true));
    let (mut rp, _) = replicator(&w, "inhouse", off.clone(), 4);
    rp.round(base).await.unwrap();
    for d in 1..=8 {
        let now = base + Duration::days(d);
        w.k.put_object(&a, &format!("d{d}"), None);
        w.round(now).await;
        let rep = rp.round(now + Duration::seconds(5)).await.unwrap();
        assert!(rep.errors.is_empty(), "{rep:?}");
        for (k, until) in off.retention() {
            let left = until.unwrap() - now;
            assert!(left > Duration::days(1), "{k}: {left} left on the replica on day {d}");
        }
        assert!(!rp.state.alerts.values().any(|x| x.id == "backup.target_dead"));
    }
    // the drone stops: no newer head state, the replica's pass raises the alarm
    rp.round(base + Duration::days(8) + Duration::minutes(20)).await.unwrap();
    assert!(rp.state.alerts.values().any(|x| x.id == "backup.target_dead" && x.level == "alarm"));
}

#[tokio::test]
async fn sealed_snapshot_set_is_at_rest_for_the_dead_mans_switch() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    for i in 0..4 {
        w.round(base + Duration::seconds(i)).await;
    }
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
    w.round(base + Duration::seconds(10)).await;
    assert!(
        w.drone.as_ref().unwrap().last_tenants.is_none(),
        "a round that asks nothing leaves no list of an earlier one"
    );
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 0);
    let rep = rp.round(base + Duration::days(3)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    assert!(!rp.state.alerts.values().any(|x| x.id == "backup.target_dead"), "{:?}", rp.state.alerts);
}

#[tokio::test]
async fn second_drone_on_the_same_target_makes_the_target_invalid() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    w.round(base).await;
    // a second deployment under the same name and key, with a state of its own, on the same bucket
    let mut v = World::new(&["inhouse"], false, |_| {}).await;
    v.stores.insert("inhouse".into(), w.store("inhouse"));
    std::fs::copy(&w.cfg.signing_key_file, &v.cfg.signing_key_file).unwrap();
    let b = v.k.add_tenant("other");
    v.k.put_object(&b, "y", None);
    v.start();
    let r = v.round(base + Duration::seconds(5)).await;
    w.k.put_object(&a, "z", None);
    let r2 = w.round(base + Duration::seconds(10)).await;
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 0);
    rp.round(base + Duration::seconds(20)).await.unwrap();
    let sets = sets_on(&w, "inhouse").await;
    // the second one started a set of its own; both get head states
    assert_eq!(sets.len(), 2, "{sets:?} {r:?}");
    assert!(r2[0].heads, "{r2:?}");
    assert!(rp.state.alerts.values().any(|x| x.id == "backup.set_invalid"), "{:?}", rp.state.alerts);
}

/// Fetch the current set of a target for the given tenants only; the report and the lines of
/// each tenant.
async fn fetch_only(w: &World, t: &str, only: &[&str]) -> (fetch::VerifyReport, BTreeMap<String, Vec<String>>) {
    let out = tempfile::tempdir().unwrap();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let only: Vec<String> = only.iter().map(|s| s.to_string()).collect();
    let rep = fetch::fetch(w.store(t), t, &trusted, &w.ids, out.path(), &only, None, Utc::now() + Duration::days(30))
        .await
        .unwrap();
    let mut by = BTreeMap::new();
    if let Ok(dirs) = std::fs::read_dir(out.path().join("changes")) {
        for d in dirs {
            let d = d.unwrap().path();
            let mut files: Vec<_> = std::fs::read_dir(&d).unwrap().map(|e| e.unwrap().path()).collect();
            files.sort();
            let mut lines = vec![];
            for f in files {
                lines.extend(std::fs::read_to_string(f).unwrap().lines().map(String::from));
            }
            by.insert(d.file_name().unwrap().to_str().unwrap().to_string(), lines);
        }
    }
    (rep, by)
}

/// Keys of the head states of the current set.
fn heads_keys(w: &mut World, t: &str) -> Vec<String> {
    let set = w.shipper(t).state.set().unwrap().to_string();
    let p = layout::set_prefix(&set) + "heads/";
    w.store(t).keys().into_iter().filter(|k| k.starts_with(&p)).collect()
}

#[tokio::test]
async fn tenant_list_keeps_the_chains_of_tenants_out_of_scope() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    w.k.put_object(&a, "x", None);
    w.k.put_object(&b, "y", None);
    w.round(later(60)).await;
    // beta leaves the scope, and the tenant list changes: beta's chain stays restorable
    w.k.set_scope(&b, false);
    w.k.add_tenant("gamma");
    w.k.put_object(&a, "z", None);
    w.round(later(120)).await;
    let (rep, by) = fetch_only(&w, "inhouse", &[]).await;
    assert!(rep.ok, "{:?}", rep.chains);
    let (rep, by_b) = fetch_only(&w, "inhouse", &[&b]).await;
    assert!(rep.ok, "{:?}", rep.chains);
    assert_eq!(by_b.get(&b), Some(&w.k.lines(&b, 0)));
    assert_eq!(by.get(&b), Some(&w.k.lines(&b, 0)));
}

#[tokio::test]
async fn lost_state_keeps_the_chain_of_a_purged_tenant() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    w.k.put_object(&a, "x", None);
    w.k.put_object(&b, "y", None);
    w.round(later(60)).await;
    let lines_b = w.k.lines(&b, 0);
    w.k.purge_tenant(&b);
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    w.k.put_object(&a, "z", None);
    let r = w.round(later(120)).await;
    assert!(r[0].new_set.is_none(), "{r:?}");
    let ch = w.chain("inhouse", &b);
    assert_eq!(ch.shipped_seq, 1);
    assert!(ch.closed);
    let (rep, by) = fetch_only(&w, "inhouse", &[&b]).await;
    assert!(rep.ok, "{:?}", rep.chains);
    assert_eq!(by.get(&b), Some(&lines_b));
    let (rep, _) = fetch_only(&w, "inhouse", &[]).await;
    assert!(rep.ok, "{:?}", rep.chains);
}

#[tokio::test]
async fn sealing_head_state_that_fails_is_written_again() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some(("/heads/".into(), 1));
    let base = later(60);
    w.round(base).await;
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
    // the drone restarts before the head state could be written
    w.start();
    w.round(base + Duration::seconds(30)).await;
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let sub = store::Sub::new(w.store("inhouse"), layout::set_prefix(&set));
    let (h, _) = replicate::latest_heads(&sub, &set, &trusted, base + Duration::minutes(1)).await.unwrap();
    assert!(h.unwrap().body.sealed, "the sealing head state is written after all");
}

#[tokio::test]
async fn snapshot_is_not_sealed_while_contents_wait_for_their_manifest() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(1000, 1)));
    w.k.faults().not_restored.insert(o.clone());
    let base = later(60);
    w.round(base).await;
    assert!(!w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
    w.k.faults().not_restored.clear();
    // the content is written, its manifest fails
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some(("/m/".into(), 1));
    w.round(base + Duration::seconds(30)).await;
    assert!(!w.shipper("inhouse").cur.as_ref().unwrap().st.sealed, "not sealed with a content in no manifest");
    w.round(base + Duration::seconds(60)).await;
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
    let (rep, _) = fetch_only(&w, "inhouse", &[]).await;
    assert!(rep.ok && rep.chains[0].pending.is_empty(), "{:?}", rep.chains);
}

#[tokio::test]
async fn snapshot_of_no_tenant_is_not_begun() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    // an account without a scope: the list is empty
    for i in 0..2 {
        let r = w.round(later(60 + i * 60)).await;
        assert!(r[0].errors.iter().any(|e| e.contains("BackupScope")), "{:?}", r[0].errors);
        let st = &w.shipper("inhouse").cur.as_ref().unwrap().st;
        assert!(st.snapshot.is_none() && !st.sealed);
    }
    // with the scope set the same set takes its point
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let point = w.k.seq(&a);
    w.k.faults().refuse = Some((403, "backup.right_required".into()));
    w.k.faults().refuse_changes = 2;
    w.round(later(180)).await;
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.snapshot.is_some());
    // the state is lost: the point is found, though the first head states carry none
    w.k.put_object(&a, "after the point", None);
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    for i in 0..3 {
        w.round(later(240 + i * 60)).await;
    }
    let st = &w.shipper("inhouse").cur.as_ref().unwrap().st;
    assert!(st.sealed);
    assert_eq!((st.snapshot.as_ref().unwrap()[&a], st.chains[&a].shipped_seq), (point, point));
}

#[tokio::test]
async fn a_snapshot_point_without_its_tenant_list_is_not_written() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    // the first head state refers to an empty list
    w.round(later(60)).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some(("/tenants/".into(), u32::MAX));
    let r = w.round(later(120)).await;
    assert!(r[0].errors.iter().any(|e| e.contains("tenant list")) && !r[0].heads, "{r:?}");
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = None;
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    for i in 0..3 {
        w.round(later(180 + i * 60)).await;
    }
    let st = &w.shipper("inhouse").cur.as_ref().unwrap().st;
    assert!(st.sealed && st.snapshot.as_ref().unwrap().contains_key(&a), "{:?}", st.snapshot);
}

#[tokio::test]
async fn an_empty_sealed_snapshot_is_an_error() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    w.round(later(60)).await;
    // as an earlier version left it
    let live = w.d().shipper("inhouse").unwrap().cur.as_mut().unwrap();
    live.st.snapshot = Some(Default::default());
    live.st.sealed = true;
    for i in 0..2 {
        let r = w.round(later(120 + i * 60)).await;
        assert!(r[0].errors.iter().any(|e| e.starts_with("backup.snapshot_incomplete")), "{r:?}");
    }
}

#[tokio::test]
async fn a_round_says_when_the_tenant_list_was_not_read() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.k.faults().down = true;
    let r = w.round(later(60)).await;
    // no alert yet, yet nothing was backed up
    assert!(r[0].errors.is_empty() && w.d().unread.is_some());
    w.k.faults().down = false;
    w.round(later(120)).await;
    assert!(w.d().unread.is_none());
}

#[tokio::test]
async fn snapshot_with_a_tenant_purged_before_it_was_read_seals() {
    let mut w = World::new(&["inhouse"], false, |c| c.mode = config::Mode::Snapshot).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    w.k.put_object(&a, "x", None);
    w.k.put_object(&b, "y", None);
    // the first round fixes the point but reads nothing
    w.k.faults().refuse = Some((403, "backup.right_required".into()));
    w.k.faults().refuse_changes = 2;
    let base = later(60);
    w.round(base).await;
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.snapshot.is_some());
    w.k.purge_tenant(&b);
    w.round(base + Duration::seconds(30)).await;
    w.round(base + Duration::seconds(60)).await;
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
}

#[tokio::test]
async fn records_in_parts_are_read_part_by_part() {
    let mut w = World::new(&["inhouse"], true, small_parts).await;
    *w.k.part_size.lock().unwrap() = 64 << 10;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "large", Some(bytes(300 << 10, 2)));
    w.k.big_txn(&a, 20_000, 40);
    let base = later(60);
    w.round(base).await;
    let s = w.store("inhouse");
    *s.largest_read.lock().unwrap() = 0;
    // a lost state: the drone reads its segments again
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    w.k.put_object(&a, "after", None);
    let r = w.round(base + Duration::seconds(30)).await;
    assert!(r[0].errors.is_empty() && r[0].new_set.is_none(), "{r:?}");
    let bound = (64 << 10) + 4096;
    assert!(*s.largest_read.lock().unwrap() <= bound, "restart read {} at once", s.largest_read.lock().unwrap());
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
    assert!(*s.largest_read.lock().unwrap() <= bound, "fetch read {} at once", s.largest_read.lock().unwrap());
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 4);
    let rep = rp.round(base + Duration::seconds(40)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    assert!(*s.largest_read.lock().unwrap() <= bound, "replicate read {} at once", s.largest_read.lock().unwrap());
}

#[tokio::test]
async fn an_answer_stops_at_a_byte_bound() {
    let mut w = World::new(&["inhouse"], false, |c| c.buffer_budget = 256 << 10).await;
    let a = w.k.add_tenant("acme");
    for i in 0..60 {
        w.k.big_txn(&a, 10, 1000 + i);
    }
    let r = w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.shipped_seq < 60 && r[0].behind, "one answer took {} transactions", ch.shipped_seq);
    for i in 0..20 {
        w.round(later(61 + i)).await;
    }
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

#[tokio::test]
async fn content_row_that_cannot_be_read_holds_complete_and_is_reported() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.k.txn(
        &a,
        vec![mock::MockRow {
            table: "content".into(),
            op: "opened".into(),
            row: serde_json::json!({"objectId": "0b8f", "size": 10, "validFrom": 1}),
            download: true,
        }],
    );
    w.k.put_object(&a, "y", None);
    let r = w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert_eq!(ch.shipped_seq, 3);
    assert_eq!(ch.complete_seq(), 1, "complete stops before the row that cannot be read");
    assert!(!r[0].errors.is_empty(), "{r:?}");
}

#[tokio::test]
async fn failed_webhook_deliveries_are_sent_again_in_order() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let hits = Arc::new(AtomicU32::new(0));
    let got = Arc::new(std::sync::Mutex::new(Vec::<serde_json::Value>::new()));
    let (h, g) = (hits.clone(), got.clone());
    let app = axum::Router::new().route(
        "/hook",
        axum::routing::post(move |axum::Json(v): axum::Json<serde_json::Value>| {
            let (h, g) = (h.clone(), g.clone());
            async move {
                if h.fetch_add(1, Ordering::SeqCst) < 2 {
                    return axum::http::StatusCode::INTERNAL_SERVER_ERROR;
                }
                g.lock().unwrap().push(v);
                axum::http::StatusCode::OK
            }
        }),
    );
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/hook", l.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(l, app).await.unwrap() });
    let mut w = World::new(&["inhouse"], false, |c| c.alerts.webhook = Some(url)).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.k.faults().refuse = Some((403, "backup.right_required".into()));
    w.k.faults().refuse_count = 1;
    let base = later(60);
    w.round(base).await;
    assert!(w.has_alert("inhouse", "backup.source_denied"));
    for i in 1..=12 {
        w.round(base + Duration::minutes(i)).await;
    }
    let got = got.lock().unwrap().clone();
    let events: Vec<(String, String)> = got
        .iter()
        .map(|v| (v["event"].as_str().unwrap().into(), v["alert"]["id"].as_str().unwrap().into()))
        .collect();
    assert_eq!(
        events,
        vec![
            ("raised".to_string(), "backup.source_denied".to_string()),
            ("cleared".to_string(), "backup.source_denied".to_string())
        ]
    );
}

#[tokio::test]
async fn catching_up_writes_few_head_states() {
    let mut w = World::new(&["inhouse"], false, |c| c.max_rows = 6).await;
    let a = w.k.add_tenant("acme");
    for i in 0..40 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    let base = later(60);
    let mut i = 0;
    loop {
        let r = w.round(base + Duration::seconds(i)).await;
        i += 1;
        if !r[0].behind || i > 100 {
            break;
        }
    }
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 40);
    assert!(i >= 20, "catching up took only {i} rounds");
    let n = heads_keys(&mut w, "inhouse").len();
    assert!(n <= 3, "{n} head states for {i} rounds of catching up");
    // the last one names the end of the catch-up
    let (_, by) = fetch_only(&w, "inhouse", &[]).await;
    assert_eq!(by.get(&a), Some(&w.k.lines(&a, 0)));
}

#[tokio::test]
async fn replica_copies_every_head_state_and_checks_their_chain() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let base = later(60);
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), None);
        w.round(base + Duration::minutes(i)).await;
    }
    let src = heads_keys(&mut w, "inhouse");
    assert!(src.len() >= 3);
    let off = Arc::new(MemStore::new(true));
    let (mut rp, _) = replicator(&w, "inhouse", off.clone(), 4);
    let rep = rp.round(base + Duration::minutes(5)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    let copied: Vec<String> = off.keys().into_iter().filter(|k| k.contains("/heads/")).collect();
    assert_eq!(copied, src, "every head state is on the replica");
    // a head state signed with the right key that does not follow its predecessor
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    let sk = crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap();
    let last = w.store("inhouse").get(src.last().unwrap()).await.unwrap().unwrap();
    let mut body: layout::HeadsBody = serde_json::from_slice(&layout::Signed::open(&last, layout::KIND_HEADS, &[sk.public_hex()]).unwrap()).unwrap();
    body.n += 1;
    body.at = base + Duration::minutes(6);
    body.prev = "f".repeat(64);
    let key = layout::set_prefix(&set) + &layout::heads_key(body.at, body.n);
    w.store("inhouse")
        .put(&key, layout::Signed::sign(&sk, layout::KIND_HEADS, &body).unwrap(), None)
        .await
        .unwrap();
    rp.round(base + Duration::minutes(7)).await.unwrap();
    assert!(rp.state.alerts.values().any(|x| x.id == "backup.heads_invalid"), "{:?}", rp.state.alerts);
    assert!(!off.keys().contains(&key), "a head state outside the chain is not copied");
}

#[tokio::test]
async fn replica_checks_the_tenant_list_against_the_head_state() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    w.round(base).await;
    let list = w.store("inhouse").keys().into_iter().find(|k| k.contains("/tenants/")).unwrap();
    w.store("inhouse").tamper(&list, |d| {
        let i = d.len() / 2;
        d[i] ^= 1;
    });
    let off = Arc::new(MemStore::new(true));
    let (mut rp, _) = replicator(&w, "inhouse", off.clone(), 4);
    let rep = rp.round(base + Duration::seconds(10)).await.unwrap();
    assert!(!rep.errors.is_empty(), "{rep:?}");
    assert!(!off.keys().contains(&list), "a rotten tenant list is not copied");
    assert!(!off.keys().iter().any(|k| k.contains("/heads/")), "nor the head state that names it");
}

#[tokio::test]
async fn status_names_no_content_hash() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let c = bytes(1000, 7);
    let (o, _) = w.k.put_object(&a, "x", Some(c.clone()));
    w.k.faults().missing.insert(o);
    w.round(later(60)).await;
    let st = w.shipper("inhouse").state.clone();
    let v = ship::status_view(&st);
    let text = serde_json::to_string(&v).unwrap();
    assert!(!text.contains(&journal::sha256_hex(&c)), "{text}");
    assert!(text.contains("pending"), "{text}");
}

#[tokio::test]
async fn answer_that_breaks_off_is_asked_again_without_an_error() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..6 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.k.faults().break_stream = 1;
    let r = w.round(later(60)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0);
    w.k.faults().cut_at_line = 1;
    let r = w.round(later(120)).await;
    assert!(r[0].errors.is_empty(), "{r:?}");
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 0);
    w.round(later(180)).await;
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

/// Drive `run` on a virtual clock until `secs` have passed; the answers of `changes` it asked.
async fn run_for(w: &mut World, start: DateTime<Utc>, secs: i64) -> u32 {
    let before = w.k.counters().changes;
    let t = Arc::new(std::sync::Mutex::new(start));
    let clock = {
        let t = t.clone();
        move || *t.lock().unwrap()
    };
    let sleep = {
        let t = t.clone();
        move |d: std::time::Duration| {
            *t.lock().unwrap() += Duration::from_std(d).unwrap();
            async {}
        }
    };
    ship::run_rounds(w.d(), std::time::Duration::from_secs(10), clock, sleep, Some(start + Duration::seconds(secs)), &|| false)
        .await
        .unwrap();
    w.k.counters().changes - before
}

#[tokio::test]
async fn run_backs_off_while_the_target_refuses_writes() {
    let mut w = World::new(&["inhouse"], false, |c| {
        c.max_rows = 6;
        c.targets[0].policy.flush.max_age = Some(std::time::Duration::ZERO);
    })
    .await;
    let a = w.k.add_tenant("acme");
    for i in 0..30 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    let start = later(60);
    w.round(start).await;
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some(("/s/".into(), u32::MAX));
    let n = run_for(&mut w, start + Duration::seconds(10), 300).await;
    assert!(n <= 12, "{n} answers read in five minutes while the target refuses every segment");
    // the target takes writes again: the drone catches up quickly
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = None;
    run_for(&mut w, start + Duration::seconds(1000), 120).await;
    assert_eq!(w.chain("inhouse", &a).shipped_seq, 30);
}

#[tokio::test]
async fn crash_between_head_state_and_state_file_does_not_fork_the_head_states() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    w.round(base).await;
    let path = w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")));
    let saved = std::fs::read(&path).unwrap();
    w.k.put_object(&a, "y", None);
    w.round(base + Duration::minutes(1)).await;
    // the head state of that round is on the target, the state file is the one before
    w.drone = None;
    std::fs::write(&path, &saved).unwrap();
    w.start();
    w.k.put_object(&a, "z", None);
    w.round(base + Duration::minutes(2)).await;
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 4);
    let rep = rp.round(base + Duration::minutes(3)).await.unwrap();
    assert!(rep.errors.is_empty(), "{rep:?}");
    assert!(!rp.state.alerts.values().any(|x| x.id == "backup.heads_invalid"), "{:?}", rp.state.alerts);
    let src = heads_keys(&mut w, "inhouse");
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_eq!(
        rp.state.sets[&set].heads_key.as_deref(),
        src.last().map(|k| k.strip_prefix(&layout::set_prefix(&set)).unwrap())
    );
}

#[tokio::test]
async fn chain_not_reconciled_after_a_lost_state_is_not_named_empty() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    w.k.put_object(&a, "x", None);
    w.k.put_object(&b, "y", None);
    let base = later(60);
    w.round(base).await;
    let lines_b = w.k.lines(&b, 0);
    w.k.purge_tenant(&b);
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    // the manifests cannot be read while the drone starts again
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = Some(("/m/".into(), 1000));
    w.round(base + Duration::minutes(1)).await;
    *w.store("inhouse").fail_gets_matching.lock().unwrap() = None;
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    let sub = store::Sub::new(w.store("inhouse"), layout::set_prefix(&set));
    let (h, _) = replicate::latest_heads(&sub, &set, &trusted, base + Duration::minutes(2)).await.unwrap();
    let h = h.unwrap();
    assert!(h.body.chains.iter().all(|c| c.last > 0), "a chain named at seq 0: {:?}", h.body.chains);
    // once the target can be read, the chain comes back as it was
    w.round(base + Duration::minutes(2)).await;
    let (rep, by) = fetch_only(&w, "inhouse", &[&b]).await;
    assert!(rep.ok, "{:?}", rep.chains);
    assert_eq!(by.get(&b), Some(&lines_b));
}

// ---- fetch: state, phases and the exchange format -------------------------------------------

#[path = "support/kernel_reader.rs"]
mod kernel_reader;

fn trusted_of(w: &World) -> Vec<String> {
    vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()]
}

fn request<'a>(w: &'a World, t: &str, out: &std::path::Path) -> fetch::Request<'a> {
    fetch::Request::new(t, &trusted_of(w), &w.ids, out, Utc::now() + Duration::days(30))
}

/// Every file under a directory with its bytes, by path relative to it.
fn tree(dir: &std::path::Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(base: &std::path::Path, d: &std::path::Path, out: &mut BTreeMap<String, Vec<u8>>) {
        let Ok(rd) = std::fs::read_dir(d) else { return };
        for e in rd.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(base, &p, out);
            } else {
                out.insert(p.strip_prefix(base).unwrap().display().to_string(), std::fs::read(&p).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(dir, dir, &mut out);
    out
}

/// The lines under `changes/<tenant>/` in file order.
fn changes_of(dir: &std::path::Path, tenant: &str) -> Vec<String> {
    let d = dir.join("changes").join(tenant);
    let mut files: Vec<_> = std::fs::read_dir(&d).map(|r| r.map(|e| e.unwrap().path()).collect()).unwrap_or_default();
    files.sort();
    files
        .iter()
        .flat_map(|f| std::fs::read_to_string(f).unwrap().lines().map(String::from).collect::<Vec<_>>())
        .collect()
}

fn seq_of_line(l: &str) -> i64 {
    serde_json::from_str::<serde_json::Value>(l).unwrap()["seq"].as_i64().unwrap()
}

fn up_to(lines: Vec<String>, state: i64) -> Vec<String> {
    lines.into_iter().filter(|l| seq_of_line(l) <= state).collect()
}

fn record(dir: &std::path::Path) -> fetch::FetchRecord {
    serde_json::from_slice(&std::fs::read(dir.join("shipper/fetch.json")).unwrap()).unwrap()
}

fn contents_lines(dir: &std::path::Path) -> Vec<fetch::ContentLine> {
    std::fs::read_to_string(dir.join("shipper/contents.ndjson"))
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect()
}

fn state_of(rec: &fetch::FetchRecord, tenant: &str) -> i64 {
    rec.tenants.iter().find(|t| t.id == tenant).map(|t| t.state).unwrap()
}

fn blob_files(dir: &std::path::Path) -> Vec<String> {
    tree(&dir.join("blobs")).into_keys().collect()
}

#[tokio::test]
async fn fetch_until_time_cuts_each_tenant_and_keeps_later_purges_aside() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    let t0 = Utc::now() - Duration::hours(2);
    let at = |m: i64| t0 + Duration::minutes(m);
    w.k.set_clock(Some(at(0)));
    let (oa, _) = w.k.put_object(&a, "a1", None);
    w.k.put_object(&b, "b1", None);
    // acme: the transaction at the boundary is later than the one after it
    w.k.set_clock(Some(at(20)));
    w.k.update_object(&a, &oa, "a2", None);
    w.k.set_clock(Some(at(10)));
    w.k.update_object(&a, &oa, "a3", None);
    w.k.set_clock(Some(at(10)));
    let (ob, _) = w.k.put_object(&b, "b2", None);
    // after the boundary: a purge in beta, a redaction in acme
    w.k.set_clock(Some(at(30)));
    let purge = w.k.purge_object(&b, &ob);
    w.k.set_clock(Some(at(40)));
    let redaction = w.k.redact(&a, &oa, None);
    w.k.set_clock(None);
    w.round(later(60)).await;

    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.until = Some(fetch::Until::Time(at(15)));
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    let rec = record(out.path());
    // acme: seq 2 is later than the boundary, so seq 3 (earlier) is not taken either
    assert_eq!(state_of(&rec, &a), 1);
    assert_eq!(state_of(&rec, &b), 2);
    assert_eq!(changes_of(out.path(), &a), up_to(w.k.lines(&a, 0), 1));
    assert_eq!(changes_of(out.path(), &b), up_to(w.k.lines(&b, 0), 2));
    // later purges and redactions are kept aside and named in the report
    let later_a = std::fs::read_to_string(out.path().join("shipper/later").join(format!("{a}.ndjson"))).unwrap();
    assert!(later_a.lines().all(|l| seq_of_line(l) == redaction) && later_a.contains("\"redacted\""), "{later_a}");
    let later_b = std::fs::read_to_string(out.path().join("shipper/later").join(format!("{b}.ndjson"))).unwrap();
    assert!(later_b.lines().all(|l| seq_of_line(l) == purge) && later_b.contains("\"purged\""), "{later_b}");
    let ch = |t: &str| rep.chains.iter().find(|c| c.tenant.as_deref() == Some(t)).unwrap().clone();
    assert_eq!(ch(&a).later, vec![redaction]);
    assert_eq!(ch(&b).later, vec![purge]);
    assert_eq!((ch(&a).fetched_to, ch(&a).verified_to, ch(&a).head_seq), (1, redaction, redaction));
    assert_eq!(rec.filter.until_time, Some(at(15)));
    // a transaction exactly at the time belongs to the state
    let eq = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", eq.path());
    r.until = Some(fetch::Until::Time(at(10)));
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert_eq!(state_of(&record(eq.path()), &b), 2);
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
    // the kernel's reader takes it, and sees nothing after the state
    let read = kernel_reader::rows(out.path(), &[], None).unwrap();
    assert_eq!(
        read.iter().map(|t| (t.id.clone(), t.last)).collect::<BTreeMap<_, _>>(),
        BTreeMap::from([(a.clone(), 1), (b.clone(), 2)])
    );

    // a seq for one tenant
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.tenants = vec!["acme".into()];
    r.until = Some(fetch::Until::Seq(2));
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert_eq!(changes_of(out.path(), &a), up_to(w.k.lines(&a, 0), 2));
    assert_eq!(state_of(&record(out.path()), &a), 2);
    // a seq with two tenants, or beyond the head, is refused before anything is written
    for (tenants, until) in [(vec![], 2), (vec!["acme".to_string()], redaction + 1), (vec!["acme".to_string()], 0)] {
        let out = tempfile::tempdir().unwrap();
        let mut r = request(&w, "inhouse", out.path());
        r.tenants = tenants;
        r.until = Some(fetch::Until::Seq(until));
        assert!(fetch::run(w.store("inhouse"), &r).await.is_err(), "until {until}");
        assert!(tree(out.path()).is_empty(), "nothing written");
    }
}

#[tokio::test]
async fn fetch_selects_tenants_by_id_or_name_and_refuses_unknown_or_ambiguous_names() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    let c = w.k.add_tenant("gamma");
    let d1 = w.k.add_tenant("twin");
    let d2 = w.k.add_tenant("twin");
    for t in [&a, &b, &c, &d1, &d2] {
        w.k.put_object(t, "x", None);
    }
    w.round(later(60)).await;
    let fetch_sel = async |sel: &[&str]| {
        let out = tempfile::tempdir().unwrap();
        let mut r = request(&w, "inhouse", out.path());
        r.tenants = sel.iter().map(|s| s.to_string()).collect();
        let res = fetch::run(w.store("inhouse"), &r).await;
        (res, out)
    };
    let ids = |out: &tempfile::TempDir| {
        let mut v: Vec<String> = kernel_reader::tenants(out.path()).unwrap().iter().map(|t| t["id"].as_str().unwrap().to_string()).collect();
        v.sort();
        v
    };
    let (res, by_name) = fetch_sel(&["acme"]).await;
    assert!(res.unwrap().ok);
    let (_, by_id) = fetch_sel(&[&a]).await;
    assert_eq!(ids(&by_name), vec![a.clone()]);
    assert_eq!(tree(&by_name.path().join("changes")), tree(&by_id.path().join("changes")));
    let (_, two) = fetch_sel(&["acme", &b]).await;
    let mut want = vec![a.clone(), b.clone()];
    want.sort();
    assert_eq!(ids(&two), want);
    assert!(!two.path().join("changes").join(&c).exists(), "gamma is not fetched");
    for sel in [vec!["nobody"], vec!["twin"], vec!["acme", "nobody"]] {
        let (res, out) = fetch_sel(&sel).await;
        assert!(res.is_err(), "{sel:?}");
        assert!(tree(out.path()).is_empty(), "nothing written for {sel:?}");
    }
    // the id still picks one of the twins
    let (res, one) = fetch_sel(&[&d2]).await;
    assert!(res.unwrap().ok);
    assert_eq!(ids(&one), vec![d2.clone()]);
}

#[tokio::test]
async fn fetch_in_two_phases_equals_one_run_and_resumes() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o1, _) = w.k.put_object(&a, "one", Some(bytes(300, 1)));
    w.k.update_object(&a, &o1, "one b", Some(bytes(310, 2)));
    let (o2, _) = w.k.put_object(&a, "two", Some(bytes(320, 3)));
    w.k.update_object(&a, &o2, "two b", Some(bytes(330, 4)));
    w.k.update_object(&a, &o2, "two c", Some(bytes(340, 5)));
    w.round(later(60)).await;
    let store = w.store("inhouse");

    // contents before rows: refused, nothing written
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Contents;
    assert!(fetch::run(store.clone(), &r).await.is_err());
    assert!(tree(out.path()).is_empty());

    // rows: every row, no content, every content pending
    r.phase = fetch::Phase::Rows;
    let rep = fetch::run(store.clone(), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    assert_eq!(changes_of(out.path(), &a), w.k.lines(&a, 0));
    assert!(blob_files(out.path()).is_empty());
    let cl = contents_lines(out.path());
    assert_eq!(cl.len(), 5);
    assert!(cl.iter().all(|c| c.state == "pending"), "{cl:?}");
    let current: BTreeSet<String> = cl.iter().filter(|c| c.current).map(|c| c.sha256.clone()).collect();
    assert_eq!(current, BTreeSet::from([journal::sha256_hex(&bytes(310, 2)), journal::sha256_hex(&bytes(340, 5))]));
    assert!(fetch::verify_export(out.path(), false).unwrap().is_empty());
    assert!(!fetch::verify_export(out.path(), true).unwrap().is_empty(), "pending is an error with complete");
    assert!(!record(out.path()).phases.complete);
    // the restore's reader takes the rows already
    assert_eq!(kernel_reader::rows(out.path(), &[], None).unwrap()[0].last, w.k.seq(&a));

    // a second rows into the same directory: refused, nothing changed
    let before = tree(out.path());
    assert!(fetch::run(store.clone(), &r).await.is_err());
    assert_eq!(tree(out.path()), before);

    // contents, cut short after two: the current ones come first
    r.phase = fetch::Phase::Contents;
    r.max_contents = Some(2);
    fetch::run(store.clone(), &r).await.unwrap();
    let got: BTreeSet<String> = blob_files(out.path()).iter().map(|p| p.rsplit('/').next().unwrap().to_string()).collect();
    assert_eq!(got, current, "the current contents first");
    assert!(!fetch::verify_export(out.path(), true).unwrap().is_empty());
    // then the others from new to old
    r.max_contents = Some(1);
    fetch::run(store.clone(), &r).await.unwrap();
    assert!(
        kernel_reader::blob_path(out.path(), &journal::sha256_hex(&bytes(330, 4))).unwrap().exists(),
        "the newest of the others next"
    );
    // a download that fails stops nothing; the run after it completes
    *store.fail_gets_matching.lock().unwrap() = Some(("/b/".into(), 1));
    r.max_contents = None;
    let rep = fetch::run(store.clone(), &r).await.unwrap();
    assert!(!rep.chains[0].pending.is_empty());
    let rep = fetch::run(store.clone(), &r).await.unwrap();
    assert!(rep.ok && rep.chains[0].pending.is_empty() && rep.chains[0].complete, "{rep:?}");
    assert!(contents_lines(out.path()).iter().all(|c| c.state == "present"));
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
    assert!(fetch::check_export(out.path(), true).unwrap().warnings.is_empty(), "nothing skipped, no warning");
    let rec = record(out.path());
    assert!(rec.phases.complete && rec.phases.rows.is_some() && rec.phases.contents.is_some());

    // the same as one run of phase all, apart from the export's id
    let one = tempfile::tempdir().unwrap();
    fetch::run(store.clone(), &request(&w, "inhouse", one.path())).await.unwrap();
    let outside_shipper = |d: &std::path::Path| {
        let mut t = tree(d);
        t.retain(|k, _| !k.starts_with("shipper/") && k != "export.json");
        t
    };
    assert_eq!(outside_shipper(out.path()), outside_shipper(one.path()));
    assert_eq!(contents_lines(out.path()), contents_lines(one.path()));
    assert!(!out.path().join("shipper/tmp").exists() || tree(&out.path().join("shipper/tmp")).is_empty());
}

#[tokio::test]
async fn fetch_lists_waived_contents_and_completes_without_them() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    let (_, _) = w.k.put_object(&a, "y", Some(bytes(100, 2)));
    w.k.faults().missing.insert(o.clone());
    w.round(later(60)).await;
    w.k.faults().missing.clear();
    w.k.purge_object(&a, &o);
    w.round(later(120)).await;
    // a state before the purge: the content is named, waived, and lost to the restore
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.until = Some(fetch::Until::Seq(2));
    r.phase = fetch::Phase::Rows;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    // phase contents takes the state of phase rows; it refuses another
    r.phase = fetch::Phase::Contents;
    assert!(fetch::run(w.store("inhouse"), &r).await.is_err());
    r.until = None;
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    assert_eq!(rep.chains[0].waived, vec![o.clone()]);
    let cl = contents_lines(out.path());
    let sha = journal::sha256_hex(&bytes(100, 1));
    assert_eq!(cl.iter().find(|c| c.object == o).map(|c| c.state.as_str()), Some("waived"));
    assert!(kernel_reader::blob_path(out.path(), &sha).is_some_and(|p| !p.exists()));
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
    let t = &kernel_reader::rows(out.path(), &[], None).unwrap()[0];
    assert_eq!(kernel_reader::contents(out.path(), t).1, vec![sha], "the restore reports it missing");
}

#[tokio::test]
async fn fetch_reports_a_set_of_another_target_instance_or_key() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.instance = Some("demo".into());
    assert!(fetch::run(w.store("inhouse"), &r).await.unwrap().ok);
    // the descriptor names another instance
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.instance = Some("elsewhere".into());
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(!rep.ok && !rep.findings.is_empty(), "{rep:?}");
    let written: serde_json::Value = serde_json::from_slice(&std::fs::read(out.path().join("shipper/verify.json")).unwrap()).unwrap();
    assert_eq!(written["ok"], false);
    // read from a store under another target's name
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "other", out.path())).await.unwrap();
    assert!(!rep.ok && rep.findings.iter().any(|f| f.contains("other")), "{rep:?}");
    // a newer head state signed with a key that is not trusted
    let set = w.shipper("inhouse").state.set().unwrap().to_string();
    let src = heads_keys(&mut w, "inhouse");
    let sk = crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap();
    let last = w.store("inhouse").get(src.last().unwrap()).await.unwrap().unwrap();
    let mut body: layout::HeadsBody = serde_json::from_slice(&layout::Signed::open(&last, layout::KIND_HEADS, &[sk.public_hex()]).unwrap()).unwrap();
    body.n += 1;
    body.at += Duration::seconds(1);
    let stranger = crypto::SigningKey::generate();
    let key = layout::set_prefix(&set) + &layout::heads_key(body.at, body.n);
    w.store("inhouse")
        .put(&key, layout::Signed::sign(&stranger, layout::KIND_HEADS, &body).unwrap(), None)
        .await
        .unwrap();
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(!rep.ok && rep.heads_ok && rep.heads_invalid.len() == 1, "{rep:?}");
}

/// The directory as the kernel's restore reads it: two tenants with a content in common, a
/// redaction with a replacement and a purge before the state, a state before the end.
#[tokio::test]
async fn fetch_writes_the_exchange_format_the_restore_reads() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    let (oa, _) = w.k.put_object(&a, "shared", Some(bytes(200, 7)));
    w.k.put_object(&b, "shared", Some(bytes(200, 7)));
    let (gone, _) = w.k.put_object(&a, "gone", Some(bytes(150, 8)));
    let (red, _) = w.k.put_object(&a, "secret", Some(bytes(120, 9)));
    w.k.redact(&a, &red, Some(bytes(60, 10)));
    w.k.purge_object(&a, &gone);
    let state = w.k.seq(&a);
    w.k.update_object(&a, &oa, "after the state", Some(bytes(90, 11)));
    w.round(later(60)).await;

    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.tenants = vec![a.clone(), "beta".into()];
    r.until = Some(fetch::Until::Time(Utc::now() + Duration::days(1)));
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    // exactly these names outside shipper/
    let top: BTreeSet<String> = std::fs::read_dir(out.path()).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    assert_eq!(top, BTreeSet::from(["blobs", "changes", "export.json", "shipper", "tenants.json"].map(String::from)));
    let export: serde_json::Value = serde_json::from_slice(&std::fs::read(out.path().join("export.json")).unwrap()).unwrap();
    assert!(kernel_reader::origin(out.path()).is_ok(), "{export}");
    assert!(DateTime::parse_from_rfc3339(export["createdAt"].as_str().unwrap()).is_ok());
    for f in tree(&out.path().join("changes")).keys() {
        let (t, name) = f.split_once('/').unwrap();
        assert!([a.as_str(), b.as_str()].contains(&t), "{f}");
        let (stem, ext) = name.split_once('.').unwrap();
        assert!(stem.len() == 20 && stem.chars().all(|c| c.is_ascii_digit()) && ext == "ndjson", "{f}");
    }
    for f in blob_files(out.path()) {
        let parts: Vec<&str> = f.split('/').collect();
        assert!(parts.len() == 3 && parts[2].starts_with(&format!("{}{}", parts[0], parts[1])), "{f}");
    }
    // the rows of the newest tenant list
    let served = w.k.tenants_rows();
    for t in kernel_reader::tenants(out.path()).unwrap() {
        assert_eq!(Some(&t), served.iter().find(|s| s["id"] == t["id"]));
    }
    assert_eq!(changes_of(out.path(), &a), w.k.lines(&a, 0), "byte for byte, without the end line");
    // the shared content lies once
    let shared = journal::sha256_hex(&bytes(200, 7));
    assert_eq!(blob_files(out.path()).iter().filter(|f| f.ends_with(&shared)).count(), 1);
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
    assert!(out.path().join("shipper/fetch.json").exists());

    // the restore's reader at an earlier state: every content it loads is there, the replaced
    // one is not asked for
    let out2 = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out2.path());
    r.tenants = vec!["acme".into()];
    r.until = Some(fetch::Until::Seq(state));
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    let t = &kernel_reader::rows(out2.path(), &[], None).unwrap()[0];
    assert_eq!(t.last, state);
    let (loaded, missing) = kernel_reader::contents(out2.path(), t);
    assert!(missing.is_empty(), "{missing:?}");
    assert!(loaded.contains(&journal::sha256_hex(&bytes(60, 10))) && !loaded.contains(&journal::sha256_hex(&bytes(120, 9))));
    // without shipper/ the restore still reads it; without export.json it refuses
    std::fs::remove_dir_all(out2.path().join("shipper")).unwrap();
    assert!(kernel_reader::rows(out2.path(), &[], None).is_ok());
    std::fs::remove_file(out2.path().join("export.json")).unwrap();
    assert_eq!(kernel_reader::rows(out2.path(), &[], None).unwrap_err().id, "restore.export_missing");
}

#[tokio::test]
async fn verify_export_finds_what_the_restore_would_refuse() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..3 {
        w.k.put_object(&a, &format!("x{i}"), Some(bytes(100, i)));
    }
    w.round(later(60)).await;
    let fresh = async || {
        let out = tempfile::tempdir().unwrap();
        fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
        assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
        out
    };
    let file = |out: &tempfile::TempDir| out.path().join("changes").join(&a).join(format!("{:020}.ndjson", 1));
    // a blob whose bytes do not fit its name
    let out = fresh().await;
    let sha = journal::sha256_hex(&bytes(100, 1));
    std::fs::write(kernel_reader::blob_path(out.path(), &sha).unwrap(), bytes(100, 2)).unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
    // a file cut short
    let out = fresh().await;
    let text = std::fs::read(file(&out)).unwrap();
    std::fs::write(file(&out), &text[..text.len() - 5]).unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
    // a line left out in the middle (a gap or a row without its head)
    let out = fresh().await;
    let text = std::fs::read_to_string(file(&out)).unwrap();
    let lines: Vec<&str> = text.lines().collect();
    let head2 = lines.iter().position(|l| l.contains("\"txn\":{") && seq_of_line(l) == 2).unwrap();
    let mut cut = lines.clone();
    cut.remove(head2);
    std::fs::write(file(&out), cut.join("\n") + "\n").unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
    // export.json without a UUID
    let out = fresh().await;
    std::fs::write(out.path().join("export.json"), r#"{"exportId":"x","createdAt":"2026-01-01T00:00:00Z"}"#).unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
    // a tenant whose rows end before the state fetch recorded
    let out = fresh().await;
    let text = std::fs::read_to_string(file(&out)).unwrap();
    let keep: Vec<&str> = text.lines().filter(|l| seq_of_line(l) < 3).collect();
    std::fs::write(file(&out), keep.join("\n") + "\n").unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
    // a tenant in changes/ that tenants.json does not name
    let out = fresh().await;
    std::fs::write(out.path().join("tenants.json"), r#"{"tenants":[]}"#).unwrap();
    assert!(!fetch::verify_export(out.path(), false).unwrap().is_empty());
}

#[tokio::test]
async fn a_replacement_is_fetched_through_the_link_of_its_redaction() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let red = w.k.redact(&a, &o, Some(bytes(50, 9)));
    let txn = w.k.tenant(&a).txns[(red - 1) as usize].id;
    w.round(later(120)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == ch.shipped_seq, "{:?}", ch.contents);
    assert_eq!(w.k.counters().asked.last().unwrap().clone(), (o.clone(), Some(txn)));
}

/// Mode bits of every entry under a directory, the directory included.
fn modes(dir: &std::path::Path) -> Vec<(String, u32, bool)> {
    use std::os::unix::fs::PermissionsExt;
    fn walk(d: &std::path::Path, out: &mut Vec<(String, u32, bool)>) {
        let m = std::fs::metadata(d).unwrap();
        out.push((d.display().to_string(), m.permissions().mode() & 0o777, m.is_dir()));
        if m.is_dir() {
            for e in std::fs::read_dir(d).unwrap().flatten() {
                walk(&e.path(), out);
            }
        }
    }
    let mut out = vec![];
    walk(dir, &mut out);
    out
}

#[tokio::test]
async fn the_export_is_readable_by_its_owner_only() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    let state = w.k.seq(&a);
    w.k.purge_object(&a, &o);
    w.round(later(60)).await;
    let base = tempfile::tempdir().unwrap();
    let out = base.path().join("export");
    let mut r = request(&w, "inhouse", &out);
    r.until = Some(fetch::Until::Seq(state));
    r.phase = fetch::Phase::Rows;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    r.until = None;
    r.phase = fetch::Phase::Contents;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(out.join("shipper/later").exists() && out.join("blobs").exists());
    for (p, mode, dir) in modes(&out) {
        assert_eq!(mode, if dir { 0o700 } else { 0o600 }, "{p}");
    }
}

#[tokio::test]
async fn a_content_row_without_a_proper_hash_is_a_finding() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", None);
    for sha in ["ab", "../../../../etc/passwd", &"A".repeat(64), "ä".repeat(32).as_str()] {
        w.k.txn(
            &a,
            vec![mock::MockRow {
                table: "content".into(),
                op: "opened".into(),
                row: serde_json::json!({"size": 1, "sha256": sha, "objectId": o, "validFrom": 1, "validTo": null}),
                download: false,
            }],
        );
    }
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(!rep.ok, "{rep:?}");
    assert_eq!(rep.chains[0].problems.len(), 4, "{:?}", rep.chains[0].problems);
    assert_eq!(fetch::verify_export(out.path(), false).unwrap().len(), 4);
    assert!(!base_has_outside(out.path()));
}

/// Nothing was written beside the directory (its parent holds only it).
fn base_has_outside(out: &std::path::Path) -> bool {
    std::fs::read_dir(out.parent().unwrap())
        .unwrap()
        .flatten()
        .any(|e| e.path() != out && e.file_name().to_string_lossy().contains("passwd"))
}

#[tokio::test]
async fn tenant_ids_become_canonical_paths_or_are_refused() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let upper = w.k.add_tenant_with_id("ABCDEF01-2345-4678-9ABC-DEF012345678", "upper");
    let bad = w.k.add_tenant_with_id("abc-def", "bad");
    w.k.put_object(&upper, "x", None);
    w.k.put_object(&bad, "x", None);
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(!rep.ok, "the tenant whose id is no UUID is refused: {rep:?}");
    let dirs: BTreeSet<String> = std::fs::read_dir(out.path().join("changes"))
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    assert_eq!(dirs, BTreeSet::from([upper.to_lowercase()]));
    assert!(rep.chains.iter().any(|c| c.tenant.as_deref() == Some(bad.as_str()) && !c.problems.is_empty()));
    // verify-export finds a directory that is not a canonical id
    std::fs::rename(out.path().join("changes").join(upper.to_lowercase()), out.path().join("changes").join(&upper)).unwrap();
    assert!(fetch::verify_export(out.path(), false).unwrap().iter().any(|p| p.contains(&upper)));
}

#[tokio::test]
async fn a_second_writer_on_the_directory_is_refused() {
    use std::io::Write;
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Rows;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    // another run holds the directory
    let held = std::fs::OpenOptions::new().write(true).open(out.path().join("shipper/lock")).unwrap();
    held.try_lock().unwrap();
    r.phase = fetch::Phase::Contents;
    let before = tree(out.path());
    assert!(fetch::run(w.store("inhouse"), &r).await.is_err());
    assert_eq!(tree(out.path()), before, "nothing changed");
    drop(held);
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok && rep.chains[0].complete, "{rep:?}");
    // temporary files of a run carry their own names: a leftover of another is not taken
    let tmp = out.path().join("shipper/tmp");
    if tmp.exists() {
        assert!(tree(&tmp).is_empty());
    }
    let _ = std::io::sink().write(b"");
}

#[tokio::test]
async fn the_report_counts_and_names_a_few_examples() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    for i in 0..30u8 {
        w.k.put_object(&a, "x", Some(bytes(10, i)));
    }
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Rows;
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert_eq!(rep.chains[0].pending_count, 30);
    assert!(!rep.chains[0].pending.is_empty() && rep.chains[0].pending.len() <= 20, "{}", rep.chains[0].pending.len());
    assert_eq!(contents_lines(out.path()).len(), 30, "every content in contents.ndjson");
}

#[tokio::test]
async fn contents_replaced_or_purged_before_the_state_are_skipped() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (red, _) = w.k.put_object(&a, "secret", Some(bytes(120, 1)));
    let (gone, _) = w.k.put_object(&a, "gone", Some(bytes(130, 2)));
    let (keep, _) = w.k.put_object(&a, "keep", Some(bytes(140, 3)));
    // the old contents reach the target before the redaction and the purge
    w.round(later(60)).await;
    let redaction = w.k.redact(&a, &red, Some(bytes(60, 4)));
    w.k.purge_object(&a, &gone);
    w.round(later(120)).await;
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    let cl = contents_lines(out.path());
    let of = |o: &str, sha: &str| cl.iter().find(|c| c.object == o && c.sha256 == sha).cloned().unwrap();
    let old = of(&red, &journal::sha256_hex(&bytes(120, 1)));
    assert_eq!((old.state.as_str(), old.reason.as_deref()), ("skipped", Some("replaced")));
    let purged = of(&gone, &journal::sha256_hex(&bytes(130, 2)));
    assert_eq!((purged.state.as_str(), purged.reason.as_deref()), ("skipped", Some("purged")));
    assert_eq!(of(&red, &journal::sha256_hex(&bytes(60, 4))).state, "present");
    assert_eq!(of(&keep, &journal::sha256_hex(&bytes(140, 3))).state, "present");
    let files = blob_files(out.path());
    assert_eq!(files.len(), 2, "only what the restore loads: {files:?}");
    assert_eq!(rep.chains[0].skipped_count, 2);
    let check = fetch::check_export(out.path(), true).unwrap();
    assert!(check.problems.is_empty(), "{:?}", check.problems);
    // whole, but a restore cut below the state of the export would lack the skipped ones
    assert_eq!(check.warnings.len(), 1, "{:?}", check.warnings);
    let t = &kernel_reader::rows(out.path(), &[], None).unwrap()[0];
    assert!(kernel_reader::contents(out.path(), t).1.is_empty());
    let early = &kernel_reader::rows(out.path(), &[], Some(redaction - 1)).unwrap()[0];
    let missing: BTreeSet<String> = kernel_reader::contents(out.path(), early).1.into_iter().collect();
    assert_eq!(missing, BTreeSet::from([journal::sha256_hex(&bytes(120, 1)), journal::sha256_hex(&bytes(130, 2))]));
    // fetched with that state, the directory holds them
    let out2 = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out2.path());
    r.until = Some(fetch::Until::Seq(redaction - 1));
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    let t = &kernel_reader::rows(out2.path(), &[], None).unwrap()[0];
    assert!(kernel_reader::contents(out2.path(), t).1.is_empty());
    assert!(fetch::check_export(out2.path(), true).unwrap().warnings.is_empty());
}

#[tokio::test]
async fn a_redaction_without_new_content_keeps_the_content_current() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.k.redact(&a, &o, None);
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Rows;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    let cl = contents_lines(out.path());
    assert_eq!(cl.len(), 1);
    assert!(cl[0].current && cl[0].state == "pending", "{cl:?}");
}

#[tokio::test]
async fn tenants_left_out_are_reported_and_failed_chains_leave_nothing() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let t = Utc::now() + Duration::days(2);
    w.k.set_clock(Some(t + Duration::hours(1)));
    let b = w.k.add_tenant("beta");
    w.k.put_object(&b, "y", None);
    w.k.set_clock(None);
    let c = w.k.add_tenant("gamma");
    w.k.put_object(&c, "z", None);
    w.round(later(120)).await;
    // beta begins after the time: left out, and named it makes the export not ok
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.until = Some(fetch::Until::Time(t));
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    assert!(rep.left_out.iter().any(|l| l.tenant == b && !l.named), "{:?}", rep.left_out);
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.tenants = vec!["beta".into()];
    r.until = Some(fetch::Until::Time(t));
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(!rep.ok && rep.left_out.iter().any(|l| l.tenant == b && l.named), "{rep:?}");
    // a chain that fails after its first segment leaves no rows behind
    w.k.put_object(&a, "x2", None);
    w.round(later(240)).await;
    let out = tempfile::tempdir().unwrap();
    let first = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(out.path().join("changes").join(&c).exists());
    let p = first.chains.iter().find(|x| x.tenant.as_deref() == Some(a.as_str())).unwrap().pseudonym.clone();
    let last_seg = w.store("inhouse").keys().into_iter().filter(|k| k.contains(&format!("/c/{p}/s/"))).max().unwrap();
    w.store("inhouse").tamper(&last_seg, |d| {
        let i = d.len() / 2;
        d[i] ^= 1;
    });
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(!rep.ok);
    let names: Vec<String> = std::fs::read_dir(out.path().join("changes"))
        .map(|r| r.map(|e| e.unwrap().file_name().into_string().unwrap()).collect())
        .unwrap_or_default();
    assert!(!names.iter().any(|n| n.contains(&a)), "{names:?}");
    assert!(!out.path().join("shipper/later").join(format!("{a}.ndjson")).exists());
}

#[tokio::test]
async fn leftovers_of_runs_cut_short_are_removed_under_the_lock() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", Some(bytes(100, 1)));
    let (o, _) = w.k.put_object(&a, "y", None);
    w.k.purge_object(&a, &o);
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Rows;
    fetch::run(w.store("inhouse"), &r).await.unwrap();
    let left = [
        "shipper/tmp/.0123.99-aa.part",
        "shipper/.contents.ndjson.99-aa.part",
        "shipper/later/.x.99-aa.part",
        "changes/.0123.99-aa.part/00000000000000000001.ndjson",
        ".tenants.json.tmp",
    ];
    for f in left {
        let p = out.path().join(f);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        std::fs::write(&p, b"left behind").unwrap();
    }
    r.phase = fetch::Phase::Contents;
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.ok, "{rep:?}");
    for f in left {
        assert!(!out.path().join(f).exists(), "{f}");
    }
    assert!(!out.path().join("changes/.0123.99-aa.part").exists());
    assert!(fetch::verify_export(out.path(), true).unwrap().is_empty());
}

#[tokio::test]
async fn problems_are_counted_and_a_few_kept() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", None);
    for i in 0..25 {
        w.k.txn(
            &a,
            vec![mock::MockRow {
                table: "content".into(),
                op: "opened".into(),
                row: serde_json::json!({"size": 1, "sha256": format!("bad{i}"), "objectId": o, "validFrom": 1, "validTo": null}),
                download: false,
            }],
        );
    }
    w.round(later(60)).await;
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    let c = &rep.chains[0];
    assert!(!rep.ok);
    assert_eq!((c.problem_count, c.problems.len()), (25, fetch::EXAMPLES), "{c:?}");
}

/// A redaction of attributes leaves the content in the kernel: the backup must hold it, also when
/// both are read at once (a first run, every new set).
#[tokio::test]
async fn a_redaction_without_new_content_does_not_waive_the_content() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "secret title", Some(bytes(100, 1)));
    w.k.redact(&a, &o, None);
    w.round(later(60)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.waived.is_empty() && ch.redacted == 1);
    assert_eq!(w.blob_keys("inhouse").len(), 1, "the content is on the target");
    // the same in a new set
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    for i in 0..4 {
        w.round(later(120 + i * 60)).await;
    }
    assert_ne!(w.shipper("inhouse").state.set().unwrap(), old);
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(rep.ok && rep.chains[0].complete, "{rep:?}");
    assert_eq!(contents_lines(out.path()).iter().map(|c| c.state.as_str()).collect::<Vec<_>>(), vec!["present"]);
}

/// The manifest of a content is stored but its confirmation is lost: the next segment follows it.
#[tokio::test]
async fn an_unconfirmed_late_manifest_does_not_fork_the_chain() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", Some(bytes(100, 1)));
    *w.store("inhouse").fail_heads_matching.lock().unwrap() = Some(("-00000001.json".into(), 1));
    w.round(later(60)).await;
    assert!(w.has_alert("inhouse", "backup.ship_error"), "{:?}", w.alerts("inhouse"));
    assert_eq!(w.manifests("inhouse").len(), 2, "the late manifest is on the target");
    w.k.put_object(&a, "y", Some(bytes(100, 2)));
    for i in 0..3 {
        w.round(later(120 + i * 60)).await;
    }
    assert!(w.alerts("inhouse").is_empty(), "{:?}", w.alerts("inhouse"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(rep.ok && rep.chains[0].complete, "{rep:?}");
}

/// While a new set is built, the old one is the current one: `fetch` reads it, and it cannot be
/// retired, not even without the drone's state.
#[tokio::test]
async fn a_set_being_built_does_not_replace_the_running_one() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    // the content does not come again: the new set cannot catch up
    w.k.faults().missing.insert(o);
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    for i in 0..3 {
        w.round(later(120 + i * 60)).await;
        assert!(w.shipper("inhouse").next.is_some());
        let current = fetch::newest_set(w.store("inhouse"), &trusted, later(400)).await.unwrap();
        assert_eq!(current.as_deref(), Some(old.as_str()), "round {i}");
    }
    let none = state::TargetState::default();
    let r = i3cm_shipper::sets::retire_replaced(w.store("inhouse"), &old, &trusted, &none, later(400)).await;
    assert!(r.is_err(), "{r:?}");
    // the new one caught up: it is the current one
    w.k.faults().missing.clear();
    for i in 0..3 {
        w.round(later(500 + i * 60)).await;
    }
    let new = w.shipper("inhouse").state.set().unwrap().to_string();
    assert_ne!(new, old);
    let current = fetch::newest_set(w.store("inhouse"), &trusted, later(900)).await.unwrap();
    assert_eq!(current.as_deref(), Some(new.as_str()));
}

/// A waiver names bytes, not objects: another object with the same bytes keeps its content.
#[tokio::test]
async fn a_waiver_read_back_leaves_the_same_bytes_of_another_object_pending() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (one, _) = w.k.put_object(&a, "one", Some(bytes(100, 1)));
    let (two, _) = w.k.put_object(&a, "two", Some(bytes(100, 1)));
    w.k.faults().missing.insert(one.clone());
    w.k.faults().missing.insert(two);
    w.round(later(60)).await;
    let state = w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")));
    let before = std::fs::read(&state).unwrap();
    w.k.purge_object(&a, &one);
    w.round(later(120)).await;
    // a crash before the state was saved
    w.drone = None;
    std::fs::write(&state, before).unwrap();
    w.k.faults().missing.clear();
    w.start();
    w.round(later(180)).await;
    w.round(later(240)).await;
    assert_eq!(w.blob_keys("inhouse").len(), 1, "{:?}", w.chain("inhouse", &a));
}

#[tokio::test]
async fn a_tenant_without_a_chain_in_the_head_state_is_named_by_fetch() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    w.k.put_object(&a, "x", None);
    w.k.put_object(&b, "y", None);
    w.round(later(60)).await;
    // the tenant list stays, a head state without beta's chain follows (the kernel is away)
    let live = w.shipper("inhouse").cur.as_mut().unwrap();
    live.st.chains.remove(&b);
    live.st.written = true;
    w.k.faults().down = true;
    assert!(w.round(later(120)).await[0].heads);
    let out = tempfile::tempdir().unwrap();
    let mut r = request(&w, "inhouse", out.path());
    r.phase = fetch::Phase::Rows;
    let rep = fetch::run(w.store("inhouse"), &r).await.unwrap();
    assert!(rep.left_out.iter().any(|l| l.tenant == b && !l.named), "{rep:?}");
    assert!(!rep.left_out.iter().any(|l| l.tenant == a));
}

/// A record whose retention cannot be read is reported and seen again within a day.
#[tokio::test]
async fn a_failed_look_at_the_retention_is_an_alert() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.lock.days = 8).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    let base = later(60);
    w.round(base).await;
    *w.store("inhouse").fail_heads_matching.lock().unwrap() = Some(("/s/".into(), 1));
    w.round(base + Duration::days(5)).await;
    assert!(w.has_alert("inhouse", "backup.retention_error"), "{:?}", w.alerts("inhouse"));
    w.round(base + Duration::days(6) + Duration::minutes(1)).await;
    assert!(!w.has_alert("inhouse", "backup.retention_error"), "{:?}", w.alerts("inhouse"));
    for (k, until) in w.store("inhouse").retention() {
        if k.contains("/s/") {
            assert!(until.unwrap() > base + Duration::days(13), "{k}");
        }
    }
}

/// A late manifest is stored but not confirmed while the chain has collected entries, and the
/// tenant is not in the next list: the segment is written after a look at the target.
#[tokio::test]
async fn collected_entries_follow_an_unconfirmed_late_manifest() {
    let mut w = World::new(&["inhouse"], true, |c| {
        c.targets[0].policy.flush.on = Some(config::FlushOn::Time);
        c.targets[0].policy.flush.max_age = Some(std::time::Duration::from_secs(1800));
    })
    .await;
    let a = w.k.add_tenant("acme");
    let b = w.k.add_tenant("beta");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.k.put_object(&b, "b", None);
    w.k.faults().missing.insert(o);
    let base = later(60);
    w.round(base).await;
    w.round(base + Duration::hours(2)).await;
    assert_eq!(w.chain("inhouse", &a).contents.len(), 1, "shipped, its content is missing");
    // new entries wait for the flush while the content comes late
    w.k.faults().missing.clear();
    w.k.set_clock(Some(base + Duration::hours(3)));
    w.k.put_object(&a, "y", None);
    w.k.set_clock(None);
    *w.store("inhouse").fail_heads_matching.lock().unwrap() = Some(("-00000001.json".into(), 1));
    w.round(base + Duration::hours(3) + Duration::minutes(1)).await;
    assert!(w.has_alert("inhouse", "backup.ship_error"), "{:?}", w.alerts("inhouse"));
    assert!(w.chain("inhouse", &a).shipped_seq < w.k.seq(&a), "y is collected, not written");
    w.k.set_scope(&a, false);
    w.round(base + Duration::hours(4)).await;
    w.k.set_scope(&a, true);
    w.k.put_object(&a, "z", None);
    w.round(base + Duration::hours(6)).await;
    w.round(base + Duration::hours(8)).await;
    assert!(w.alerts("inhouse").is_empty(), "{:?}", w.alerts("inhouse"));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

/// The state is lost while a new set is built: both sets go on, and the switch still happens.
#[tokio::test]
async fn a_state_lost_during_the_overlap_keeps_both_sets() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.k.faults().missing.insert(o);
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    w.round(later(120)).await;
    w.round(later(180)).await;
    let new = w.shipper("inhouse").next.as_ref().unwrap().st.set.clone();
    w.drone = None;
    std::fs::remove_file(w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")))).unwrap();
    w.start();
    w.round(later(240)).await;
    let s = w.shipper("inhouse");
    assert_eq!(s.cur.as_ref().unwrap().st.set, old);
    assert_eq!(s.next.as_ref().unwrap().st.set, new);
    let trusted = vec![crypto::SigningKey::read(&w.cfg.signing_key_file).unwrap().public_hex()];
    assert_eq!(fetch::newest_set(w.store("inhouse"), &trusted, later(400)).await.unwrap(), Some(old.clone()));
    w.k.faults().missing.clear();
    for i in 0..3 {
        w.round(later(500 + i * 60)).await;
    }
    assert_eq!(w.shipper("inhouse").state.set().unwrap(), new);
    assert_eq!(fetch::newest_set(w.store("inhouse"), &trusted, later(900)).await.unwrap(), Some(new));
    assert_eq!(w.fetched("inhouse", &a).await, w.k.lines(&a, 0));
}

/// A failure on an early page of the pass counts to its end and brings the next one forward.
#[tokio::test]
async fn a_retention_failure_on_an_early_page_is_not_forgotten() {
    let mut w = World::new(&["inhouse"], false, |c| c.targets[0].policy.lock.days = 8).await;
    let a = w.k.add_tenant("acme");
    for i in 0..1100u32 {
        w.k.put_object(&a, "x", Some(i.to_be_bytes().to_vec()));
    }
    let base = later(60);
    w.round(base).await;
    w.round(base + Duration::minutes(1)).await;
    assert_eq!(w.blob_keys("inhouse").len(), 1100);
    let t = base + Duration::days(5);
    *w.store("inhouse").fail_heads_matching.lock().unwrap() = Some(("/b/".into(), 1));
    for i in 0..4 {
        w.round(t + Duration::minutes(i)).await;
    }
    assert!(w.has_alert("inhouse", "backup.retention_error"), "{:?}", w.alerts("inhouse"));
    for i in 0..4 {
        w.round(t + Duration::days(1) + Duration::minutes(10 + i)).await;
    }
    assert!(!w.has_alert("inhouse", "backup.retention_error"), "{:?}", w.alerts("inhouse"));
    for (k, until) in w.store("inhouse").retention() {
        if k.contains("/b/") {
            assert!(until.unwrap() > base + Duration::days(12), "{k}");
        }
    }
}

/// `replicate` during the overlap: a set its drone builds beside the running one is no second drone.
#[tokio::test]
async fn a_set_built_beside_the_running_one_is_no_second_drone() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    w.k.faults().missing.insert(o);
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 0);
    for i in 0..3 {
        w.round(later(120 + i * 60)).await;
        assert!(w.shipper("inhouse").next.is_some());
        rp.round(later(130 + i * 60)).await.unwrap();
        assert!(!rp.state.alerts.values().any(|x| x.id == "backup.set_invalid"), "{:?}", rp.state.alerts);
    }
    w.k.faults().missing.clear();
    for i in 0..3 {
        w.round(later(500 + i * 60)).await;
        rp.round(later(510 + i * 60)).await.unwrap();
        assert!(!rp.state.alerts.values().any(|x| x.id == "backup.set_invalid"), "{:?}", rp.state.alerts);
    }
    assert!(w.shipper("inhouse").next.is_none());
}

/// The old set's head state fails when the new one begins, and the drone restarts: it is written
/// at once, not after `heads_interval`.
#[tokio::test]
async fn the_running_set_gets_its_head_state_after_a_crash_at_the_start_of_the_new_one() {
    let mut w = World::new(&["inhouse"], true, |c| c.heads_interval = std::time::Duration::from_secs(3600)).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.k.faults().missing.insert(o);
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    *w.store("inhouse").fail_puts_matching.lock().unwrap() = Some((format!("{old}/heads/"), 1));
    w.round(later(120)).await;
    w.start();
    w.round(later(125)).await;
    let s = w.shipper("inhouse");
    let began = s.next.as_ref().unwrap().st.created_at;
    assert!(s.cur.as_ref().unwrap().st.heads_at.unwrap() >= began);
    assert_eq!(fetch::newest_set(w.store("inhouse"), &trusted_of(&w), later(130)).await.unwrap(), Some(old));
}

/// A tenant whose source was rolled back below the snapshot point: sealed, but not called complete.
#[tokio::test]
async fn a_snapshot_with_a_chain_at_rest_is_not_called_complete() {
    let mut w = World::new(&["inhouse"], true, |c| {
        c.mode = config::Mode::Snapshot;
        c.max_rows = 5;
    })
    .await;
    let a = w.k.add_tenant("acme");
    for i in 0..12 {
        w.k.put_object(&a, &format!("x{i}"), None);
    }
    w.round(later(60)).await;
    assert!(w.chain("inhouse", &a).shipped_seq > 0);
    w.k.truncate(&a, 0);
    for i in 0..5 {
        w.round(later(120 + i * 60)).await;
    }
    assert!(w.shipper("inhouse").cur.as_ref().unwrap().st.sealed);
    assert!(w.has_alert("inhouse", "backup.snapshot_incomplete"), "it stands, rounds after the seal");
    let log = w.shipper("inhouse").alerter.log.lock().unwrap().clone();
    let has = |id: &str| log.iter().any(|x| x["alert"]["id"] == id);
    assert!(has("backup.snapshot_incomplete") && !has("backup.snapshot_complete"), "{log:?}");
}

/// Two objects with the same bytes, one purged before they came: the other one's content waits,
/// it is not waived.
#[tokio::test]
async fn bytes_another_object_waits_for_are_not_waived() {
    let mut w = World::new(&["inhouse"], true, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (one, _) = w.k.put_object(&a, "one", Some(bytes(100, 1)));
    let (two, _) = w.k.put_object(&a, "two", Some(bytes(100, 1)));
    w.k.faults().missing.insert(one.clone());
    w.k.faults().missing.insert(two.clone());
    w.round(later(60)).await;
    w.k.purge_object(&a, &one);
    w.round(later(120)).await;
    let out = tempfile::tempdir().unwrap();
    let rep = fetch::run(w.store("inhouse"), &request(&w, "inhouse", out.path())).await.unwrap();
    assert!(!rep.chains[0].complete, "{rep:?}");
    let states: Vec<String> = contents_lines(out.path()).iter().map(|c| c.state.clone()).collect();
    assert!(states.iter().any(|s| s == "pending") && !states.iter().any(|s| s == "waived"), "{states:?}");
    // purged as well: now nothing waits for them
    w.k.purge_object(&a, &two);
    w.round(later(180)).await;
    let ch = w.chain("inhouse", &a);
    assert!(ch.contents.is_empty() && ch.complete_seq() == ch.shipped_seq);
}

/// A row neither set can read does not hold up the new one.
#[tokio::test]
async fn a_row_no_set_can_read_does_not_block_the_new_set() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.txn(
        &a,
        vec![mock::MockRow {
            table: "content".into(),
            op: "opened".into(),
            row: serde_json::json!({"objectId": "0b8f", "size": 10, "validFrom": 1}),
            download: true,
        }],
    );
    w.k.put_object(&a, "y", None);
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    for i in 0..4 {
        w.round(later(120 + i * 60)).await;
    }
    assert_ne!(w.shipper("inhouse").state.set().unwrap(), old);
}

#[test]
fn a_line_like_the_head_of_an_entry_is_refused() {
    assert!(source::parse_line(r#"{"v":3,"seq":4,"table":"content","op":"opened"}"#).is_err());
    assert!(source::parse_line(r#"{"seq":4,"table":"content","op":"opened"}"#).is_ok());
}

#[test]
fn a_standing_retention_error_does_not_lengthen_the_pause() {
    let poll = std::time::Duration::from_secs(5);
    let rep = |e: &str| ship::RoundReport {
        read: true,
        errors: vec![e.into()],
        ..Default::default()
    };
    let mut stalled = 0;
    for _ in 0..4 {
        assert_eq!(ship::next_pause(&[rep("backup.retention_error: x")], poll, &mut stalled), poll);
    }
    for _ in 0..4 {
        ship::next_pause(&[rep("backup.ship_error: x")], poll, &mut stalled);
    }
    assert!(ship::next_pause(&[rep("backup.ship_error: x")], poll, &mut stalled) > poll);
}

/// Only the new set lacks a row: it does not take over by itself, `new-set --force` lets it.
#[tokio::test]
async fn a_new_set_that_lacks_a_row_takes_over_only_when_forced() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    w.k.put_object(&a, "x", None);
    w.round(later(60)).await;
    let old = w.shipper("inhouse").state.set().unwrap().to_string();
    w.d().plan_new_set("inhouse", false, later(70)).await.unwrap();
    let next = w.shipper("inhouse").next.as_mut().unwrap();
    let mut ch = state::ChainState::new(next.key.pseudonym(&keys::chain_of(&a)));
    ch.unreadable.insert(1, "a row".into());
    next.st.chains.insert(a.clone(), ch);
    for i in 0..4 {
        w.round(later(120 + i * 60)).await;
    }
    let ch = w.shipper("inhouse").next.as_ref().unwrap().st.chains[&a].clone();
    assert_eq!(ch.shipped_seq, w.k.seq(&a), "it caught up otherwise");
    assert_eq!(w.shipper("inhouse").state.set().unwrap(), old);
    assert!(w.d().plan_new_set("inhouse", false, later(400)).await.is_err());
    w.d().plan_new_set("inhouse", true, later(400)).await.unwrap();
    w.round(later(420)).await;
    assert_ne!(w.shipper("inhouse").state.set().unwrap(), old);
}

/// A copied volume: two drones with one key and state each build a new set beside the same old one.
#[tokio::test]
async fn two_sets_built_beside_the_same_one_are_two_drones() {
    let mut w = World::new(&["inhouse"], false, |_| {}).await;
    let a = w.k.add_tenant("acme");
    let (o, _) = w.k.put_object(&a, "x", Some(bytes(100, 1)));
    w.round(later(60)).await;
    w.k.faults().missing.insert(o);
    let state = w.dir.path().join("state").join(format!("t-{}.json", keys::target_hash("inhouse")));
    let before = std::fs::read(&state).unwrap();
    w.cfg.targets[0].policy.set.generation = 1;
    w.start();
    w.round(later(120)).await;
    // the other drone, from the state both had
    w.drone = None;
    std::fs::write(&state, before).unwrap();
    w.start();
    w.round(later(130)).await;
    assert_eq!(sets_on(&w, "inhouse").await.len(), 3);
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 0);
    rp.round(later(140)).await.unwrap();
    assert!(rp.state.alerts.values().any(|x| x.id == "backup.set_invalid"), "{:?}", rp.state.alerts);
    // without a head state the other one is only a descriptor left behind, no drone
    let own = w.shipper("inhouse").state.set().unwrap().to_string();
    let next = w.shipper("inhouse").next.as_ref().unwrap().st.set.clone();
    let store = w.store("inhouse");
    let other = sets_on(&w, "inhouse").await.into_iter().find(|s| *s != own && *s != next).unwrap();
    store.expire_all();
    for k in store.keys().iter().filter(|k| k.starts_with(&format!("sets/{other}/heads/"))) {
        store.delete(k).await.unwrap();
    }
    let (mut rp, _) = replicator(&w, "inhouse", Arc::new(MemStore::new(true)), 0);
    rp.round(later(150)).await.unwrap();
    assert!(!rp.state.alerts.values().any(|x| x.id == "backup.set_invalid"), "{:?}", rp.state.alerts);
}
