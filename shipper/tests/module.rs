//! Flow tests of the drone with the module `backup`: targets and holders from objects, the records
//! of runs, tasks on targets that need a person. The kernel is the stand-in served over HTTP, with
//! its object API for the operator tenant; the targets are in memory.

use chrono::{DateTime, Duration, Utc};
use i3cm_shipper::config::Target;
use i3cm_shipper::deploy::{self, KernelConfig, Layout, Runner};
use i3cm_shipper::mock::{self, MockKernel};
use i3cm_shipper::source::HttpSource;
use i3cm_shipper::store::{MemStore, ObjectStore, S3Keys};
use i3cm_shipper::tasks::Done;
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const TOKEN: &str = "drone-token-1";

struct Dep {
    dir: tempfile::TempDir,
    layout: Layout,
    k: Arc<MockKernel>,
    base: String,
    stores: Arc<Mutex<BTreeMap<String, Arc<MemStore>>>>,
    r: Option<Runner>,
    ops: String,
    acme: String,
    t0: DateTime<Utc>,
}

fn creds(targets: &[&str]) -> String {
    let m: serde_json::Map<String, Value> = targets
        .iter()
        .map(|t| (t.to_string(), json!({"access_key": format!("AK-{t}"), "secret_key": format!("SK-{t}")})))
        .collect();
    Value::Object(m).to_string()
}

fn recipient() -> String {
    age::x25519::Identity::generate().to_public().to_string()
}

impl Dep {
    /// A deployment with the module installed in the operator tenant `ops`, a tenant `acme`, and
    /// keys for `keys`; the settings hold `settings`.
    async fn new(keys: &[&str], settings: Value) -> Dep {
        let dir = tempfile::tempdir().unwrap();
        let layout = Layout {
            data_dir: dir.path().join("data"),
            secrets_dir: dir.path().join("secrets"),
        };
        std::fs::create_dir_all(&layout.data_dir).unwrap();
        std::fs::create_dir_all(&layout.secrets_dir).unwrap();
        std::fs::write(dir.path().join("token"), TOKEN).unwrap();
        std::fs::write(layout.secret("s3-credentials"), creds(keys)).unwrap();
        std::fs::write(layout.secret("ca-bundle"), "").unwrap();
        std::fs::write(layout.secret("webhook"), "").unwrap();
        let k = MockKernel::new(TOKEN);
        k.set_drone("backup-1", settings);
        let ops = k.add_tenant("ops");
        let acme = k.add_tenant("acme");
        k.put_object(&acme, "a1", None);
        let base = mock::serve(k.clone(), "127.0.0.1:0").await.unwrap();
        let mut d = Dep {
            dir,
            layout,
            k,
            base,
            stores: Arc::default(),
            r: None,
            ops,
            acme,
            t0: Utc::now(),
        };
        d.start();
        d
    }

    fn start(&mut self) {
        self.r = None;
        let source = Arc::new(
            HttpSource::new(&self.base, &self.dir.path().join("token"), true)
                .unwrap()
                .with_reread(std::time::Duration::ZERO),
        );
        let configs = Box::new(KernelConfig::new(source.clone(), self.layout.clone()));
        let stores = self.stores.clone();
        let factory: deploy::Stores = Box::new(move |t: &Target, _keys: &S3Keys, _ca: Option<&[u8]>| {
            let s = stores.lock().unwrap().entry(t.name.clone()).or_insert_with(|| Arc::new(MemStore::new(true))).clone();
            Ok(s as Arc<dyn ObjectStore>)
        });
        self.r = Some(Runner::new(self.layout.clone(), source, configs, factory).unwrap());
    }

    fn r(&mut self) -> &mut Runner {
        self.r.as_mut().unwrap()
    }

    /// A tick `s` seconds after the start (a minute after the kernel's transactions, so that the
    /// collected entries go at once); the configuration is read again first.
    async fn at(&mut self, s: i64) {
        let now = self.t0 + Duration::seconds(60 + s);
        self.r().reload_config();
        self.r().tick(now).await.unwrap();
    }

    fn targets(&mut self) -> Vec<String> {
        self.r()
            .drone
            .as_ref()
            .map(|d| d.shippers.iter().map(|s| s.name().to_string()).collect())
            .unwrap_or_default()
    }

    fn runs(&self) -> Vec<Value> {
        let mut r: Vec<Value> = self
            .k
            .objects_of("backup:Run")
            .into_iter()
            .map(|(id, mut a)| {
                a["_id"] = json!(id);
                a
            })
            .collect();
        r.sort_by(|a, b| a["at"].as_str().cmp(&b["at"].as_str()));
        r
    }

    fn runs_of(&self, target: &str) -> Vec<Value> {
        self.runs().into_iter().filter(|r| r["target"] == target).collect()
    }

    fn secret(&self, name: &str, v: impl AsRef<[u8]>) {
        std::fs::write(self.layout.secret(name), v).unwrap();
    }

    fn holder(&self) -> String {
        self.k.create_object(json!({"backup:Holder": {"name": "h1", "recipient": recipient()}}))
    }

    /// A target object: its id.
    fn target(&self, name: &str, extra: Value, holder: Option<&str>) -> String {
        let mut a = json!({"name": name, "scope": "instance", "endpoint": "https://s3.example.org", "bucket": name});
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            a[k] = v;
        }
        let id = self.k.create_object(json!({"backup:Target": a}));
        if let Some(h) = holder {
            self.k.link(&id, "holders", h);
        }
        id
    }

    fn task(&self, id: &str) -> Option<Value> {
        self.k.object(id).and_then(|o| o.parts.get("tasks:Task").cloned())
    }
}

fn settings(extra: Value) -> Value {
    let mut s = json!({"instance": "demo", "heads_interval": "1s"});
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        s[k] = v;
    }
    s
}

#[tokio::test]
async fn targets_come_from_objects_and_the_settings_targets_are_ignored() {
    let old = json!([{"name": "old", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "old"}}]);
    let mut d = Dep::new(&["old", "inhouse", "plain"], settings(json!({"target": old}))).await;
    // without the module the settings rule
    d.at(0).await;
    assert_eq!(d.targets(), vec!["old"]);
    assert!(d.runs().is_empty(), "no records without the module");
    // the module comes: its objects rule
    d.k.install_module(&d.ops);
    let h = d.holder();
    d.target("inhouse", json!({"prefix": "erp/"}), Some(&h));
    d.target(
        "plain",
        json!({"plaintext": true, "virtualHost": true, "policy": "{\"lock\": {\"days\": 30}, \"flush\": {\"max_age\": \"20s\"}}"}),
        None,
    );
    d.at(60).await;
    let mut names = d.targets();
    names.sort();
    assert_eq!(names, vec!["inhouse", "plain"]);
    let cfg = d.r().config.clone().unwrap();
    let inhouse = cfg.target("inhouse").unwrap();
    assert!(inhouse.encrypt && inhouse.s3.path_style && inhouse.holders.len() == 1 && inhouse.s3.prefix == "erp/");
    let plain = cfg.target("plain").unwrap();
    assert!(!plain.encrypt && !plain.s3.path_style);
    assert_eq!(plain.policy.flush.max_age().as_secs(), 20);
    assert_eq!(plain.policy.flush.max_bytes(), 8 << 20, "the profile fills what the object leaves out");
    let m = d.r().module.clone().unwrap();
    assert!(m.hints.iter().any(|h| h.contains("ignored (old)")), "{:?}", m.hints);
    // both ship acme
    let acme = d.acme.clone();
    for _ in 0..3 {
        d.at(120).await;
    }
    let shipped = |d: &mut Dep, t: &str| d.r().drone.as_mut().unwrap().shipper(t).unwrap().cur.as_ref().unwrap().st.chains[&acme].shipped_seq;
    assert_eq!(shipped(&mut d, "inhouse"), d.k.seq(&acme));
    assert_eq!(shipped(&mut d, "plain"), d.k.seq(&acme));
    // a holder added later reaches the configuration
    let h2 = d.holder();
    let t = d.k.objects_of("backup:Target").into_iter().find(|(_, a)| a["name"] == "inhouse").unwrap().0;
    d.k.link(&t, "holders", &h2);
    d.at(180).await;
    assert_eq!(d.r().config.as_ref().unwrap().target("inhouse").unwrap().holders.len(), 2);
}

#[tokio::test]
async fn an_invalid_object_stops_only_its_own_target() {
    let mut d = Dep::new(&["inhouse", "bad", "t4", "t5", "t6", "t7"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let h = d.holder();
    d.target("inhouse", json!({}), Some(&h));
    let bad = d.target("bad", json!({"endpoint": "http://s3.example.org"}), Some(&h));
    let nohold = d.target("nohold", json!({}), None);
    let pol = d.target("pol", json!({"policy": "{\"lock\": {\"days\": 1}}"}), Some(&h));
    d.at(0).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    let r = d.r.as_ref().unwrap();
    let invalid: Vec<String> = r.alerts().iter().filter(|a| a.id == "backup.config_invalid").map(|a| a.target.clone()).collect();
    assert_eq!(invalid, vec!["bad", "nohold", "pol"]);
    let m = r.module.clone().unwrap();
    assert!(m.invalid["bad"].contains("https"), "{:?}", m.invalid);
    assert!(m.invalid["nohold"].contains("holder"), "{:?}", m.invalid);
    assert!(m.invalid["pol"].contains("lock.days"), "{:?}", m.invalid);
    // a task on each invalid target, with the role, none on the good one
    for id in [&bad, &nohold, &pol] {
        let t = d.task(id).expect("a task");
        assert_eq!((t["status"].as_str(), t["role"].as_str()), (Some("open"), Some("backup:owner")));
        assert!(t["subject"].as_str().unwrap().contains("is invalid"), "{t}");
    }
    // records name the invalid targets with their alert
    let runs = d.runs_of("bad");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0]["alerts"][0]["id"], "backup.config_invalid");
    // the fix ends the alert and the task
    d.k.update_part(&bad, "backup:Target", json!({"endpoint": "https://s3.example.org"}));
    d.at(60).await;
    assert!(d.targets().contains(&"bad".to_string()));
    assert!(d.task(&bad).is_none(), "the task is detached once the cause is gone");
    assert!(d.task(&nohold).is_some());
    // at most five targets: the sixth (created last) is refused
    for n in ["t4", "t5", "t6", "t7"] {
        d.target(n, json!({}), Some(&h));
    }
    d.at(120).await;
    let m = d.r().module.clone().unwrap();
    assert!(m.invalid.get("t7").is_some_and(|w| w.contains("more than 5")), "{:?}", m.invalid);
    assert_eq!(d.targets().len(), 5, "{:?}", d.targets());
}

#[tokio::test]
async fn records_of_runs_follow_progress_and_beget_no_records() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    d.at(0).await;
    // the first record is full and names every tenant, the operator tenant included
    let runs = d.runs();
    assert_eq!(runs.len(), 1, "{runs:?}");
    let r = &runs[0];
    assert_eq!(
        (r["drone"].as_str(), r["target"].as_str(), r["full"].as_bool()),
        (Some("backup-1"), Some("inhouse"), Some(true))
    );
    assert!(r["set"].is_string() && r["setStartedAt"].is_string());
    let acme = r["tenants"].as_array().unwrap().iter().find(|t| t["tenant"] == d.acme.as_str()).cloned().unwrap();
    assert_eq!(acme["name"], "acme");
    assert_eq!(acme["shippedSeq"], acme["completeSeq"]);
    assert_eq!(acme["headSeq"], json!(d.k.seq(&d.acme)));
    for k in ["shippedAt", "headAt", "redacted", "purged"] {
        assert!(!acme[k].is_null(), "{k} in {acme}");
    }
    // the drone ships its own record in later rounds: no record follows from that
    for s in [10, 400, 800, 1200] {
        d.at(s).await;
    }
    let ops = d.ops.clone();
    let opsc = d.r().drone.as_mut().unwrap().shipper("inhouse").unwrap().cur.as_ref().unwrap().st.chains[&ops].clone();
    assert_eq!(opsc.shipped_seq, d.k.seq(&ops), "the record's transaction was shipped");
    assert_eq!(d.runs().len(), 1, "records of runs beget no records");
    // progress in acme: a record naming acme only (the operator tenant shipped only records)
    let acme_id = d.acme.clone();
    d.k.put_object(&acme_id, "a2", None);
    d.at(1300).await;
    let runs = d.runs();
    assert_eq!(runs.len(), 2);
    let tenants = runs[1]["tenants"].as_array().unwrap().clone();
    assert_eq!(tenants.len(), 2, "acme, and the operator tenant whose records were shipped: {tenants:?}");
    assert!(
        tenants.iter().any(|t| t["tenant"] == acme_id.as_str() && t["shippedSeq"] == json!(d.k.seq(&acme_id))),
        "{tenants:?}"
    );
    assert_eq!(runs[1]["full"], false);
    // more progress within run_interval waits for it
    d.k.put_object(&acme_id, "a3", None);
    d.at(1310).await;
    assert_eq!(d.runs().len(), 2, "run_interval holds the record back");
    d.at(1610).await;
    let runs = d.runs();
    assert_eq!(runs.len(), 3);
    assert!(
        runs[2]["tenants"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["tenant"] == acme_id.as_str() && t["shippedSeq"] == json!(d.k.seq(&acme_id)))
    );
    // a day later a full record
    d.at(86400 + 10).await;
    let runs = d.runs();
    assert_eq!(runs.last().unwrap()["full"], true);
    assert!(runs.last().unwrap()["tenants"].as_array().unwrap().len() >= 2);
}

#[tokio::test]
async fn an_alert_writes_a_record_at_once_and_a_flapping_one_waits() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let t = d.target("inhouse", json!({"plaintext": true}), None);
    d.at(0).await;
    assert_eq!(d.runs().len(), 1);
    // the keys go: not ready, a record at once, and a task
    d.secret("s3-credentials", "{}");
    d.at(30).await;
    let runs = d.runs();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[1]["alerts"][0]["id"], "backup.target_not_ready");
    let task = d.task(&t).expect("a task on the target");
    assert!(task["subject"].as_str().unwrap().contains("not ready"), "{task}");
    // back and gone again within run_interval: the change waits for the next record
    d.secret("s3-credentials", creds(&["inhouse"]));
    d.at(60).await;
    assert!(d.task(&t).is_none(), "the task goes with its cause");
    assert_eq!(d.runs().len(), 2, "the second change within run_interval waits");
    d.at(400).await;
    let runs = d.runs();
    assert_eq!(runs.len(), 3);
    assert!(runs[2]["alerts"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn the_drone_deletes_its_old_records_and_deletions_beget_no_record() {
    let mut d = Dep::new(&["inhouse"], settings(json!({"run_retention": "2d"}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    // a record of another drone is never touched
    let other =
        d.k.create_object(json!({"backup:Run": {"drone": "other", "target": "inhouse", "at": "2000-01-01T00:00:00.000000Z", "full": true}}));
    d.at(0).await;
    let acme = d.acme.clone();
    for i in 1..=3 {
        d.k.put_object(&acme, &format!("n{i}"), None);
        d.at(i * 600).await;
    }
    assert_eq!(d.runs().into_iter().filter(|r| r["drone"] == "backup-1").count(), 4);
    // a day on: a full record, and the four are younger than the retention: all stay
    d.at(86400 + 100).await;
    assert_eq!(d.runs().into_iter().filter(|r| r["drone"] == "backup-1").count(), 5);
    // two days and more after the first ones: they go; the full records of the second and the
    // third day stay
    d.at(2 * 86400 + 3 * 3600).await;
    let mine: Vec<Value> = d.runs().into_iter().filter(|r| r["drone"] == "backup-1").collect();
    assert_eq!(mine.len(), 2, "{mine:?}");
    assert!(mine.iter().all(|r| r["full"] == true), "{mine:?}");
    assert!(d.k.object(&other).is_some(), "another drone's record stays");
    // the deletions are written as the kernel writes them (object_change, object_state): the
    // drone knows the ids, no record follows from them
    let n = d.runs().len();
    let ops = d.ops.clone();
    let before = d.k.seq(&ops);
    for k in 1..=4 {
        d.at(2 * 86400 + 3 * 3600 + k * 600).await;
    }
    assert_eq!(d.runs().len(), n, "deletions beget no records");
    assert!(d.k.seq(&ops) >= before);
}

#[tokio::test]
async fn retention_reads_past_one_page_and_only_the_drones_own() {
    let mut d = Dep::new(&["inhouse"], settings(json!({"run_retention": "2d"}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    d.at(0).await;
    // many old records of this drone, more than one page of a list (500), and of another drone
    for i in 0..1200 {
        d.k.insert_object(
            json!({"backup:Run": {"drone": "backup-1", "target": "inhouse", "at": format!("2000-01-01T00:{:02}:{:02}.000000Z", i / 60 % 60, i % 60), "full": i == 0}}),
        );
    }
    for i in 0..600 {
        d.k.insert_object(json!({"backup:Run": {"drone": "other", "target": "inhouse", "at": format!("1999-01-01T00:{:02}:{:02}.000000Z", i / 60 % 60, i % 60), "full": false}}));
    }
    d.at(3600 + 10).await;
    let runs = d.runs();
    let mine = runs.iter().filter(|r| r["drone"] == "backup-1").count();
    let theirs = runs.iter().filter(|r| r["drone"] == "other").count();
    assert_eq!((mine, theirs), (1, 600), "every old record of the drone goes (a full one after the cut-off exists)");
}

#[tokio::test]
async fn a_paused_drone_rests_and_says_so() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.k.add_tenant("acme");
    d.k.put_object(&acme, "x", None);
    let t = d.target("inhouse", json!({"plaintext": true}), None);
    for s in [0, 60] {
        d.at(s).await;
    }
    let store = |d: &Dep| d.stores.lock().unwrap()["inhouse"].keys();
    assert!(d.task(&t).is_none() && !store(&d).is_empty());
    d.k.pause_drone(true);
    d.k.put_object(&acme, "y", None);
    let (before, reads) = (store(&d), d.k.counters().changes);
    for s in [120, 7200, 90_000] {
        d.at(s).await;
    }
    assert_eq!((store(&d), d.k.counters().changes), (before, reads), "nothing read, nothing written");
    assert!(d.r().has_alert("backup.paused"));
    let task = d.task(&t).expect("a task");
    assert!(task["subject"].as_str().unwrap().contains("paused") && task["status"] == "open", "{task}");
    let last = d.runs().into_iter().max_by_key(|r| r["at"].as_str().unwrap().to_string()).unwrap();
    assert!(last["alerts"].to_string().contains("backup.paused"), "{last}");
    // settings that are refused do not wake it
    let good = d.k.drone.lock().unwrap().clone();
    d.k.drone.lock().unwrap().as_mut().unwrap()["config"]["settings"] = json!({"nonsense": 1});
    d.at(90_060).await;
    assert!(d.r().paused.is_some());
    *d.k.drone.lock().unwrap() = good;
    d.k.pause_drone(false);
    for s in [90_120, 90_180] {
        d.at(s).await;
    }
    assert!(!d.r().has_alert("backup.paused") && d.task(&t).is_none());
    assert_eq!(d.shipped("inhouse", &acme), d.k.seq(&acme), "it goes on where it stopped");
}

/// A tenant deletes its target right before the pause: its last head state comes after the pause.
/// A restart keeps the pause.
#[tokio::test]
async fn a_target_deleted_before_a_pause_is_finished_after_it() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    let nothing_runs = |d: &Dep| d.r.as_ref().unwrap().alerts().iter().any(|a| a.chain.as_deref() == Some("nothing-runs"));
    assert!(!nothing_runs(&d));
    d.k.pause_drone(true);
    d.at(25).await;
    assert!(d.r().paused.is_some() && !nothing_runs(&d), "the target is fine, it rests");
    d.k.pause_drone(false);
    d.at(28).await;
    d.k.stream_delete(&acme, &tid);
    d.at(30).await;
    d.k.pause_drone(true);
    let heads = d.store_keys(&own, "/heads/");
    for s in [100, 200] {
        d.at(s).await;
        d.r().settle().await;
    }
    assert_eq!(d.store_keys(&own, "/heads/"), heads, "nothing written in the pause");
    d.k.pause_drone(false);
    d.at(300).await;
    d.r().settle().await;
    assert!(d.targets().is_empty() && d.store_keys(&own, "/heads/") > heads);
    d.k.pause_drone(true);
    d.at(400).await;
    let since = d.r().paused.expect("paused");
    d.start();
    assert_eq!(d.r().paused, Some(since), "known before the kernel answers");
    d.at(500).await;
    assert_eq!(d.r().paused, Some(since));
}

/// A drone with 250 old records of runs; their ids.
async fn with_old_runs() -> (Dep, Vec<String>) {
    let mut d = Dep::new(&["inhouse"], settings(json!({"run_retention": "2d"}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    d.at(0).await;
    for i in 0..250 {
        d.k.insert_object(json!({"backup:Run": {"drone": "backup-1", "target": "inhouse", "at": format!("2000-01-01T00:{:02}:{:02}.000000Z", i / 60, i % 60), "full": false}}));
    }
    let old =
        d.k.objects_of("backup:Run")
            .into_iter()
            .filter(|r| r.1["at"].as_str().unwrap().starts_with("2000"))
            .map(|r| r.0)
            .collect();
    d.k.module().attempts.clear();
    (d, old)
}

impl Dep {
    fn left(&self, old: &[String]) -> BTreeSet<String> {
        self.k.objects_of("backup:Run").into_iter().map(|r| r.0).filter(|id| old.contains(id)).collect()
    }
    /// Orders sent that delete something, since the last call.
    fn delete_orders(&self) -> usize {
        std::mem::take(&mut self.k.module().attempts).iter().filter(|o| o["ops"][0]["op"] == "delete").count()
    }
}

#[tokio::test]
async fn a_record_something_refers_to_does_not_stop_the_retention() {
    use i3cm_shipper::mock::Named;
    for named in [Named::No, Named::Id, Named::Blockers] {
        let (mut d, old) = with_old_runs().await;
        let held = BTreeSet::from([old[3].clone(), old[4].clone(), old[200].clone()]);
        {
            let mut m = d.k.module();
            m.referenced = held.clone();
            m.referenced_named = named;
        }
        d.at(3600 + 10).await;
        assert_eq!(d.left(&old), held, "all others are gone");
        let n = d.delete_orders();
        // 250 records are three orders; one more for each refusal that names what stays
        let most = match named {
            Named::No => 49,
            Named::Id => 6,
            Named::Blockers => 5,
        };
        assert!(n <= most, "{named:?}: {n} orders");
        assert!(d.r().retention_alert.is_none());
        let hint = i3cm_shipper::runlog::kept_hint(&d.r().runlog.kept).expect("a hint");
        assert!(hint.starts_with("3 records of runs stay") && hint.contains("object.referenced"), "{hint}");
        // not tried again within the day
        d.at(2 * 3600 + 20).await;
        assert_eq!((d.delete_orders(), d.r().runlog.kept.len()), (0, 3));
        // nothing refers to them any more: they go, and the hint with them
        d.k.module().referenced.clear();
        d.at(26 * 3600).await;
        d.at(28 * 3600).await;
        assert!(d.left(&old).is_empty() && d.r().runlog.kept.is_empty());
    }
}

#[tokio::test]
async fn a_missing_right_to_delete_records_is_an_alert() {
    let (mut d, old) = with_old_runs().await;
    let denied = |ty: &str, ids| Some((404, "rights.denied".into(), json!({"art": "delete", "type": ty}), ids));
    d.k.module().no_delete = denied("backup:Run", None);
    d.at(3600 + 10).await;
    assert_eq!((d.left(&old).len(), d.delete_orders()), (250, 1), "one try");
    assert!(d.r().retention_alert.as_ref().is_some_and(|a| a.contains("rights.denied")), "{:?}", d.r().retention_alert);
    assert!(d.r().runlog.kept.is_empty());
    // the oldest records carry a part of another module the drone may not delete: they stay
    let held: BTreeSet<String> = old[..4].iter().cloned().collect();
    d.k.module().no_delete = denied("other:Part", Some(held.clone()));
    d.at(2 * 3600 + 20).await;
    assert_eq!(d.left(&old), held);
    // tried again after a day, alone: still a hint, no alert
    d.delete_orders();
    d.at(27 * 3600).await;
    assert!(d.delete_orders() > 0);
    assert!(d.r().retention_alert.is_none() && held.iter().all(|id| d.r().runlog.kept.contains_key(id)));
}

#[tokio::test]
async fn a_busy_kernel_puts_the_retention_off() {
    let (mut d, old) = with_old_runs().await;
    d.k.module().no_delete = Some((409, "tenant.busy".into(), json!({}), None));
    d.at(3600 + 10).await;
    assert_eq!((d.left(&old).len(), d.delete_orders()), (250, 1), "one try");
    assert!(d.r().retention_alert.is_none() && d.r().runlog.kept.is_empty());
    d.k.module().no_delete = None;
    d.at(3600 + 10 + 301).await;
    assert!(d.left(&old).is_empty(), "again after five minutes");
}

#[tokio::test]
async fn many_records_that_stay_cost_a_bounded_number_of_orders() {
    let (mut d, old) = with_old_runs().await;
    let held: BTreeSet<String> = old.iter().step_by(2).cloned().collect();
    d.k.module().referenced = held.clone();
    for i in 0..30 {
        d.at(3600 + 10 + i * 10).await;
        assert!(d.delete_orders() <= 50 + 250);
    }
    assert_eq!(d.left(&old), held);
    assert_eq!(d.r().runlog.kept.len(), held.len());
}

#[tokio::test]
async fn tasks_with_a_role_fall_back_without_and_links_are_ended_before_the_detach() {
    for (no_role, reserved) in [(false, false), (true, false), (false, true)] {
        let mut d = Dep::new(&["a"], settings(json!({}))).await;
        d.k.install_module(&d.ops);
        {
            let mut m = d.k.module();
            m.no_role = no_role;
            m.role_reserved = reserved;
        }
        let a = d.target("a", json!({"plaintext": true}), None);
        let b = d.target("b", json!({"plaintext": true}), None);
        let c = d.target("c", json!({"plaintext": true}), None);
        d.at(0).await;
        let role = !(no_role || reserved);
        for id in [&b, &c] {
            let t = d.task(id).expect("task");
            assert_eq!(t["role"].as_str(), role.then_some("backup:owner"), "{t}");
            // no origin: the drone knows its tasks by the role, or by the ids it attached
            assert_eq!((t["status"].as_str(), t.get("origin")), (Some("open"), None));
        }
        assert!(d.task(&a).is_none());
        assert_eq!(d.r().tasks.role, Some(role));
        // the role was tried once: the fallback holds while the drone runs
        let tries = d.k.module().attempts.iter().filter(|o| o.to_string().contains("backup:owner")).count();
        assert_eq!(tries, if role { 2 } else { 1 }, "no_role {no_role} reserved {reserved}");
        // someone assigns the task to a person; the fix detaches it, ending that link first
        d.k.link(&b, "assignees", &mock::uuid());
        // an end of a later version of tasks the drone does not know: the kernel names it
        d.k.link(&b, "watchers", &mock::uuid());
        d.secret("s3-credentials", creds(&["a", "b", "c"]));
        d.at(60).await;
        assert!(d.task(&b).is_none() && d.task(&c).is_none());
        assert!(
            d.r()
                .task_log
                .iter()
                .any(|x| matches!(x, Done::Detached { target, unlinked } if target == "b" && unlinked == &vec!["assignees".to_string(), "watchers".to_string()]))
        );
        // a new cause attaches anew, fresh
        d.secret("s3-credentials", creds(&["a"]));
        d.at(120).await;
        let t = d.task(&b).expect("attached again");
        assert_eq!(t["status"], "open");
        assert_eq!(t["role"].as_str(), role.then_some("backup:owner"));
    }
}

#[tokio::test]
async fn a_target_that_cannot_be_written_to_gets_a_task_after_alerts_warn() {
    let mut d = Dep::new(&["inhouse"], settings(json!({"alerts": {"warn": "10m", "alarm": "24h"}}))).await;
    d.k.install_module(&d.ops);
    let t = d.target("inhouse", json!({"plaintext": true}), None);
    d.at(0).await;
    let store = d.stores.lock().unwrap()["inhouse"].clone();
    store.set_down(true);
    let acme = d.acme.clone();
    d.k.put_object(&acme, "x", None);
    d.at(60).await;
    d.at(300).await;
    assert!(d.task(&t).is_none(), "retries first");
    d.at(700).await;
    let task = d.task(&t).expect("a task after alerts.warn");
    assert!(task["subject"].as_str().unwrap().contains("cannot be written to"), "{task}");
    store.set_down(false);
    d.at(760).await;
    assert!(d.task(&t).is_none(), "detached once the target takes writes again");
}

#[tokio::test]
async fn without_a_readable_target_object_the_settings_keep_running_with_an_alert() {
    let old = json!([{"name": "old", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "old"}}]);
    let mut d = Dep::new(&["old", "inhouse"], settings(json!({"target": old}))).await;
    d.k.install_module(&d.ops);
    // no target readable (none created yet, or no profile backup:drone): the settings go on
    d.at(0).await;
    assert_eq!(d.targets(), vec!["old"]);
    let keys = |d: &Dep| -> Vec<String> {
        d.r.as_ref()
            .unwrap()
            .alerts()
            .iter()
            .filter(|a| a.id == "backup.config_invalid")
            .map(|a| a.chain.clone().unwrap_or_default())
            .collect()
    };
    assert!(keys(&d).iter().any(|k| k.contains("module-unreadable")), "{:?}", keys(&d));
    // a target object comes: it rules, the alert ends
    let t = d.target("inhouse", json!({"plaintext": true}), None);
    d.at(60).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert!(keys(&d).is_empty(), "{:?}", keys(&d));
    // the object listed but not readable for a moment: the configuration in effect stays
    d.k.module().hidden.insert(t.clone());
    d.at(120).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert!(d.r().module.as_ref().unwrap().invalid.is_empty());
    d.k.module().hidden.clear();
    // the only object made invalid: nothing runs, and an alert says so
    d.k.update_part(&t, "backup:Target", json!({"endpoint": "http://s3.example.org"}));
    d.at(180).await;
    assert!(d.targets().is_empty());
    assert!(keys(&d).iter().any(|k| k.contains("nothing-runs")), "{:?}", keys(&d));
    d.k.update_part(&t, "backup:Target", json!({"endpoint": "https://s3.example.org"}));
    d.at(210).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    // the module gone for one reading changes nothing; for two, the settings rule again
    d.k.module().installed = false;
    d.at(240).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    d.at(300).await;
    assert_eq!(d.targets(), vec!["old"]);
    assert!(d.r().module.is_none());
}

#[tokio::test]
async fn a_kernel_without_the_rooms_route_has_no_module() {
    let old = json!([{"name": "old", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "old"}}]);
    let mut d = Dep::new(&["old"], settings(json!({"target": old}))).await;
    d.k.module().no_rooms_route = true;
    d.at(0).await;
    assert_eq!(d.targets(), vec!["old"]);
    assert!(d.r().module.is_none());
    assert!(d.other_alerts().is_empty(), "{:?}", d.other_alerts());
}

#[tokio::test]
async fn a_task_the_drone_did_not_attach_is_left_alone() {
    let mut d = Dep::new(&["a"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let a = d.target("a", json!({"plaintext": true}), None);
    let b = d.target("b", json!({"plaintext": true}), None);
    // a person's tasks on both targets: a has no cause, b is not ready
    let mine = json!({"subject": "check the bucket's lifecycle", "status": "in_progress", "origin": "mail"});
    for id in [&a, &b] {
        d.k.apply_order(&json!({"ops": [{"op": "attach", "id": id, "type": "tasks:Task", "values": mine}]}))
            .unwrap();
        d.k.link(id, "assignees", &mock::uuid());
    }
    for s in [0, 60, 120] {
        d.at(s).await;
    }
    assert_eq!(d.task(&a).unwrap(), mine, "no cause: not detached");
    assert_eq!(d.task(&b).unwrap(), mine, "a cause: not overwritten, not reopened");
    assert!(d.r().task_log.is_empty(), "{:?}", d.r().task_log);
}

#[tokio::test]
async fn without_a_role_a_task_a_person_closed_stays_closed_until_the_cause_changes() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    d.k.module().no_role = true;
    let t = d.target("a", json!({"plaintext": true}), None);
    d.at(0).await;
    assert_eq!(d.task(&t).unwrap()["status"], "open");
    d.k.update_part(&t, "tasks:Task", json!({"status": "done"}));
    d.at(60).await;
    assert_eq!(d.task(&t).unwrap()["status"], "done", "the same cause: it stays closed");
    // another cause: the message changes and the task opens again
    d.k.update_part(&t, "backup:Target", json!({"endpoint": "http://s3.example.org"}));
    d.at(120).await;
    let task = d.task(&t).unwrap();
    assert_eq!(task["status"], "open");
    assert!(task["subject"].as_str().unwrap().contains("is invalid"), "{task}");
}

#[tokio::test]
async fn without_the_drones_right_the_module_says_so() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    // no target readable (no target, or no profile backup:drone)
    d.at(0).await;
    let m = d.r().module.clone().unwrap();
    assert!(m.alerts.values().any(|h| h.contains("backup:drone")), "{:?}", m.alerts);
    assert!(m.alerts.contains_key("nothing-runs"), "{:?}", m.alerts);
    assert!(d.targets().is_empty());
    // the object API down: the configuration in effect stays
    d.target("inhouse", json!({"plaintext": true}), None);
    d.at(60).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    d.k.module().down = true;
    d.at(120).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
}

// ---- tenant targets from the tenants' change streams ----

/// The attributes of a `backup:Target` as a tenant's admin writes it, every column of the type.
fn tenant_target(name: &str, extra: Value) -> Value {
    let mut a = json!({"name": name, "scope": "tenant", "tenants": null, "endpoint": "https://s3.example.org", "bucket": name,
        "prefix": null, "virtualHost": null, "plaintext": null, "location": null, "avv": null, "policy": null});
    for (k, v) in extra.as_object().cloned().unwrap_or_default() {
        a[k] = v;
    }
    a
}

/// The secret `s3-credentials` with entries naming endpoint and bucket (full name, bucket).
fn entries(list: &[(&str, &str)]) -> String {
    let m: serde_json::Map<String, Value> = list
        .iter()
        .map(|(n, b)| {
            (
                n.to_string(),
                json!({"access_key": "AK", "secret_key": "SK", "endpoint": "https://s3.example.org", "bucket": b}),
            )
        })
        .collect();
    Value::Object(m).to_string()
}

impl Dep {
    fn has(&self, id: &str, target: &str) -> Option<String> {
        self.r
            .as_ref()
            .unwrap()
            .alerts()
            .iter()
            .find(|a| a.id == id && a.target == target)
            .map(|a| a.detail.clone())
    }

    fn set_of(&mut self, target: &str) -> Option<String> {
        self.r().drone.as_mut()?.shipper(target)?.cur.as_ref().map(|l| l.st.set.clone())
    }

    fn shipped(&mut self, target: &str, tenant: &str) -> i64 {
        self.r().drone.as_mut().unwrap().shipper(target).unwrap().cur.as_ref().unwrap().st.chains[tenant].shipped_seq
    }

    fn store_keys(&self, target: &str, part: &str) -> usize {
        self.stores.lock().unwrap()[target].keys().iter().filter(|k| k.contains(part)).count()
    }

    /// The alerts of the drone but those that say no target object of the operator tenant is
    /// readable (these tests have none) and that nothing runs.
    fn other_alerts(&self) -> Vec<String> {
        self.r
            .as_ref()
            .unwrap()
            .alerts()
            .iter()
            .filter(|a| !matches!(a.chain.as_deref(), Some("module-unreadable" | "nothing-runs")))
            .map(|a| format!("{} {} {}", a.id, a.target, a.detail))
            .collect()
    }

    fn attaches(&self) -> usize {
        self.k.module().attempts.iter().filter(|o| o.to_string().contains("\"attach\"")).count()
    }
}

#[tokio::test]
async fn a_tenant_target_counts_only_once_discovery_reached_the_end_of_the_stream() {
    let mut d = Dep::new(&[], settings(json!({"max_rows": 1}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    // an old target, deleted later, and many transactions before the target that stays
    let (gone, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("gone", json!({"plaintext": true})));
    for i in 0..60 {
        d.k.put_object(&acme, &format!("o{i}"), None);
    }
    d.k.stream_delete(&acme, &gone);
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.at(0).await;
    let f = d.r().discovery.tenants[&acme].clone();
    assert!(!f.ready && f.seq == i3cm_shipper::tenant_targets::ANSWERS_PER_TICK as i64, "{f:?}");
    assert!(f.targets.contains_key(&gone), "the old version is seen first");
    assert!(d.r().waiting_targets.is_empty(), "nothing before the end of the stream");
    let ops = d.ops.clone();
    assert!(!d.r().discovery.tenants.contains_key(&ops), "the operator tenant holds instance targets only");
    d.at(10).await;
    assert!(d.r().discovery.tenants[&acme].ready);
    d.at(20).await;
    let waiting: Vec<String> = d.r().waiting_targets.keys().cloned().collect();
    assert_eq!(waiting, vec![own.clone()], "the deleted target never counted");
    assert!(d.r().waiting_targets[&own].contains("waits for the operator"));
    // a hint, no alert
    assert!(d.other_alerts().is_empty(), "{:?}", d.other_alerts());
    // the operator's entry: the target runs, under its fixed prefix
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    d.at(30).await;
    assert_eq!(d.targets(), vec![own.clone()]);
    let t = d.r().config.as_ref().unwrap().target(&own).unwrap().clone();
    assert_eq!((t.s3.prefix.as_str(), t.tenant.as_deref()), (format!("{acme}/own/").as_str(), Some(acme.as_str())));
    assert!(d.r().waiting_targets.is_empty());
}

#[tokio::test]
async fn a_tenant_target_runs_only_on_the_operators_matching_entry_and_egress() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true, "bucket": "b1"})));
    let own = format!("{acme}/own");
    d.at(0).await;
    d.at(10).await;
    assert!(d.r().waiting_targets.contains_key(&own));
    // the entry names another bucket: not ready, and the record says why
    d.secret("s3-credentials", entries(&[(&own, "other")]));
    d.at(20).await;
    assert!(
        d.has("backup.target_not_ready", &own).is_some_and(|w| w.contains("bucket")),
        "{:?}",
        d.r.as_ref().unwrap().alerts()
    );
    assert!(d.targets().is_empty());
    let runs = d.runs_of(&own);
    assert_eq!(runs.len(), 1);
    let alerts = runs[0]["alerts"].as_array().unwrap();
    assert!(
        alerts
            .iter()
            .any(|a| a["id"] == "backup.target_not_ready" && a["detail"].as_str().unwrap_or_default().contains("bucket")),
        "{alerts:?}"
    );
    // the entry matches: the target ships the tenant from seq 1
    d.secret("s3-credentials", entries(&[(&own, "b1")]));
    d.at(30).await;
    d.at(40).await;
    assert_eq!(d.targets(), vec![own.clone()]);
    assert!(d.has("backup.target_not_ready", &own).is_none());
    assert_eq!(d.shipped(&own, &acme), d.k.seq(&acme));
    assert_eq!(
        d.r().drone.as_mut().unwrap().shipper(&own).unwrap().cur.as_ref().unwrap().st.chains.len(),
        1,
        "only its own tenant"
    );
    // the host not among the egress names of the deployment
    d.k.drone.lock().unwrap().as_mut().unwrap()["config"]["egressHosts"] = json!(["s3.other.org"]);
    d.at(50).await;
    assert!(d.has("backup.target_not_ready", &own).is_some_and(|w| w.contains("egress")));
    d.k.drone.lock().unwrap().as_mut().unwrap()["config"]["egressHosts"] = json!(["s3.example.org"]);
    d.at(60).await;
    assert_eq!(d.targets(), vec![own.clone()]);
    let set = d.set_of(&own).unwrap();
    // the tenant moves the target to another bucket: not ready until the operator follows
    d.k.stream_update(&acme, &tid, "backup:Target", tenant_target("own", json!({"plaintext": true, "bucket": "b2"})));
    d.at(70).await;
    d.at(80).await;
    assert!(d.has("backup.target_not_ready", &own).is_some_and(|w| w.contains("bucket")));
    d.secret("s3-credentials", entries(&[(&own, "b2")]));
    d.at(90).await;
    let moved = d.set_of(&own).unwrap();
    assert_ne!(moved, set, "a new set in the new store");
    d.at(100).await;
    assert_eq!(d.shipped(&own, &acme), d.k.seq(&acme), "read from 0 again");
}

#[tokio::test]
async fn tenant_targets_are_bounded_and_the_sixth_is_refused() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let ops = d.ops.clone();
    let p = json!({"plaintext": true});
    let mk = |n: &str, extra: Value| {
        let mut a = tenant_target(n, p.clone());
        for (k, v) in extra.as_object().cloned().unwrap_or_default() {
            a[k] = v;
        }
        a
    };
    d.k.stream_create(&acme, "backup:Target", mk("lim", json!({"policy": "{\"lock\": {\"days\": 500}}"})));
    d.k.stream_create(&acme, "backup:Target", mk("inst", json!({"scope": "instance"})));
    d.k.stream_create(&acme, "backup:Target", mk("other", json!({"tenants": [ops]})));
    d.k.stream_create(&acme, "backup:Target", mk("ok1", json!({})));
    d.k.stream_create(&acme, "backup:Target", mk("ok2", json!({})));
    d.k.stream_create(&acme, "backup:Target", mk("six", json!({})));
    d.k.stream_create(&acme, "backup:Target", mk("seven", json!({})));
    let n = |x: &str| format!("{acme}/{x}");
    let all: Vec<(String, String)> = ["lim", "inst", "other", "ok1", "ok2", "six"].iter().map(|x| (n(x), x.to_string())).collect();
    let refs: Vec<(&str, &str)> = all.iter().map(|(a, b)| (a.as_str(), b.as_str())).collect();
    d.secret("s3-credentials", entries(&refs));
    d.at(0).await;
    d.at(10).await;
    let mut names = d.targets();
    names.sort();
    assert_eq!(names, vec![n("ok1"), n("ok2")]);
    for (t, why) in [("lim", "lock.days"), ("inst", "scope"), ("other", "another tenant"), ("six", "more than 5")] {
        assert!(
            d.has("backup.target_not_ready", &n(t)).is_some_and(|w| w.contains(why)),
            "{t}: {:?}",
            d.has("backup.target_not_ready", &n(t))
        );
    }
    // without an entry, the refusal is part of the hint, no alert
    assert!(d.r().waiting_targets[&n("seven")].contains("more than 5"));
    assert!(d.has("backup.target_not_ready", &n("seven")).is_none());
    // no task in the tenant (tasks are attached in the operator tenant only)
    assert_eq!(d.attaches(), 0);
}

#[tokio::test]
async fn a_tenant_target_begins_at_most_one_new_set_a_day() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    d.at(0).await;
    d.at(10).await;
    let first = d.set_of(&own).unwrap();
    // the tenant raises the generation: a new set is due, but the set began less than a day ago
    d.k.stream_update(
        &acme,
        &tid,
        "backup:Target",
        tenant_target("own", json!({"plaintext": true, "policy": "{\"set\": {\"generation\": 1}}"})),
    );
    d.at(20).await;
    d.at(3600).await;
    assert!(d.r().drone.as_mut().unwrap().shipper(&own).unwrap().next.is_none(), "no new set within a day");
    assert_eq!(d.set_of(&own).unwrap(), first);
    d.at(86400 + 20).await;
    let s = d.r().drone.as_mut().unwrap().shipper(&own).unwrap();
    assert!(s.next.is_some() || s.cur.as_ref().unwrap().st.set != first, "a day later the new set begins");
}

#[tokio::test]
async fn a_holder_joins_the_running_set_and_a_deleted_target_ends_with_a_last_head() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let (h1, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h1", "recipient": recipient()}));
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({})));
    d.k.stream_link(&acme, &tid, &h1);
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    d.at(0).await;
    d.at(10).await;
    assert_eq!(d.targets(), vec![own.clone()]);
    let set = d.set_of(&own).unwrap();
    assert_eq!(d.store_keys(&own, "/holders/"), 1);
    // a holder added: wrapped into the running set
    let (h2, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h2", "recipient": recipient()}));
    d.k.stream_link(&acme, &tid, &h2);
    d.at(20).await;
    d.at(30).await;
    assert_eq!(d.set_of(&own).unwrap(), set, "the same set");
    assert_eq!(d.store_keys(&own, "/holders/"), 2);
    assert_eq!(d.r().config.as_ref().unwrap().target(&own).unwrap().holders.len(), 2);
    // the tenant deletes the target: a last head state, then nothing more
    d.k.put_object(&acme, "late", None);
    d.k.stream_delete(&acme, &tid);
    d.at(40).await;
    let heads = d.store_keys(&own, "/heads/");
    d.at(50).await;
    d.r().settle().await;
    assert!(d.targets().is_empty());
    let last = d.store_keys(&own, "/heads/");
    assert!(last > heads, "a last head state");
    d.k.put_object(&acme, "after", None);
    d.at(60).await;
    d.at(400).await;
    assert_eq!(d.store_keys(&own, "/heads/"), last, "nothing after it");
    assert!(d.r().waiting_targets.is_empty());
    assert!(d.other_alerts().is_empty(), "{:?}", d.other_alerts());
}

#[tokio::test]
async fn after_a_lost_state_discovery_comes_back_from_an_instance_target() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    let acme = d.acme.clone();
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    for i in 0..5 {
        d.k.put_object(&acme, &format!("o{i}"), None);
    }
    let own = format!("{acme}/own");
    let mut c = serde_json::from_str::<Value>(&creds(&["inhouse"])).unwrap();
    c[&own] = json!({"access_key": "AK", "secret_key": "SK", "endpoint": "https://s3.example.org", "bucket": "own"});
    d.secret("s3-credentials", c.to_string());
    for s in [0, 10, 20, 30] {
        d.at(s).await;
    }
    assert_eq!(d.shipped("inhouse", &acme), d.k.seq(&acme));
    assert_eq!(d.shipped(&own, &acme), d.k.seq(&acme));
    let set = d.set_of(&own).unwrap();
    // the state is lost, the keys stay
    d.r = None;
    std::fs::remove_dir_all(d.layout.state_dir()).unwrap();
    d.start();
    let asked = d.k.counters().changes_after.len();
    for s in [40, 50, 60] {
        d.at(s).await;
    }
    assert!(d.r().discovery.tenants[&acme].ready);
    assert_eq!(d.set_of(&own).unwrap(), set, "the tenant target continues its set");
    let from_0: Vec<(String, i64)> = d.k.counters().changes_after[asked..].iter().filter(|(t, a)| t == &acme && *a == 0).cloned().collect();
    assert!(from_0.is_empty(), "rebuilt from the instance target's segments: {from_0:?}");
}

#[tokio::test]
async fn after_a_lost_discovery_state_without_an_instance_target_discovery_starts_at_0() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    let set = d.set_of(&own).unwrap();
    d.r = None;
    std::fs::remove_file(d.layout.state_dir().join("discovery.json")).unwrap();
    d.start();
    let asked = d.k.counters().changes_after.len();
    d.at(30).await;
    assert!(d.targets().is_empty(), "not before discovery reached the end again");
    assert!(d.k.counters().changes_after[asked..].iter().any(|(t, a)| t == &acme && *a == 0));
    d.at(40).await;
    assert_eq!(d.targets(), vec![own.clone()]);
    assert_eq!(d.set_of(&own).unwrap(), set);
}

#[tokio::test]
async fn without_a_role_the_drone_knows_its_tasks_after_a_restart() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    d.k.module().no_role = true;
    let t = d.target("a", json!({"plaintext": true}), None);
    d.at(0).await;
    let task = d.task(&t).expect("a task");
    assert!(task.get("origin").is_none() && task.get("role").is_none(), "{task}");
    d.r = None;
    d.start();
    d.k.module().no_role = true;
    d.at(10).await;
    assert!(d.task(&t).is_some());
    // the cause goes: the drone detaches the task it attached before the restart
    d.secret("s3-credentials", creds(&["a"]));
    d.at(20).await;
    assert!(d.task(&t).is_none(), "its own task, known by the id kept on the volume");
}

#[tokio::test]
async fn a_reserved_task_part_attaches_nothing_and_the_alert_stays() {
    // kernel 0.12.8 with a tasks that reserves the part: the role is refused first, then the part
    for role_reserved in [true, false] {
        let mut d = Dep::new(&[], settings(json!({}))).await;
        d.k.install_module(&d.ops);
        {
            let mut m = d.k.module();
            m.role_reserved = role_reserved;
            m.part_reserved = true;
        }
        let a = d.target("a", json!({"plaintext": true}), None);
        let b = d.target("b", json!({"plaintext": true}), None);
        d.at(0).await;
        assert!(d.task(&a).is_none() && d.task(&b).is_none());
        // with the role, then without; nothing more in this run
        assert_eq!(d.attaches(), if role_reserved { 2 } else { 1 });
        assert!(d.has("backup.target_not_ready", "a").is_some() && d.has("backup.target_not_ready", "b").is_some());
        assert!(
            d.r()
                .task_log
                .iter()
                .any(|x| matches!(x, Done::Failed { error, .. } if error.contains("tasks.part_reserved")))
        );
        assert!(d.runs_of("a")[0]["alerts"][0]["id"] == "backup.target_not_ready");
        // tried again after an hour, not before
        d.at(60).await;
        assert_eq!(d.attaches(), if role_reserved { 2 } else { 1 });
        d.at(3700).await;
        assert!(d.attaches() > if role_reserved { 2 } else { 1 });
        assert!(d.task(&a).is_none() && d.task(&b).is_none());
    }
}

impl Dep {
    fn nothing_runs(&self) -> bool {
        self.r.as_ref().unwrap().alerts().iter().any(|a| a.chain.as_deref() == Some("nothing-runs"))
    }

    fn holders_of_set(&mut self, target: &str) -> usize {
        self.r()
            .drone
            .as_mut()
            .unwrap()
            .shipper(target)
            .unwrap()
            .cur
            .as_ref()
            .unwrap()
            .st
            .holders
            .as_ref()
            .map_or(0, |h| h.len())
    }
}

#[tokio::test]
async fn tenant_targets_of_the_same_name_in_two_tenants_stay_apart() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let beta = d.k.add_tenant("beta");
    d.k.stream_create(&acme, "backup:Target", tenant_target("x", json!({"plaintext": true})));
    d.k.stream_create(&beta, "backup:Target", tenant_target("x", json!({"plaintext": true})));
    let (a, b) = (format!("{acme}/x"), format!("{beta}/x"));
    d.secret("s3-credentials", entries(&[(&a, "x")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert_eq!(d.targets(), vec![a.clone()]);
    assert!(d.r().waiting_targets.contains_key(&b) && !d.r().waiting_targets.contains_key(&a));
    assert_eq!(d.r().config.as_ref().unwrap().target(&a).unwrap().s3.prefix, format!("{acme}/x/"));
    let chains: Vec<String> = d.r().drone.as_mut().unwrap().shipper(&a).unwrap().cur.as_ref().unwrap().st.chains.keys().cloned().collect();
    assert_eq!(chains, vec![acme.clone()], "only its own tenant");
}

#[tokio::test]
async fn a_holder_of_another_tenant_counts_for_nothing() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let beta = d.k.add_tenant("beta");
    let (foreign, _) = d.k.stream_create(&beta, "backup:Holder", json!({"name": "h", "recipient": recipient()}));
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({})));
    d.k.stream_link(&acme, &tid, &foreign);
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert!(d.targets().is_empty());
    assert!(
        d.has("backup.target_not_ready", &own).is_some_and(|w| w.contains("holder")),
        "{:?}",
        d.has("backup.target_not_ready", &own)
    );
}

#[tokio::test]
async fn holders_removed_and_plaintext_changed_take_effect_with_the_next_set_and_a_key_counts_once() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let r1 = recipient();
    let (h1, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h1", "recipient": r1}));
    // a second holder with the same key
    let (h1b, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h1b", "recipient": r1}));
    let (h2, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h2", "recipient": recipient()}));
    let (tid, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({})));
    d.k.stream_link(&acme, &tid, &h1);
    d.k.stream_link(&acme, &tid, &h1b);
    let (l2, _) = d.k.stream_link(&acme, &tid, &h2);
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert_eq!(d.targets(), vec![own.clone()], "{:?}", d.other_alerts());
    let set = d.set_of(&own).unwrap();
    assert_eq!(d.store_keys(&own, "/holders/"), 2, "the same key once");
    // a holder unlinked and plaintext ticked: the running set stays as it is
    d.k.stream_unlink(&acme, &tid, &l2);
    d.k.stream_update(&acme, &tid, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    for s in [30, 40, 50] {
        d.at(s).await;
    }
    assert_eq!(d.set_of(&own).unwrap(), set);
    assert_eq!(d.store_keys(&own, "/holders/"), 2);
    assert_eq!(d.holders_of_set(&own), 2);
    assert!(d.r().drone.as_mut().unwrap().shipper(&own).unwrap().cur.as_ref().unwrap().key.encrypted);
    assert!(!d.r().config.as_ref().unwrap().target(&own).unwrap().encrypt, "the next set is plain");
}

#[tokio::test]
async fn a_waiting_tenant_target_does_not_hide_that_nothing_runs() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert!(d.r().waiting_targets.contains_key(&own));
    assert!(d.nothing_runs(), "{:?}", d.r().alerts());
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    d.at(30).await;
    assert_eq!(d.targets(), vec![own]);
    d.at(40).await;
    assert!(!d.nothing_runs(), "{:?}", d.r().alerts());
}

#[tokio::test]
async fn a_revoked_entry_stops_a_tenant_target_without_a_last_head() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert_eq!(d.targets(), vec![own.clone()]);
    d.k.put_object(&acme, "late", None);
    let heads = d.store_keys(&own, "/heads/");
    d.secret("s3-credentials", "{}");
    d.at(30).await;
    d.r().settle().await;
    d.at(40).await;
    assert!(d.targets().is_empty() && d.r().waiting_targets.contains_key(&own));
    assert_eq!(d.store_keys(&own, "/heads/"), heads, "nothing written with the revoked entry");
}

#[tokio::test]
async fn an_instance_target_keeps_its_set_when_its_store_changes_by_hand() {
    let mut d = Dep::new(&["inhouse"], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let t = d.target("inhouse", json!({"plaintext": true}), None);
    for s in [0, 10] {
        d.at(s).await;
    }
    let set = d.set_of("inhouse").unwrap();
    d.k.update_part(&t, "backup:Target", json!({"prefix": "other/"}));
    for s in [20, 30] {
        d.at(s).await;
    }
    assert_eq!(d.set_of("inhouse").unwrap(), set, "no new set for an instance target");
}

#[tokio::test]
async fn a_rewound_tenant_stream_takes_the_target_out_until_discovery_reached_the_end_again() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({"plaintext": true})));
    let own = format!("{acme}/own");
    d.secret("s3-credentials", entries(&[(&own, "own")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert_eq!(d.targets(), vec![own.clone()]);
    d.k.new_life(&acme);
    d.at(30).await;
    assert!(!d.r().discovery.tenants[&acme].ready || d.targets() == vec![own.clone()]);
    for s in [40, 50, 60] {
        d.at(s).await;
    }
    assert!(d.r().discovery.tenants[&acme].ready);
    assert_eq!(d.targets(), vec![own]);
}

#[tokio::test]
async fn discovery_reads_within_a_budget_per_tick_in_turn() {
    let mut d = Dep::new(&[], settings(json!({"max_rows": 1}))).await;
    d.k.install_module(&d.ops);
    let mut tenants = vec![d.acme.clone()];
    for n in ["b", "c", "e"] {
        tenants.push(d.k.add_tenant(n));
    }
    for t in &tenants {
        for i in 0..40 {
            d.k.put_object(t, &format!("o{i}"), None);
        }
    }
    let mut ready_after = 0;
    for tick in 0..10 {
        let before = d.k.counters().changes_after.len();
        d.at(tick * 10).await;
        let asked = d.k.counters().changes_after.len() - before;
        assert!(asked <= i3cm_shipper::tenant_targets::ANSWERS_PER_TICK, "tick {tick}: {asked} answers");
        if tenants.iter().all(|t| d.r().discovery.tenants.get(t).is_some_and(|f| f.ready)) {
            ready_after = tick;
            break;
        }
    }
    assert!(ready_after >= 2, "more than one tick, every tenant in turn ({ready_after})");
    assert!(tenants.iter().all(|t| d.r().discovery.tenants[t].ready));
}

#[tokio::test]
async fn hostile_tenant_objects_are_bounded_in_hints_records_and_state() {
    let mut d = Dep::new(&["inhouse"], settings(json!({"run_interval": "10s"}))).await;
    d.k.install_module(&d.ops);
    d.target("inhouse", json!({"plaintext": true}), None);
    let mut tenants = vec![d.acme.clone()];
    for i in 0..3 {
        tenants.push(d.k.add_tenant(&format!("t{i}")));
    }
    for t in &tenants {
        for i in 0..40 {
            let mut a = tenant_target(&format!("n{i}"), json!({"plaintext": true}));
            a["scope"] = json!(format!("bad\nlines {}", "x".repeat(5000)));
            a["policy"] = json!("y".repeat(100_000));
            d.k.stream_create(t, "backup:Target", a);
        }
        for i in 0..300 {
            d.k.stream_create(t, "backup:Holder", json!({"name": format!("h{i}"), "recipient": "z".repeat(5000)}));
        }
    }
    for s in 0..8 {
        d.k.put_object(&d.acme.clone(), &format!("p{s}"), None);
        d.at(s * 20).await;
    }
    let r = d.r();
    assert!(tenants.iter().all(|t| r.discovery.tenants[t].ready));
    for t in &tenants {
        let f = &r.discovery.tenants[t];
        assert!(
            f.targets.len() <= 5 && f.holders.len() <= 250 && f.ignored > 0,
            "{} {} {}",
            f.targets.len(),
            f.holders.len(),
            f.ignored
        );
    }
    assert!(r.waiting_targets.len() <= tenants.len() * 6, "{}", r.waiting_targets.len());
    assert!(
        r.waiting_targets.values().all(|h| !h.contains('\n') && h.chars().count() < 600),
        "{:?}",
        r.waiting_targets.values().next()
    );
    let state = std::fs::metadata(d.layout.state_dir().join("discovery.json")).unwrap().len();
    assert!(state < 1 << 20, "discovery.json is {state} bytes");
    let runs = d.runs_of("inhouse");
    let last = runs.last().unwrap();
    let hints = last["hints"].as_array().unwrap();
    assert!(hints.len() <= 20, "{}", hints.len());
    assert!(hints.iter().all(|h| !h.as_str().unwrap().contains('\n') && h.as_str().unwrap().chars().count() <= 301));
    assert!(hints.iter().any(|h| h.as_str().unwrap().contains("more tenant targets wait")), "{hints:?}");
}

#[tokio::test]
async fn own_task_ids_survive_an_empty_reading_and_a_legacy_task_counts_as_own() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    d.k.module().no_role = true;
    let t = d.target("a", json!({"plaintext": true}), None);
    // a task an earlier version attached, with its origin
    let legacy = d.target("b", json!({"plaintext": true}), None);
    d.k.apply_order(&json!({"ops": [{"op": "attach", "id": legacy, "type": "tasks:Task", "values": {"subject": "old", "status": "open", "origin": "backup"}}]}))
        .unwrap();
    d.secret("s3-credentials", creds(&["b"]));
    d.at(0).await;
    assert!(d.task(&t).is_some());
    assert!(d.task(&legacy).is_none(), "the legacy task is the drone's: detached, b has no cause");
    // two readings without any target object (a kernel restarting), then the object is back
    let saved = d.k.module().objects.remove(&t).unwrap();
    let saved_b = d.k.module().objects.remove(&legacy).unwrap();
    d.at(10).await;
    d.at(20).await;
    d.at(30).await;
    d.k.module().objects.insert(t.clone(), saved);
    d.k.module().objects.insert(legacy.clone(), saved_b);
    d.at(40).await;
    let own = std::fs::read_to_string(d.layout.state_dir().join("tasks.json")).unwrap();
    assert!(own.contains(&t), "{own}");
    // the cause goes: still the drone's task
    d.secret("s3-credentials", creds(&["a", "b"]));
    d.at(50).await;
    assert!(d.task(&t).is_none());
}

#[tokio::test]
async fn deletions_while_the_drone_was_down_reach_discovery() {
    let mut d = Dep::new(&[], settings(json!({}))).await;
    d.k.install_module(&d.ops);
    let acme = d.acme.clone();
    let (h1, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h1", "recipient": recipient()}));
    let (h2, _) = d.k.stream_create(&acme, "backup:Holder", json!({"name": "h2", "recipient": recipient()}));
    let (own_id, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("own", json!({})));
    let (gone_id, _) = d.k.stream_create(&acme, "backup:Target", tenant_target("gone", json!({"plaintext": true})));
    d.k.stream_link(&acme, &own_id, &h1);
    d.k.stream_link(&acme, &own_id, &h2);
    let (own, gone) = (format!("{acme}/own"), format!("{acme}/gone"));
    d.secret("s3-credentials", entries(&[(&own, "own"), (&gone, "gone")]));
    for s in [0, 10, 20] {
        d.at(s).await;
    }
    assert_eq!(d.targets().len(), 2, "{:?}", d.other_alerts());
    // the drone is down while a target and a holder are deleted: the first round reads it
    d.r = None;
    d.k.stream_delete(&acme, &gone_id);
    d.k.stream_delete(&acme, &h2);
    d.start();
    for s in [100, 110, 200] {
        d.at(s).await;
    }
    d.r().settle().await;
    assert_eq!(d.targets(), vec![own.clone()], "the deleted target is gone");
    assert_eq!(d.r().config.as_ref().unwrap().target(&own).unwrap().holders.len(), 1, "the deleted holder is gone");
}

#[tokio::test]
async fn without_the_module_the_reads_keep_nothing_for_discovery() {
    let mut d = Dep::new(
        &["inhouse"],
        settings(json!({"target": [
        {"name": "inhouse", "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": "inhouse"}}]})),
    )
    .await;
    for i in 0..5 {
        d.k.put_object(&d.acme, &format!("o{i}"), None);
        d.at(i * 10).await;
    }
    assert_eq!(d.targets(), vec!["inhouse".to_string()], "{:?}", d.other_alerts());
    let acme = d.acme.clone();
    assert!(d.shipped("inhouse", &acme) > 0);
    assert!(d.r().drone.as_mut().unwrap().take_reads().is_empty());
}
