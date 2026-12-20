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
use std::collections::BTreeMap;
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
        let configs = Box::new(KernelConfig {
            source: source.clone(),
            layout: self.layout.clone(),
        });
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
            assert_eq!((t["status"].as_str(), t["origin"].as_str()), (Some("open"), Some("backup")));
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
    assert!(d.r.as_ref().unwrap().alerts().is_empty(), "{:?}", d.r.as_ref().unwrap().alerts());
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
