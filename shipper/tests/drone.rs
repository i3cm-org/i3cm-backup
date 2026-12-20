//! Flow tests of the drone in its deployment: token file, configuration from `GET /v1/drones/me`,
//! secrets, the rules of the way out, the volume. The kernel is the stand-in served over HTTP, the
//! targets are in memory.

use chrono::{DateTime, Duration, Utc};
use i3cm_shipper::config::Target;
use i3cm_shipper::deploy::{self, KernelConfig, Layout, Runner};
use i3cm_shipper::mock::{self, MockKernel};
use i3cm_shipper::source::HttpSource;
use i3cm_shipper::store::{MemStore, ObjectStore, S3Keys};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

const TOKEN: &str = "drone-token-1";
const CA: &[u8] = include_bytes!("support/test-ca.pem");

/// What the drone built a store with: target, keys, CA.
type Built = Arc<Mutex<Vec<(String, S3Keys, Option<Vec<u8>>)>>>;

struct Dep {
    dir: tempfile::TempDir,
    layout: Layout,
    k: Arc<MockKernel>,
    base: String,
    stores: Arc<Mutex<BTreeMap<String, Arc<MemStore>>>>,
    built: Built,
    r: Option<Runner>,
}

fn target(name: &str) -> Value {
    json!({"name": name, "encrypt": false, "s3": {"endpoint": "https://s3.example.org", "bucket": name}})
}

fn settings(targets: &[&str]) -> Value {
    json!({"instance": "demo", "target": targets.iter().map(|t| target(t)).collect::<Vec<_>>()})
}

fn creds(targets: &[&str]) -> String {
    let m: serde_json::Map<String, Value> = targets
        .iter()
        .map(|t| (t.to_string(), json!({"access_key": format!("AK-{t}"), "secret_key": format!("SK-{t}")})))
        .collect();
    Value::Object(m).to_string()
}

fn later(s: i64) -> DateTime<Utc> {
    Utc::now() + Duration::seconds(s)
}

impl Dep {
    /// A deployment: token file, secrets for `targets`, the drone's settings at the kernel.
    async fn new(targets: &[&str]) -> Dep {
        let dir = tempfile::tempdir().unwrap();
        let layout = Layout {
            data_dir: dir.path().join("data"),
            secrets_dir: dir.path().join("secrets"),
        };
        std::fs::create_dir_all(&layout.data_dir).unwrap();
        std::fs::create_dir_all(&layout.secrets_dir).unwrap();
        std::fs::write(dir.path().join("token"), TOKEN).unwrap();
        std::fs::write(layout.secret("s3-credentials"), creds(targets)).unwrap();
        std::fs::write(layout.secret("ca-bundle"), "").unwrap();
        std::fs::write(layout.secret("webhook"), "").unwrap();
        let k = MockKernel::new(TOKEN);
        k.set_drone("backup-1", settings(targets));
        let base = mock::serve(k.clone(), "127.0.0.1:0").await.unwrap();
        let mut d = Dep {
            dir,
            layout,
            k,
            base,
            stores: Arc::default(),
            built: Arc::default(),
            r: None,
        };
        d.start();
        d
    }

    fn token_file(&self) -> std::path::PathBuf {
        self.dir.path().join("token")
    }

    fn start(&mut self) {
        self.r = None;
        let source = Arc::new(HttpSource::new(&self.base, &self.token_file(), true).unwrap().with_reread(std::time::Duration::ZERO));
        let configs = Box::new(KernelConfig {
            source: source.clone(),
            layout: self.layout.clone(),
        });
        let (stores, built) = (self.stores.clone(), self.built.clone());
        let factory: deploy::Stores = Box::new(move |t: &Target, keys: &S3Keys, ca: Option<&[u8]>| {
            built.lock().unwrap().push((t.name.clone(), keys.clone(), ca.map(<[u8]>::to_vec)));
            let s = stores.lock().unwrap().entry(t.name.clone()).or_insert_with(|| Arc::new(MemStore::new(true))).clone();
            Ok(s as Arc<dyn ObjectStore>)
        });
        self.r = Some(Runner::new(self.layout.clone(), source, configs, factory).unwrap());
    }

    fn r(&mut self) -> &mut Runner {
        self.r.as_mut().unwrap()
    }

    async fn tick(&mut self, now: DateTime<Utc>) -> std::time::Duration {
        self.r().tick(now).await.unwrap()
    }

    fn targets(&mut self) -> Vec<String> {
        self.r()
            .drone
            .as_ref()
            .map(|d| d.shippers.iter().map(|s| s.name().to_string()).collect())
            .unwrap_or_default()
    }

    fn shipped(&mut self, t: &str, tenant: &str) -> i64 {
        let d = self.r().drone.as_mut().unwrap();
        d.shipper(t).unwrap().cur.as_ref().unwrap().st.chains[tenant].shipped_seq
    }

    fn drone_alert(&self, id: &str, target: &str) -> bool {
        self.r.as_ref().unwrap().alerts().iter().any(|a| a.id == id && a.target == target)
    }

    fn secret(&self, name: &str, v: impl AsRef<[u8]>) {
        std::fs::write(self.layout.secret(name), v).unwrap();
    }
}

#[tokio::test]
async fn drone_waits_for_its_token_and_then_ships() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    // the token is not there yet: an empty file, then none; the drone waits and asks nothing
    std::fs::write(d.token_file(), "").unwrap();
    d.start();
    assert_eq!(d.tick(later(0)).await, deploy::WAIT_SHORT);
    std::fs::remove_file(d.token_file()).unwrap();
    assert_eq!(d.tick(later(5)).await, deploy::WAIT_SHORT);
    assert!(d.r().drone.is_none());
    assert!(d.k.counters().me.is_empty() && d.k.counters().tenants == 0);
    assert!(d.r().alerts().is_empty(), "waiting for the token is no alert");
    // the token comes: the configuration is read, the targets are built and shipped to
    std::fs::write(d.token_file(), TOKEN).unwrap();
    d.tick(later(60)).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert_eq!(d.shipped("inhouse", &a), 1);
    let built = d.built.lock().unwrap().clone();
    assert_eq!(built.len(), 1);
    assert_eq!(
        built[0].1,
        S3Keys {
            access_key: "AK-inhouse".into(),
            secret_key: "SK-inhouse".into()
        }
    );
    assert_eq!(built[0].2, None, "an empty ca-bundle is no own CA");
    // the drone's name is the deployment's when the settings give none
    assert_eq!(d.r().config.as_ref().unwrap().drone_name(), "backup-1");
    let status: Value = serde_json::from_slice(&std::fs::read(d.layout.status_file()).unwrap()).unwrap();
    assert_eq!(status["drone"], "backup-1");
    assert_eq!(status["targets"], json!(["inhouse"]));
}

/// A clock and a sleep that only move the clock, with the pauses they were asked for.
type Clock = Arc<Mutex<DateTime<Utc>>>;

fn fake_time(start: DateTime<Utc>) -> (Clock, Arc<Mutex<Vec<u64>>>) {
    (Arc::new(Mutex::new(start)), Arc::default())
}

#[tokio::test]
async fn refused_token_waits_120_s_then_exit_4() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    assert_eq!(d.shipped("inhouse", &a), 1);
    // the kernel refuses the token and no new file comes
    *d.k.token.lock().unwrap() = "rotated".into();
    let (clock, slept) = fake_time(later(61));
    let (c, s) = (clock.clone(), slept.clone());
    let code = deploy::run(
        d.r(),
        || *c.lock().unwrap(),
        |p| {
            *clock.lock().unwrap() += Duration::from_std(p).unwrap();
            s.lock().unwrap().push(p.as_secs());
            async {}
        },
        Some(later(7200)),
        &|| false,
    )
    .await;
    assert_eq!(code, Some(deploy::EXIT_TOKEN_REFUSED));
    let waits = slept.lock().unwrap().clone();
    assert_eq!(waits[waits.len() - 11..], deploy::TOKEN_WAIT, "{waits:?}");
    assert_eq!(deploy::TOKEN_WAIT.iter().sum::<u64>(), 120);
}

#[tokio::test]
async fn refused_token_goes_on_with_a_new_token_file() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    *d.k.token.lock().unwrap() = "rotated".into();
    let (clock, slept) = fake_time(later(61));
    let start = *clock.lock().unwrap();
    let (c, s) = (clock.clone(), slept.clone());
    let file = d.token_file();
    let k = d.k.clone();
    let code = deploy::run(
        d.r(),
        || *c.lock().unwrap(),
        |p| {
            *clock.lock().unwrap() += Duration::from_std(p).unwrap();
            let mut s = s.lock().unwrap();
            s.push(p.as_secs());
            // the new token comes during the wait (after 1 + 2 + 4 s)
            if s.len() == 3 {
                std::fs::write(&file, "rotated").unwrap();
                k.put_object(&a, "y", None);
            }
            async {}
        },
        Some(start + Duration::seconds(300)),
        &|| false,
    )
    .await;
    assert_eq!(code, None, "the drone went on");
    assert_eq!(d.shipped("inhouse", &a), 2);
}

#[tokio::test]
async fn refused_account_ends_at_once_with_exit_3() {
    let mut d = Dep::new(&["inhouse"]).await;
    d.tick(later(0)).await;
    d.k.faults().refuse = Some((401, "auth.account_inactive".into()));
    d.k.faults().refuse_count = 10;
    let (clock, slept) = fake_time(later(1));
    let c = clock.clone();
    let s = slept.clone();
    let code = deploy::run(
        d.r(),
        || *c.lock().unwrap(),
        |p| {
            *clock.lock().unwrap() += Duration::from_std(p).unwrap();
            s.lock().unwrap().push(p.as_secs());
            async {}
        },
        Some(later(3600)),
        &|| false,
    )
    .await;
    assert_eq!(code, Some(deploy::EXIT_AUTH_REFUSED));
    assert!(slept.lock().unwrap().is_empty(), "no wait for a new token");
}

#[tokio::test]
async fn new_token_is_confirmed_and_a_broken_one_goes_back() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(0)).await;
    // half a token in the file: taken, refused at the confirmation, the previous token goes on
    std::fs::write(d.token_file(), "drone-tok").unwrap();
    d.k.put_object(&a, "y", None);
    d.r().reload_config();
    d.tick(later(60)).await;
    assert!(d.k.counters().me.iter().any(|t| t == "drone-tok"), "confirmed with GET /v1/drones/me");
    assert_eq!(d.shipped("inhouse", &a), 2, "the round went on with the previous token");
    assert!(!d.r().source.token_pending());
    // the whole new token: taken and confirmed
    *d.k.token.lock().unwrap() = "drone-token-2".into();
    std::fs::write(d.token_file(), "drone-token-2").unwrap();
    d.k.put_object(&a, "z", None);
    d.tick(later(120)).await;
    assert_eq!(d.shipped("inhouse", &a), 3);
    assert!(!d.r().source.token_pending());
    // a line end at the end of the file is no part of the token
    std::fs::write(d.token_file(), "drone-token-2\n").unwrap();
    d.k.put_object(&a, "w", None);
    d.tick(later(180)).await;
    assert_eq!(d.shipped("inhouse", &a), 4);
}

#[tokio::test]
async fn configuration_from_the_kernel_invalid_keeps_the_running_one() {
    let mut d = Dep::new(&["inhouse"]).await;
    d.tick(later(0)).await;
    assert_eq!(d.r().config.as_ref().unwrap().poll().as_secs(), 10, "profile fast");
    // an unknown key: refused, the running configuration stays
    let mut bad = settings(&["inhouse"]);
    bad["colour"] = json!("blue");
    d.k.set_drone("backup-1", bad);
    d.tick(later(61)).await;
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.targets(), vec!["inhouse"]);
    let detail = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").unwrap().detail.clone();
    assert!(detail.contains("colour") && detail.contains("stays"), "{detail}");
    // not read again before a minute has passed
    let me = d.k.counters().me.len();
    d.tick(later(90)).await;
    assert_eq!(d.k.counters().me.len(), me);
    // a changed, valid configuration is taken; the alert is cleared
    let mut good = settings(&["inhouse"]);
    good["profile"] = json!("remote");
    good["drone"] = json!("offsite-1");
    d.k.set_drone("backup-1", good);
    d.tick(later(122)).await;
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
    let cfg = d.r().config.clone().unwrap();
    assert_eq!((cfg.poll().as_secs(), cfg.drone_name().as_str()), (300, "offsite-1"));
    // settings that are no object, places that are fixed, missing settings
    for bad in [json!("x"), json!({"instance": "demo", "state_dir": "/elsewhere"}), Value::Null] {
        d.k.set_drone("backup-1", bad);
        d.tick(later(200)).await;
        d.r().reload_config();
        d.tick(later(201)).await;
        assert!(d.drone_alert("backup.config_invalid", "drone"));
        assert_eq!(d.r().config.as_ref().unwrap().poll().as_secs(), 300, "unchanged");
    }
    // an account that is no drone
    *d.k.drone.lock().unwrap() = None;
    d.r().reload_config();
    d.tick(later(300)).await;
    assert!(d.drone_alert("backup.config_invalid", "drone"));
}

#[tokio::test]
async fn invalid_configuration_at_start_runs_nothing() {
    let mut d = Dep::new(&["inhouse"]).await;
    let mut bad = settings(&["inhouse"]);
    bad["target"][0]["s3"]["access_key_file"] = json!("/a");
    d.k.set_drone("backup-1", bad);
    d.start();
    assert_eq!(d.tick(later(0)).await, deploy::CONFIG_EVERY);
    assert!(d.r().drone.is_none());
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.k.counters().tenants, 0);
}

#[tokio::test]
async fn secrets_decide_which_targets_run() {
    let mut d = Dep::new(&["inhouse", "offsite"]).await;
    d.secret("s3-credentials", creds(&["inhouse"]));
    d.start();
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    // a target without keys is not ready; the other runs
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert!(d.drone_alert("backup.target_not_ready", "offsite"));
    assert_eq!(d.shipped("inhouse", &a), 1);
    // keys with another bucket than the target: not used
    d.secret(
        "s3-credentials",
        json!({"inhouse": {"access_key": "AK-inhouse", "secret_key": "SK-inhouse"},
               "offsite": {"access_key": "AK2", "secret_key": "SK2", "endpoint": "https://s3.example.org", "bucket": "other"}})
        .to_string(),
    );
    d.tick(later(121)).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    let r = d.r.as_ref().unwrap();
    assert!(r.not_ready["offsite"].contains("bucket"), "{:?}", r.not_ready);
    // matching endpoint and bucket: both run, the alert is cleared
    d.secret(
        "s3-credentials",
        json!({"inhouse": {"access_key": "AK-inhouse", "secret_key": "SK-inhouse"},
               "offsite": {"access_key": "AK2", "secret_key": "SK2", "endpoint": "https://S3.example.org/", "bucket": "offsite"}})
        .to_string(),
    );
    d.tick(later(182)).await;
    assert_eq!(d.targets(), vec!["inhouse", "offsite"]);
    assert!(!d.drone_alert("backup.target_not_ready", "offsite"));
    assert_eq!(d.shipped("offsite", &a), 1);
    assert_eq!(d.shipped("inhouse", &a), 1, "the running target went on where it was");
    // a malformed secret: the configuration in effect stays, and the alert names no value
    d.secret("s3-credentials", r#"{"inhouse": {"access_key": "AK", "secret_key": "XSECRETX", "region": "x"}}"#);
    d.tick(later(243)).await;
    assert_eq!(d.targets(), vec!["inhouse", "offsite"]);
    let a = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").map(|a| a.detail.clone()).unwrap();
    assert!(a.contains("s3-credentials") && !a.contains("XSECRETX"), "{a}");
}

#[tokio::test]
async fn tenant_targets_need_endpoint_and_bucket_in_their_keys() {
    let mut d = Dep::new(&["acme-own"]).await;
    let a = d.k.add_tenant("acme");
    let mut s = settings(&["acme-own"]);
    s["target"][0]["scope"] = json!("tenant");
    s["target"][0]["tenant"] = json!(a);
    d.k.set_drone("backup-1", s);
    d.tick(later(0)).await;
    assert!(d.targets().is_empty());
    assert!(d.r.as_ref().unwrap().not_ready["acme-own"].contains("endpoint and bucket"));
    d.secret(
        "s3-credentials",
        json!({"acme-own": {"access_key": "AK", "secret_key": "SK", "endpoint": "https://s3.example.org", "bucket": "acme-own"}}).to_string(),
    );
    d.tick(later(61)).await;
    assert_eq!(d.targets(), vec!["acme-own"]);
}

#[tokio::test]
async fn the_way_out_is_https_names_on_port_443() {
    let mut d = Dep::new(&["inhouse"]).await;
    d.tick(later(0)).await;
    let mut t = 0;
    for (endpoint, why) in [
        ("http://s3.example.org", "only https://"),
        ("https://192.0.2.10", "IP address"),
        ("https://[2001:db8::1]", "IP address"),
        ("https://s3.example.org:9000", "port 9000"),
        ("https://minio", "full host name"),
    ] {
        let mut s = settings(&["inhouse"]);
        s["target"][0]["s3"]["endpoint"] = json!(endpoint);
        d.k.set_drone("backup-1", s);
        t += 61;
        d.tick(later(t)).await;
        let a = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").map(|a| a.detail.clone());
        assert!(a.as_ref().is_some_and(|a| a.contains(why)), "{endpoint}: {a:?}");
        assert_eq!(d.r().config.as_ref().unwrap().targets[0].s3.endpoint, "https://s3.example.org", "unchanged");
    }
    // port 443 given on its own is the same
    let mut s = settings(&["inhouse"]);
    s["target"][0]["s3"]["endpoint"] = json!("https://s3.example.org:443");
    d.k.set_drone("backup-1", s);
    t += 61;
    d.tick(later(t)).await;
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
    // the webhook too, from the settings or from the secret
    for (hook, secret, why) in [
        ("http://hooks.example.org/x", "", "only https://"),
        ("https://hooks.example.org:8443/x", "", "port 8443"),
        ("", "http://hooks.example.org/t0ken", "only https://"),
        ("", "https://hooks.example.org:99999/t0ken", "not valid"),
    ] {
        let mut s = settings(&["inhouse"]);
        if !hook.is_empty() {
            s["alerts"] = json!({"webhook": hook});
        }
        d.k.set_drone("backup-1", s);
        d.secret("webhook", secret);
        t += 61;
        d.tick(later(t)).await;
        let a = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").map(|a| a.detail.clone());
        assert!(a.as_ref().is_some_and(|a| a.contains(why) && !a.contains("t0ken")), "{hook} {secret}: {a:?}");
        let status = std::fs::read_to_string(d.layout.status_file()).unwrap();
        assert!(!status.contains("t0ken"));
        assert_eq!(d.r().config.as_ref().unwrap().alerts.webhook, None);
    }
    // a webhook from the secret replaces the one of the settings
    let mut s = settings(&["inhouse"]);
    s["alerts"] = json!({"webhook": "https://hooks.example.org/a"});
    d.k.set_drone("backup-1", s);
    d.secret("webhook", "https://hooks.example.org/with-token\n");
    t += 61;
    d.tick(later(t)).await;
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.r().config.as_ref().unwrap().alerts.webhook.as_deref(), Some("https://hooks.example.org/with-token"));
}

#[tokio::test]
async fn ca_bundle_empty_present_or_broken() {
    let mut d = Dep::new(&["inhouse"]).await;
    d.tick(later(0)).await;
    assert_eq!(d.built.lock().unwrap().last().unwrap().2, None);
    // an own CA: the targets are built with it, beside the roots of the image
    d.secret("ca-bundle", CA);
    d.tick(later(61)).await;
    assert_eq!(d.built.lock().unwrap().last().unwrap().2.as_deref(), Some(CA));
    assert_eq!(d.r().config.as_ref().unwrap().ca_pem.as_deref(), Some(CA));
    // something that is no certificate: the configuration in effect stays
    let n = d.built.lock().unwrap().len();
    d.secret("ca-bundle", "-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n");
    d.tick(later(122)).await;
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.built.lock().unwrap().len(), n, "nothing rebuilt");
    assert_eq!(d.r().config.as_ref().unwrap().ca_pem.as_deref(), Some(CA));
    // empty again: no own CA
    d.secret("ca-bundle", "\n");
    d.tick(later(183)).await;
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.built.lock().unwrap().last().unwrap().2, None);
}

#[tokio::test]
async fn config_toml_on_the_volume_is_not_read() {
    let mut d = Dep::new(&["inhouse"]).await;
    std::fs::write(d.layout.config_toml(), "instance = \"elsewhere\"\n").unwrap();
    d.tick(later(0)).await;
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.r().config.as_ref().unwrap().instance, "demo");
    assert_eq!(d.targets(), vec!["inhouse"]);
    std::fs::remove_file(d.layout.config_toml()).unwrap();
    d.tick(later(10)).await;
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
}

#[tokio::test]
async fn signing_key_is_created_once_on_the_volume() {
    let mut d = Dep::new(&["inhouse"]).await;
    let first = d.r().signing_public.clone();
    assert!(d.layout.signing_key().exists());
    d.tick(later(0)).await;
    let status: Value = serde_json::from_slice(&std::fs::read(d.layout.status_file()).unwrap()).unwrap();
    assert_eq!(status["signing_key"], json!(first));
    // a restart keeps it
    d.start();
    assert_eq!(d.r().signing_public, first);
    // after a round the key on the volume is still the same
    d.tick(later(60)).await;
    let key = i3cm_shipper::crypto::SigningKey::read(&d.layout.signing_key()).unwrap();
    assert_eq!(key.public_hex(), first);
    // nothing is written outside the volume
    let mut outside: Vec<String> = std::fs::read_dir(d.dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
        .collect();
    outside.sort();
    assert_eq!(outside, vec!["data", "secrets", "token"]);
}

#[tokio::test]
async fn stop_signal_ends_between_rounds_with_exit_0() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    let (clock, slept) = fake_time(later(60));
    let (c, s) = (clock.clone(), slept.clone());
    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let st = stop.clone();
    let code = deploy::run(
        d.r(),
        || *c.lock().unwrap(),
        |p| {
            *clock.lock().unwrap() += Duration::from_std(p).unwrap();
            s.lock().unwrap().push(p.as_secs());
            // the signal comes during the pause after the first round
            st.store(true, std::sync::atomic::Ordering::SeqCst);
            async {}
        },
        None,
        &|| stop.load(std::sync::atomic::Ordering::SeqCst),
    )
    .await;
    assert_eq!(code, Some(0));
    assert_eq!(slept.lock().unwrap().len(), 1, "one round, then the end");
    assert_eq!(d.shipped("inhouse", &a), 1, "the round was whole");
    // the targets are let go: a new drone takes them at once
    d.start();
    d.tick(later(120)).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
}

#[tokio::test]
async fn a_round_that_hangs_on_the_kernel_is_cut_off_after_the_grace() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    assert_eq!(d.shipped("inhouse", &a), 1);
    // the kernel stops answering in the middle of the work; the stop signal comes meanwhile
    d.k.put_object(&a, "y", None);
    d.k.faults().hang = true;
    let (tx, rx) = tokio::sync::watch::channel(false);
    let stopped = {
        let rx = rx.clone();
        move || *rx.borrow()
    };
    let asked = d.k.counters().backup_requests();
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        let _ = tx.send(true);
        std::future::pending::<()>().await;
    });
    let t = std::time::Instant::now();
    let t0 = later(61);
    let r = d.r.as_mut().unwrap();
    let out = deploy::within_grace(deploy::run(r, move || t0, tokio::time::sleep, None, &stopped), rx, std::time::Duration::from_millis(500)).await;
    let took = t.elapsed();
    assert!(out.is_none(), "cut off, not ended by itself: {out:?}");
    assert!(d.k.counters().backup_requests() > asked, "the round was waiting on the kernel");
    assert!(
        took >= std::time::Duration::from_millis(700) && took < std::time::Duration::from_secs(5),
        "signal after 0.3 s, then 0.5 s grace: {took:?}"
    );
    // dropping the runner lets go of the target's lock at once
    d.r = None;
    let lock = d.layout.state_dir().join(format!("t-{}.lock", i3cm_shipper::keys::target_hash("inhouse")));
    let f = std::fs::OpenOptions::new().write(true).open(&lock).unwrap();
    f.try_lock().expect("the lock is free after the cut-off");
    drop(f);
    // the state is whole: a new drone goes on from what was confirmed
    d.k.faults().hang = false;
    d.start();
    d.tick(later(180)).await;
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert_eq!(d.shipped("inhouse", &a), 2);
}

#[tokio::test]
async fn a_configuration_the_drone_cannot_build_keeps_the_running_one() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    assert_eq!(d.shipped("inhouse", &a), 1);
    // its own signing key as a key of acknowledgements: refused before anything is let go
    let mut s = settings(&["inhouse"]);
    s["trusted_ack_keys"] = json!([d.r().signing_public.clone()]);
    d.k.set_drone("backup-1", s);
    d.tick(later(121)).await;
    let detail = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").unwrap().detail.clone();
    assert!(detail.contains("trusted_ack_keys") && detail.contains("stays"), "{detail}");
    assert_eq!(d.targets(), vec!["inhouse"]);
    // a new target whose lock another process holds: building fails, the drone in effect is built again
    d.secret("s3-credentials", creds(&["inhouse", "offsite"]));
    d.k.set_drone("backup-1", settings(&["inhouse", "offsite"]));
    let lock = d.layout.state_dir().join(format!("t-{}.lock", i3cm_shipper::keys::target_hash("offsite")));
    let held = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock).unwrap();
    held.try_lock().unwrap();
    d.k.put_object(&a, "y", None);
    d.tick(later(182)).await;
    let detail = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").unwrap().detail.clone();
    assert!(detail.contains("locked") && detail.contains("stays"), "{detail}");
    assert_eq!(d.targets(), vec!["inhouse"]);
    assert_eq!(d.shipped("inhouse", &a), 2, "the drone in effect goes on");
    assert_eq!(d.r().config.as_ref().unwrap().targets.len(), 1);
    assert!(detail.contains("tried again not before"), "{detail}");
    // the same configuration is not built again at the next readings: the drone in effect keeps
    // its targets and goes on, the alert stays
    let builds = d.built.lock().unwrap().len();
    d.k.put_object(&a, "z", None);
    d.tick(later(243)).await;
    assert_eq!(d.built.lock().unwrap().len(), builds, "no teardown and rebuild every minute");
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.shipped("inhouse", &a), 3);
    // the lock is free again; the configuration is tried again when its time comes (5 minutes)
    drop(held);
    d.tick(later(304)).await;
    assert_eq!(d.built.lock().unwrap().len(), builds);
    assert_eq!(d.targets(), vec!["inhouse"]);
    d.tick(later(182 + 301)).await;
    assert_eq!(d.targets(), vec!["inhouse", "offsite"]);
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
}

#[tokio::test]
async fn a_changed_configuration_is_tried_at_once_and_the_failed_one_waits_longer() {
    let mut d = Dep::new(&["inhouse"]).await;
    let a = d.k.add_tenant("acme");
    d.k.put_object(&a, "x", None);
    d.tick(later(60)).await;
    d.secret("s3-credentials", creds(&["inhouse", "offsite"]));
    d.k.set_drone("backup-1", settings(&["inhouse", "offsite"]));
    let lock = d.layout.state_dir().join(format!("t-{}.lock", i3cm_shipper::keys::target_hash("offsite")));
    let held = std::fs::OpenOptions::new().create(true).truncate(false).write(true).open(&lock).unwrap();
    held.try_lock().unwrap();
    d.tick(later(121)).await;
    let builds = d.built.lock().unwrap().len();
    // the settings change: tried at once (it still fails: the lock is held)
    let mut s = settings(&["inhouse", "offsite"]);
    s["poll_interval"] = json!("30s");
    d.k.set_drone("backup-1", s.clone());
    d.tick(later(182)).await;
    assert!(d.built.lock().unwrap().len() > builds, "a changed configuration is tried at once");
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.targets(), vec!["inhouse"]);
    // a second failure of the same configuration: tried again after 5 minutes, then after 10
    let builds = d.built.lock().unwrap().len();
    d.tick(later(182 + 301)).await;
    let after_second = d.built.lock().unwrap().len();
    assert!(after_second > builds, "tried again after 5 minutes");
    d.tick(later(182 + 301 + 301)).await;
    assert_eq!(d.built.lock().unwrap().len(), after_second, "the next wait is 10 minutes");
    let detail = d.r().alerts().iter().find(|a| a.id == "backup.config_invalid").unwrap().detail.clone();
    assert!(detail.contains("locked") && detail.contains("stays"), "{detail}");
    // a change of the secrets counts as well: the lock is free, the new keys are taken at once
    drop(held);
    let mut c: Value = serde_json::from_str(&creds(&["inhouse", "offsite"])).unwrap();
    c["offsite"]["secret_key"] = json!("SK-offsite-new");
    d.secret("s3-credentials", c.to_string());
    d.tick(later(182 + 301 + 362)).await;
    assert_eq!(d.targets(), vec!["inhouse", "offsite"]);
    assert!(!d.drone_alert("backup.config_invalid", "drone"));
}

#[tokio::test]
async fn webhook_of_the_secret_serves_before_a_valid_configuration() {
    let mut d = Dep::new(&["inhouse"]).await;
    let mut bad = settings(&["inhouse"]);
    bad["colour"] = json!("blue");
    d.k.set_drone("backup-1", bad);
    d.secret("webhook", "https://hooks.example.org/with-token");
    d.start();
    d.tick(later(0)).await;
    assert!(d.r().drone.is_none());
    assert!(d.drone_alert("backup.config_invalid", "drone"));
    assert_eq!(d.r().webhook(), Some("https://hooks.example.org/with-token"));
    assert!(d.r().alert_log().iter().any(|e| e["alert"]["id"] == "backup.config_invalid"));
}

#[tokio::test]
async fn line_limit_follows_the_buffer_budget() {
    let mut d = Dep::new(&["inhouse"]).await;
    d.tick(later(0)).await;
    assert_eq!(d.r().source.line_max() as u64, deploy::DRONE_LINE_MAX, "half of 128 MiB, at most 16 MiB");
    let mut s = settings(&["inhouse"]);
    s["buffer_budget"] = json!("16MiB");
    d.k.set_drone("backup-1", s);
    d.tick(later(61)).await;
    assert_eq!(d.r().source.line_max(), 8 << 20);
}

fn set_egress(d: &Dep, hosts: Option<Value>) {
    let mut g = d.k.drone.lock().unwrap();
    let e = g.as_mut().unwrap();
    match hosts {
        Some(h) => e["config"]["egressHosts"] = h,
        None => {
            e["config"].as_object_mut().unwrap().remove("egressHosts");
        }
    }
}

#[tokio::test]
async fn egress_names_are_checked_as_a_warning() {
    let mut d = Dep::new(&["inhouse"]).await;
    let mut t = 0;
    // named, also with port 443, upper case or a dot at the end: no warning
    for list in [json!(["s3.example.org"]), json!(["S3.example.org:443"]), json!(["s3.example.org.", "other.example.org"])] {
        set_egress(&d, Some(list.clone()));
        d.r().reload_config();
        t += 1;
        d.tick(later(t)).await;
        assert!(d.r().warnings.is_empty(), "{list}: {:?}", d.r().warnings);
        assert_eq!(d.targets(), vec!["inhouse"]);
    }
    // not named, or an empty list: a warning, the target still runs (the approval is not visible)
    for list in [json!(["other.example.org"]), json!([])] {
        set_egress(&d, Some(list.clone()));
        d.r().reload_config();
        t += 1;
        d.tick(later(t)).await;
        let w = d.r().warnings.clone();
        assert!(w.len() == 1 && w[0].contains("s3.example.org"), "{list}: {w:?}");
        assert_eq!(d.targets(), vec!["inhouse"]);
        let status: Value = serde_json::from_slice(&std::fs::read(d.layout.status_file()).unwrap()).unwrap();
        assert_eq!(status["warnings"].as_array().unwrap().len(), 1);
    }
    // no list: nothing to check
    set_egress(&d, None);
    d.r().reload_config();
    d.tick(later(t + 1)).await;
    assert!(d.r().warnings.is_empty());
}
