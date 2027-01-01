use std::path::{Path, PathBuf};
use std::time::Duration;

use super::state::do_not_track;
use super::store::{open, seal};
use super::{DeviceClient, DeviceOptions};
use crate::core::{Props, uuid7};
use crate::hooks::BeforeSend;
use crate::identity::TestSink;

struct Dir(PathBuf);

impl Dir {
    fn new() -> Self {
        Self(std::env::temp_dir().join(format!("lc-device-{}", uuid7())))
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Nothing listens on port 1, so events stay queued.
fn offline(dir: &Path) -> DeviceOptions {
    DeviceOptions {
        host: "http://127.0.0.1:1".into(),
        app_dir: Some(dir.to_owned()),
        encrypt: false,
        timeout: Duration::from_millis(200),
        respect_do_not_track: false,
        ..DeviceOptions::default()
    }
}

fn sink_client(sink: &TestSink) -> DeviceClient {
    DeviceClient::new(
        "lc_pk_test",
        DeviceOptions {
            test_sink: Some(sink.clone()),
            respect_do_not_track: false,
            ..DeviceOptions::default()
        },
    )
}

#[test]
fn nothing_is_captured_or_written_before_opt_in() {
    let dir = Dir::new();
    let lc = DeviceClient::new("lc_pk_test", offline(&dir.0));
    lc.capture("early", Props::new());
    lc.identify("acct", Props::new(), Props::new());
    assert_eq!(lc.pending(), 0);
    assert!(lc.handshake().is_none());
    lc.shutdown(Duration::from_secs(1));
    assert!(!dir.0.exists());

    let sink = TestSink::new();
    let lc = sink_client(&sink);
    lc.capture("early", Props::new());
    assert!(sink.events().is_empty());
    lc.opt_in();
    lc.capture("later", Props::new());
    assert_eq!(sink.names(), ["$opt_in", "$consent_updated", "later"]);
}

#[test]
fn queue_and_identity_survive_a_restart() {
    let dir = Dir::new();
    let lc = DeviceClient::new("lc_pk_test", offline(&dir.0));
    lc.opt_in();
    lc.capture("kept", Props::new());
    let (id, queued) = (lc.distinct_id(), lc.pending());
    lc.shutdown(Duration::from_secs(1));
    let again = DeviceClient::new("lc_pk_test", offline(&dir.0));
    assert!(!again.is_opted_out());
    assert_eq!(again.distinct_id(), id);
    assert_eq!(again.pending(), queued);
}

#[test]
fn opt_out_then_reset_drops_the_queue_and_rotates_the_id() {
    let dir = Dir::new();
    let lc = DeviceClient::new("lc_pk_test", offline(&dir.0));
    lc.opt_in();
    lc.capture("queued", Props::new());
    let before = lc.distinct_id();
    lc.opt_out();
    lc.reset();
    assert_eq!(lc.pending(), 0);
    assert_ne!(lc.distinct_id(), before);
    assert!(!dir.0.join("data").exists());
    lc.capture("after", Props::new());
    assert_eq!(lc.pending(), 0);
    lc.shutdown(Duration::from_secs(1));
    assert!(DeviceClient::new("lc_pk_test", offline(&dir.0)).is_opted_out());
}

#[test]
fn identify_links_the_anonymous_id() {
    let sink = TestSink::new();
    let lc = sink_client(&sink);
    lc.opt_in();
    let anon = lc.distinct_id();
    sink.clear();
    lc.identify("acct-1", Props::new(), Props::new());
    let e = &sink.events()[0];
    assert_eq!(e["event"], "$identify");
    assert_eq!(e["distinct_id"], "acct-1");
    assert_eq!(e["properties"]["$anon_distinct_id"], anon);
}

#[test]
fn queue_is_capped_and_before_send_can_drop() {
    let dir = Dir::new();
    let lc = DeviceClient::new(
        "lc_pk_test",
        DeviceOptions {
            max_queue_size: 3,
            before_send: Some(BeforeSend::new(|e| (e["event"] != "secret").then_some(e))),
            ..offline(&dir.0)
        },
    );
    lc.opt_in();
    for _ in 0..5 {
        lc.capture("e", Props::new());
    }
    assert_eq!(lc.pending(), 3);
    let sink = TestSink::new();
    let lc = DeviceClient::new(
        "lc_pk_test",
        DeviceOptions {
            test_sink: Some(sink.clone()),
            respect_do_not_track: false,
            before_send: Some(BeforeSend::new(|e| (e["event"] != "secret").then_some(e))),
            ..DeviceOptions::default()
        },
    );
    lc.opt_in();
    lc.capture("secret", Props::new());
    assert!(!sink.names().contains(&"secret".to_owned()));
}

#[test]
fn local_flags_evaluate_without_a_server() {
    let sink = TestSink::new();
    let flag =
        serde_json::json!({"key": "on", "active": true, "conditions": [{"rollout_pct": 100}]});
    let lc = DeviceClient::new(
        "lc_pk_test",
        DeviceOptions {
            local_flags: vec![flag],
            test_sink: Some(sink.clone()),
            respect_do_not_track: false,
            ..DeviceOptions::default()
        },
    );
    lc.opt_in();
    sink.clear();
    assert!(lc.is_feature_enabled("on"));
    assert!(lc.is_feature_enabled("on"));
    assert_eq!(sink.names(), ["$feature_flag_called", "$exposure"]);
}

#[test]
fn sealed_data_needs_the_key() {
    let key = [7u8; 32];
    let sealed = seal(Some(&key), b"queue");
    assert!(!sealed.windows(5).any(|w| w == b"queue"));
    assert_eq!(open(Some(&key), &sealed).as_deref(), Some(&b"queue"[..]));
    assert_eq!(open(Some(&[8u8; 32]), &sealed), None);
    assert_eq!(open(None, &sealed), None);
    assert_eq!(
        open(None, &seal(None, b"queue")).as_deref(),
        Some(&b"queue"[..])
    );
}

#[test]
fn nothing_is_sent_or_fetched_in_the_background() {
    let server = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    server.set_nonblocking(true).expect("nonblocking");
    let addr = server.local_addr().expect("addr");
    let dir = Dir::new();
    let lc = DeviceClient::new(
        "lc_pk_test",
        DeviceOptions {
            host: format!("http://{addr}"),
            flush_at: 1,
            ..offline(&dir.0)
        },
    );
    lc.set_foreground(false);
    lc.opt_in();
    std::thread::sleep(Duration::from_millis(300));
    assert!(server.accept().is_err());
    lc.set_foreground(true);
    std::thread::sleep(Duration::from_millis(300));
    assert!(server.accept().is_ok());
}

#[test]
fn do_not_track_values() {
    assert!(do_not_track(Some("1")) && do_not_track(Some("TRUE")));
    assert!(!do_not_track(Some("0")) && !do_not_track(None));
}
