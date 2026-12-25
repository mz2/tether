//! The `tether` command against a running relay (TETHER_RELAY_URL, default
//! http://127.0.0.1:6420):
//!
//!   cargo test -p tether-client --features cli --test cli -- --ignored

use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

fn relay() -> String {
    std::env::var("TETHER_RELAY_URL").unwrap_or_else(|_| "http://127.0.0.1:6420".into())
}

fn room(prefix: &str) -> String {
    let t = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("cli-{prefix}-{t}")
}

fn tether(args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_tether"))
        .arg("--relay")
        .arg(relay())
        .args(args)
        .output()
        .expect("run tether")
}

fn get(room: &str, path: &str) -> Option<Value> {
    let out = tether(&["get", room, path]);
    out.status
        .success()
        .then(|| serde_json::from_slice(&out.stdout).expect("get prints JSON"))
}

fn put(room: &str, path: &str, value: Value) {
    let out = tether(&["put", room, path, &value.to_string()]);
    assert!(
        out.status.success(),
        "put failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
fn put_then_get_round_trips_json() {
    let r = room("roundtrip");
    let v = json!({"by": "mz2", "n": 3, "ok": true, "tags": ["a", "b"], "more": {"deep": null}});
    put(&r, "claims.AIML-171", v.clone());
    assert_eq!(get(&r, "claims.AIML-171"), Some(v.clone()));
    assert_eq!(get(&r, "claims"), Some(json!({"AIML-171": v})));
}

#[test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
fn put_replaces_an_object_and_a_value() {
    let r = room("replace");
    put(&r, "x.y", json!({"a": 1, "b": 2}));
    put(&r, "x.y", json!({"c": 3}));
    assert_eq!(get(&r, "x.y"), Some(json!({"c": 3})));
    put(&r, "x.y", json!("plain"));
    assert_eq!(get(&r, "x.y"), Some(json!("plain")));
    put(&r, "x.y.z", json!(1)); // a map now stands where the value was
    assert_eq!(get(&r, "x.y"), Some(json!({"z": 1})));
}

#[test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
fn concurrent_writers_creating_one_path_both_keep_their_entries() {
    let r = room("concurrent");
    let spawn = |key: &str, status: &str| {
        Command::new(env!("CARGO_BIN_EXE_tether"))
            .args([
                "--relay",
                &relay(),
                "put",
                &r,
                &format!("agents.theia.{key}"),
            ])
            .arg(json!({"status": status}).to_string())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap()
    };
    let (mut a, mut b) = (spawn("t8", "working"), spawn("t9", "idle"));
    assert!(a.wait().unwrap().success() && b.wait().unwrap().success());
    assert_eq!(
        get(&r, "agents.theia"),
        Some(json!({"t8": {"status": "working"}, "t9": {"status": "idle"}}))
    );
}

#[test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
fn delete_removes_and_get_of_nothing_exits_1() {
    let r = room("delete");
    put(&r, "claims.a", json!("x"));
    assert!(tether(&["delete", &r, "claims.a"]).status.success());
    let out = tether(&["get", &r, "claims.a"]);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
}

#[test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
fn watch_prints_the_value_after_each_change() {
    let r = room("watch");
    put(&r, "claims.a", json!(1));
    let mut w = Command::new(env!("CARGO_BIN_EXE_tether"))
        .args(["--relay", &relay(), "watch", &r, "claims"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(1000));
    put(&r, "claims.b", json!(2));
    assert!(tether(&["delete", &r, "claims.a"]).status.success());
    std::thread::sleep(Duration::from_millis(1000));
    w.kill().unwrap();
    let out = w.wait_with_output().unwrap();
    let lines: Vec<Value> = String::from_utf8_lossy(&out.stdout)
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        lines,
        vec![json!({"a": 1}), json!({"a": 1, "b": 2}), json!({"b": 2})]
    );
}

#[test]
fn bad_paths_are_refused_without_a_relay() {
    let out = tether(&["put", "r", "nokey", "1"]);
    assert!(!out.status.success());
    let out = tether(&["put", "r", "a..b", "1"]);
    assert!(!out.status.success());
}

#[test]
#[ignore = "needs a running relay"]
fn stdin_snapshot_prunes_only_its_host() {
    use std::io::Write;
    let r = room("publisher");
    put(
        &r,
        "sessions.one",
        json!({"t1": {"status":"idle"}, "t2": {}}),
    );
    put(&r, "sessions.two.t1", json!({"status":"working"}));
    put(&r, "agents.one.t2", json!({"task":"keep"}));
    let mut child = Command::new(env!("CARGO_BIN_EXE_tether"))
        .args(["--relay", &relay(), "put", &r, "sessions.one", "-"])
        .stdin(Stdio::piped())
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(br#"{"t1":{"status":"idle"}}"#)
        .unwrap();
    assert!(child.wait().unwrap().success());
    assert_eq!(
        get(&r, "sessions"),
        Some(json!({
            "one":{"t1":{"status":"idle"}}, "two":{"t1":{"status":"working"}}
        }))
    );
    assert_eq!(get(&r, "agents.one.t2.task"), Some(json!("keep")));
}

#[test]
#[ignore = "needs a running relay"]
fn stream_replaces_one_path_and_preserves_remote_changes() {
    use std::io::{BufRead, BufReader, Write};
    let r = room("stream");
    let mut child = Command::new(env!("CARGO_BIN_EXE_tether"))
        .args(["--relay", &relay(), "stream", &r, "sessions.one"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut input = child.stdin.take().unwrap();
    let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
    writeln!(input, "{}", json!({"t1": "working"})).unwrap();
    assert_eq!(output.next().unwrap().unwrap(), r#"{"sent":1}"#);
    put(&r, "agents.two.t2", json!({"task":"keep"}));
    assert_eq!(get(&r, "sessions.one.t1"), Some(json!("working")));
    writeln!(input, "{}", json!({"t3": "idle"})).unwrap();
    assert_eq!(output.next().unwrap().unwrap(), r#"{"sent":2}"#);
    drop(input);
    assert!(child.wait().unwrap().success());
    assert_eq!(get(&r, "sessions.one"), Some(json!({"t3":"idle"})));
    assert_eq!(get(&r, "agents.two.t2.task"), Some(json!("keep")));
}

#[test]
fn application_credentials_are_bound_to_one_https_origin() {
    let path = std::env::temp_dir().join(room("credentials"));
    for (origin, other, reason) in [
        (
            "https://relay.example",
            "https://other.example",
            "different relay",
        ),
        (
            "http://relay.example",
            "http://relay.example",
            "HTTPS origin",
        ),
        (
            "https://relay.example/path",
            "https://relay.example/path",
            "HTTPS origin",
        ),
    ] {
        std::fs::write(
            &path,
            json!({"relay": origin, "token":"private-test-token"}).to_string(),
        )
        .unwrap();
        let out = Command::new(env!("CARGO_BIN_EXE_tether"))
            .env("TETHER_CREDENTIALS_FILE", &path)
            .args(["--relay", other, "get", "demo"])
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
        let err = String::from_utf8_lossy(&out.stderr);
        assert!(err.contains(reason), "{err}");
        assert!(!err.contains("private-test-token"));
    }
    std::fs::remove_file(path).unwrap();
}
