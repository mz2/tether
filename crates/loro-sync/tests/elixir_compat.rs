//! Compatibility tests for the Elixir sync server.
//!
//! These tests verify that the Elixir port of the sync server implements the
//! exact same RivetKit wire protocol as the TypeScript original. They exercise
//! the same code paths as `rivetkit_integration.rs` but against the Elixir
//! server started via `mix run`.
//!
//! Run with:
//!   ELIXIR_SYNC_SERVER_URL=http://127.0.0.1:6420 \
//!     cargo test -p loro-sync --features native --test elixir_compat -- --test-threads=1
//!
//! The server must be started externally before running these tests.
//! In CI, the workflow starts the server as a background service.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use loro::LoroDoc;
use loro_sync::transport::native::NativeTransport;
use loro_sync::transport::{Transport, TransportMessage};
use loro_sync::SyncError;

fn server_endpoint() -> String {
    std::env::var("ELIXIR_SYNC_SERVER_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:6420".to_string())
}

// ─── Inlined RivetKit resolution (for Elixir compat tests only) ─────────────

async fn resolve_gateway_ws_url(base_url: &str, room_name: &str) -> Result<String, SyncError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let http_url = if let Some(rest) = base_url.strip_prefix("ws://") {
        format!("http://{}", rest.trim_end_matches('/'))
    } else if let Some(rest) = base_url.strip_prefix("wss://") {
        format!("https://{}", rest.trim_end_matches('/'))
    } else {
        base_url.trim_end_matches('/').to_string()
    };

    let without_scheme = http_url
        .strip_prefix("http://")
        .or_else(|| http_url.strip_prefix("https://"))
        .unwrap_or(&http_url);
    let host_port = without_scheme.split('/').next().unwrap_or(without_scheme);
    let (host, port) = if let Some(colon) = host_port.rfind(':') {
        (
            &host_port[..colon],
            host_port[colon + 1..].parse::<u16>().unwrap_or(80),
        )
    } else {
        (host_port, if http_url.starts_with("https") { 443 } else { 80 })
    };

    let body = serde_json::json!({
        "name": "room",
        "key": serde_json::to_string(&[room_name]).unwrap_or_else(|_| format!("[\"{}\"]", room_name)),
        "runner_name_selector": "",
        "crash_policy": "sleep"
    });
    let body_str = body.to_string();

    let request = format!(
        "PUT /actors HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        host_port, body_str.len(), body_str
    );

    let mut stream = TcpStream::connect((host, port))
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("TCP connect failed: {}", e)))?;
    stream.write_all(request.as_bytes()).await
        .map_err(|e| SyncError::ConnectionFailed(format!("HTTP write failed: {}", e)))?;
    let mut response = Vec::new();
    stream.read_to_end(&mut response).await
        .map_err(|e| SyncError::ConnectionFailed(format!("HTTP read failed: {}", e)))?;

    let response_str = String::from_utf8_lossy(&response);
    let body_text = response_str.find("\r\n\r\n")
        .map(|i| &response_str[i + 4..])
        .unwrap_or(&response_str);

    if let Some(first_line) = response_str.lines().next() {
        if !first_line.contains("200") {
            return Err(SyncError::ConnectionFailed(format!("Actor resolve failed: {} — body: {}", first_line, body_text)));
        }
    }

    let parsed: serde_json::Value = serde_json::from_str(body_text)
        .map_err(|e| SyncError::ConnectionFailed(format!("Invalid JSON response: {}", e)))?;
    let actor_id = parsed["actor"]["actor_id"].as_str()
        .ok_or_else(|| SyncError::ConnectionFailed(format!("Missing actor.actor_id in response: {}", body_text)))?;

    let ws_url = if let Some(rest) = base_url.strip_prefix("https://") {
        format!("wss://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("http://") {
        format!("ws://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("wss://") {
        format!("wss://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("ws://") {
        format!("ws://{rest}/gateway/{actor_id}/websocket/")
    } else {
        return Err(SyncError::ConnectionFailed(format!("Unsupported URL scheme: {base_url}")));
    };

    Ok(ws_url)
}

fn unique_room(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{}-{}", prefix, ts, n)
}

// ─── Helpers ────────────────────────────────────────────────────────────────

async fn connect_to_room(
    room: &str,
) -> (
    NativeTransport,
    impl futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>> + Unpin,
) {
    let gateway_url = resolve_gateway_ws_url(&server_endpoint(), room)
        .await
        .expect("Failed to resolve gateway URL");
    NativeTransport::connect(&gateway_url)
        .await
        .expect("Failed to connect to gateway WebSocket")
}

fn parse_ephemeral(msg: &TransportMessage) -> Option<serde_json::Value> {
    match msg {
        TransportMessage::Text(text) if text.starts_with("%EPH") => {
            serde_json::from_str(&text[4..]).ok()
        }
        TransportMessage::Binary(data) if data.len() > 4 && &data[..4] == b"%EPH" => {
            serde_json::from_slice(&data[4..]).ok()
        }
        _ => None,
    }
}

fn parse_loro_update(msg: &TransportMessage) -> Option<Vec<u8>> {
    match msg {
        TransportMessage::Binary(data) if data.len() > 4 && &data[..4] == b"%LOR" => {
            Some(data[4..].to_vec())
        }
        TransportMessage::Text(text) if text.starts_with("%LOR") => {
            Some(text[4..].as_bytes().to_vec())
        }
        _ => None,
    }
}

async fn collect_messages(
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>>
          + Unpin),
    timeout: Duration,
) -> Vec<TransportMessage> {
    let mut msgs = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, receiver.next()).await {
            Ok(Some(Ok(msg))) => msgs.push(msg),
            _ => break,
        }
    }
    msgs
}

async fn wait_for_ephemeral(
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>>
          + Unpin),
    predicate: impl Fn(&serde_json::Value) -> bool,
    timeout: Duration,
) -> serde_json::Value {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, receiver.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(json) = parse_ephemeral(&msg) {
                    if predicate(&json) {
                        return json;
                    }
                }
            }
            Ok(Some(Err(e))) => panic!("WebSocket error: {}", e),
            Ok(None) => panic!("WebSocket closed while waiting for ephemeral"),
            Err(_) => panic!("Timeout waiting for ephemeral message"),
        }
    }
}

async fn wait_for_loro_update(
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>>
          + Unpin),
    timeout: Duration,
) -> Vec<u8> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        match tokio::time::timeout_at(deadline, receiver.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(data) = parse_loro_update(&msg) {
                    return data;
                }
            }
            Ok(Some(Err(e))) => panic!("WebSocket error: {}", e),
            Ok(None) => panic!("WebSocket closed while waiting for Loro update"),
            Err(_) => panic!("Timeout waiting for Loro update"),
        }
    }
}

async fn send_loro_update(transport: &mut NativeTransport, data: &[u8]) {
    let mut msg = b"%LOR".to_vec();
    msg.extend_from_slice(data);
    transport.send_binary(msg).await.unwrap();
}

async fn send_ephemeral(transport: &mut NativeTransport, json: &serde_json::Value) {
    let msg = format!("%EPH{}", json);
    transport.send_text(msg).await.unwrap();
}

// ─── Actor resolution ───────────────────────────────────────────────────────

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_resolve_actor_returns_gateway_url() {
    let url = resolve_gateway_ws_url(&server_endpoint(), "elx-resolve-test")
        .await
        .expect("Failed to resolve gateway URL");

    assert!(url.starts_with("ws://"), "got: {}", url);
    assert!(url.contains("/gateway/"), "got: {}", url);
    assert!(url.contains("/websocket/"), "got: {}", url);
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_resolve_same_room_is_idempotent() {
    let url1 = resolve_gateway_ws_url(&server_endpoint(), "elx-idempotent")
        .await
        .unwrap();
    let url2 = resolve_gateway_ws_url(&server_endpoint(), "elx-idempotent")
        .await
        .unwrap();
    assert_eq!(url1, url2);
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_different_rooms_get_different_actors() {
    let url_a = resolve_gateway_ws_url(&server_endpoint(), "elx-room-a")
        .await
        .unwrap();
    let url_b = resolve_gateway_ws_url(&server_endpoint(), "elx-room-b")
        .await
        .unwrap();
    assert_ne!(url_a, url_b);
}

// ─── Connection & join ──────────────────────────────────────────────────────

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_connect_receives_joined_message() {
    let room = unique_room("elx-join");
    let (mut transport, mut receiver) = connect_to_room(&room).await;

    let joined = wait_for_ephemeral(
        &mut receiver,
        |j| j["type"] == "joined",
        Duration::from_secs(5),
    )
    .await;

    assert_eq!(joined["type"], "joined");
    assert!(joined["actor_id"].is_number());

    transport.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_connect_receives_participants_list() {
    let room = unique_room("elx-participants");
    let (mut transport, mut receiver) = connect_to_room(&room).await;

    let _joined = wait_for_ephemeral(
        &mut receiver,
        |j| j["type"] == "joined",
        Duration::from_secs(5),
    )
    .await;
    let participants = wait_for_ephemeral(
        &mut receiver,
        |j| j["type"] == "participantsChanged",
        Duration::from_secs(5),
    )
    .await;

    let list = participants["participants"]
        .as_array()
        .expect("participants should be an array");
    assert_eq!(list.len(), 1);
    assert_eq!(list[0]["is_self"], true);

    transport.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_two_clients_see_each_other() {
    let room = unique_room("elx-two-clients");

    let (mut t1, mut r1) = connect_to_room(&room).await;
    let j1 = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let id1 = j1["actor_id"].as_i64().unwrap();
    let _ = wait_for_ephemeral(
        &mut r1,
        |j| j["type"] == "participantsChanged",
        Duration::from_secs(5),
    )
    .await;

    let (mut t2, mut r2) = connect_to_room(&room).await;
    let j2 = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let id2 = j2["actor_id"].as_i64().unwrap();

    assert_ne!(id1, id2);

    // Client 2 should see 2 participants
    let p2 = wait_for_ephemeral(
        &mut r2,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"]
                    .as_array()
                    .map_or(false, |a| a.len() == 2)
        },
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(p2["participants"].as_array().unwrap().len(), 2);

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

// ─── Presence ───────────────────────────────────────────────────────────────

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_presence_update_reflected() {
    let room = unique_room("elx-presence");
    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let _ = wait_for_ephemeral(
        &mut r1,
        |j| j["type"] == "participantsChanged",
        Duration::from_secs(5),
    )
    .await;

    send_ephemeral(
        &mut t1,
        &serde_json::json!({"type": "presence", "data": {"avatarHue": 270.0, "avatarShape": 5}}),
    )
    .await;

    let p = wait_for_ephemeral(
        &mut r1,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"]
                    .as_array()
                    .and_then(|a| a.first())
                    .map_or(false, |p| p["avatar_hue"] == 270.0)
        },
        Duration::from_secs(5),
    )
    .await;

    assert_eq!(p["participants"][0]["avatar_hue"], 270.0);
    assert_eq!(p["participants"][0]["avatar_shape"], 5);

    t1.close().await.unwrap();
}

// ─── Loro CRDT sync ─────────────────────────────────────────────────────────

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_loro_update_forwarded() {
    let room = unique_room("elx-loro-fwd");
    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;

    let doc1 = LoroDoc::new();
    doc1.get_text("content")
        .insert(0, "Hello from Rust via Elixir!")
        .unwrap();
    let update = doc1
        .export(loro::ExportMode::updates(&Default::default()))
        .unwrap();
    send_loro_update(&mut t1, &update).await;

    let received = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;
    let doc2 = LoroDoc::new();
    doc2.import(&received).unwrap();
    assert_eq!(
        doc2.get_text("content").to_string(),
        "Hello from Rust via Elixir!"
    );

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_loro_update_not_echoed() {
    let room = unique_room("elx-no-echo");
    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;

    let doc = LoroDoc::new();
    doc.get_text("x").insert(0, "test").unwrap();
    let update = doc
        .export(loro::ExportMode::updates(&Default::default()))
        .unwrap();
    send_loro_update(&mut t1, &update).await;

    let msgs = collect_messages(&mut r1, Duration::from_millis(500)).await;
    let loro_msgs: Vec<_> = msgs
        .iter()
        .filter(|m| parse_loro_update(m).is_some())
        .collect();
    assert!(
        loro_msgs.is_empty(),
        "Sender should NOT receive own update back"
    );

    t1.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_bidirectional_sync() {
    let room = unique_room("elx-bidir");
    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;

    // Client 1 → Client 2
    let doc1 = LoroDoc::new();
    doc1.get_text("title")
        .insert(0, "My Document")
        .unwrap();
    let update1 = doc1
        .export(loro::ExportMode::updates(&Default::default()))
        .unwrap();
    send_loro_update(&mut t1, &update1).await;

    let rcv1 = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;
    let doc2 = LoroDoc::new();
    doc2.import(&rcv1).unwrap();
    assert_eq!(doc2.get_text("title").to_string(), "My Document");

    // Client 2 → Client 1
    let vv = doc2.oplog_vv();
    doc2.get_text("body")
        .insert(0, "Some content")
        .unwrap();
    let update2 = doc2.export(loro::ExportMode::updates(&vv)).unwrap();
    send_loro_update(&mut t2, &update2).await;

    let rcv2 = wait_for_loro_update(&mut r1, Duration::from_secs(5)).await;
    doc1.import(&rcv2).unwrap();
    assert_eq!(doc1.get_text("body").to_string(), "Some content");
    assert_eq!(doc1.get_text("title").to_string(), "My Document");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_late_joiner_receives_snapshot() {
    let room = unique_room("elx-late-join");

    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;

    let doc1 = LoroDoc::new();
    doc1.get_text("title")
        .insert(0, "Pre-existing data")
        .unwrap();
    let update = doc1
        .export(loro::ExportMode::updates(&Default::default()))
        .unwrap();
    send_loro_update(&mut t1, &update).await;

    tokio::time::sleep(Duration::from_millis(500)).await;

    let (mut t2, mut r2) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let snapshot = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;
    let doc2 = LoroDoc::new();
    doc2.import(&snapshot).unwrap();
    assert_eq!(doc2.get_text("title").to_string(), "Pre-existing data");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
#[ignore] // requires running Elixir sync server; run via elixir-compat-tests CI job
async fn test_ephemeral_broadcast() {
    let room = unique_room("elx-ephemeral");

    let (mut t1, mut r1) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(&room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;

    // Client 1 sends a custom ephemeral message
    send_ephemeral(
        &mut t1,
        &serde_json::json!({"type": "custom", "data": "test-payload"}),
    )
    .await;

    // Client 2 should receive it
    let msg = wait_for_ephemeral(
        &mut r2,
        |j| j["type"] == "custom" && j["data"] == "test-payload",
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(msg["type"], "custom");
    assert_eq!(msg["data"], "test-payload");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}
