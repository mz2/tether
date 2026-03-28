//! Integration tests for RivetKit actor resolution and WebSocket connectivity.
//!
//! These tests require `npm` and spawn a real RivetKit server process.
//! Run with: `cargo test -p loro-sync --features native --test rivetkit_integration -- --test-threads=1`

use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use loro::LoroDoc;
use loro_sync::rivetkit;
use loro_sync::transport::native::NativeTransport;
use loro_sync::transport::{Transport, TransportMessage};
use std::sync::Arc;
use tokio::sync::{OnceCell, RwLock};

/// Generate a unique room name to avoid cross-run state pollution.
/// The RivetKit server persists room state, so reusing room names
/// across test runs causes stale data to interfere with assertions.
fn unique_room(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let ts = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("{}-{}-{}", prefix, ts, n)
}

// ─── Test server management ──────────────────────────────────────────────────

fn server_dir() -> std::path::PathBuf {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR"));
    manifest.join("../../rivet-sync-server")
}

static SERVER: OnceCell<ServerInfo> = OnceCell::const_new();

struct ServerInfo {
    port: u16,
    _child: std::sync::Mutex<Child>,
}

unsafe impl Send for ServerInfo {}
unsafe impl Sync for ServerInfo {}

impl ServerInfo {
    fn endpoint(&self) -> String {
        format!("http://127.0.0.1:{}", self.port)
    }

    fn ws_base_url(&self) -> String {
        format!("ws://127.0.0.1:{}/actors/room", self.port)
    }
}

async fn start_server() -> ServerInfo {
    let dir = server_dir();
    assert!(
        dir.join("package.json").exists(),
        "rivet-sync-server not found at {:?}",
        dir
    );

    let status = Command::new("npm")
        .args(["install", "--prefer-offline"])
        .current_dir(&dir)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .expect("Failed to run npm install");
    assert!(status.success(), "npm install failed");

    let mut child = Command::new("npx")
        .args(["tsx", "src/index.ts"])
        .current_dir(&dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("Failed to start Rivet server");

    let stdout = child.stdout.take().expect("Failed to get stdout");
    let (port_tx, port_rx) = std::sync::mpsc::channel::<u16>();
    // Keep reading stdout in the background so the server doesn't get SIGPIPE
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        let mut sent = false;
        for line in reader.lines() {
            let line = match line {
                Ok(l) => l,
                Err(_) => continue,
            };
            eprintln!("[rivet-server] {}", line);
            if !sent {
                if let Some(pos) = line.find("http://127.0.0.1:") {
                    let after = &line[pos + "http://127.0.0.1:".len()..];
                    if let Some(end) = after.find('/') {
                        if let Ok(port) = after[..end].parse::<u16>() {
                            let _ = port_tx.send(port);
                            sent = true;
                        }
                    }
                }
            }
        }
    });

    let port = tokio::task::spawn_blocking(move || {
        port_rx.recv_timeout(Duration::from_secs(15)).ok()
    })
    .await
    .expect("Port reader task failed")
    .expect("Could not determine server port from output");

    for _ in 0..20 {
        tokio::time::sleep(Duration::from_millis(250)).await;
        if health_check(port).await {
            eprintln!("Rivet server ready on port {}", port);
            return ServerInfo {
                port,
                _child: std::sync::Mutex::new(child),
            };
        }
    }
    panic!("Rivet server health check failed on port {}", port);
}

async fn ensure_server() -> &'static ServerInfo {
    SERVER.get_or_init(|| start_server()).await
}

async fn health_check(port: u16) -> bool {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let Ok(Ok(mut stream)) = tokio::time::timeout(
        Duration::from_secs(1),
        TcpStream::connect(format!("127.0.0.1:{}", port)),
    )
    .await
    else {
        return false;
    };

    let req = format!(
        "GET /health HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
        port
    );
    if stream.write_all(req.as_bytes()).await.is_err() {
        return false;
    }

    let mut buf = vec![0u8; 1024];
    match tokio::time::timeout(Duration::from_secs(1), stream.read(&mut buf)).await {
        Ok(Ok(n)) => {
            let resp = String::from_utf8_lossy(&buf[..n]);
            resp.contains("200") && resp.contains("rivetkit")
        }
        _ => false,
    }
}

// ─── Helpers ─────────────────────────────────────────────────────────────────

/// Connect a raw WebSocket to a room via the RivetKit gateway.
async fn connect_to_room(
    server: &ServerInfo,
    room: &str,
) -> (NativeTransport, impl futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>> + Unpin)
{
    let gateway_url = rivetkit::resolve_gateway_ws_url(&server.endpoint(), room)
        .await
        .expect("Failed to resolve gateway URL");
    NativeTransport::connect(&gateway_url)
        .await
        .expect("Failed to connect to gateway WebSocket")
}

/// Parse a %EPH ephemeral text message into JSON.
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

/// Check if a message is a %LOR Loro CRDT update, returning the payload.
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

/// Collect the next N messages (up to timeout), returning them all.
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

/// Wait for an ephemeral message matching a predicate.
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
            Ok(Some(Err(e))) => panic!("WebSocket error while waiting: {}", e),
            Ok(None) => panic!("WebSocket closed while waiting for ephemeral message"),
            Err(_) => panic!("Timeout waiting for matching ephemeral message"),
        }
    }
}

/// Wait for a Loro update message.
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
            Ok(Some(Err(e))) => panic!("WebSocket error while waiting: {}", e),
            Ok(None) => panic!("WebSocket closed while waiting for Loro update"),
            Err(_) => panic!("Timeout waiting for Loro update"),
        }
    }
}

/// Send a %LOR-prefixed binary Loro update.
async fn send_loro_update(transport: &mut NativeTransport, data: &[u8]) {
    let mut msg = b"%LOR".to_vec();
    msg.extend_from_slice(data);
    transport.send_binary(msg).await.unwrap();
}

/// Send a %EPH-prefixed ephemeral JSON message.
async fn send_ephemeral(transport: &mut NativeTransport, json: &serde_json::Value) {
    let msg = format!("%EPH{}", json);
    transport.send_text(msg).await.unwrap();
}

// ─── URL detection tests ─────────────────────────────────────────────────────

#[tokio::test]
async fn test_is_rivetkit_url_detection() {
    assert!(rivetkit::is_rivetkit_url("ws://localhost:6420/actors/room"));
    assert!(rivetkit::is_rivetkit_url(
        "wss://sync.example.com/actors/room/"
    ));
    assert!(rivetkit::is_rivetkit_url(
        "http://localhost:6420/actors/room"
    ));
    assert!(!rivetkit::is_rivetkit_url("ws://localhost:9000/ws"));
    assert!(!rivetkit::is_rivetkit_url(
        "ws://localhost:6420/gateway/abc/websocket/"
    ));
    assert!(!rivetkit::is_rivetkit_url("ws://localhost:6420"));
}

#[tokio::test]
async fn test_strip_actor_path() {
    assert_eq!(
        rivetkit::strip_actor_path("ws://localhost:6420/actors/room"),
        "ws://localhost:6420"
    );
    assert_eq!(
        rivetkit::strip_actor_path("wss://sync.example.com/actors/room/"),
        "wss://sync.example.com"
    );
}

#[tokio::test]
async fn test_to_http_base_url() {
    assert_eq!(
        rivetkit::to_http_base_url("ws://localhost:6420"),
        "http://localhost:6420"
    );
    assert_eq!(
        rivetkit::to_http_base_url("wss://sync.example.com"),
        "https://sync.example.com"
    );
    assert_eq!(
        rivetkit::to_http_base_url("http://localhost:6420"),
        "http://localhost:6420"
    );
}

// ─── Actor resolution tests ──────────────────────────────────────────────────

#[tokio::test]
async fn test_resolve_actor_returns_gateway_url() {
    let server = ensure_server().await;

    let gateway_url =
        rivetkit::resolve_gateway_ws_url(&server.endpoint(), "resolve-test-room")
            .await
            .expect("Failed to resolve gateway URL");

    assert!(gateway_url.starts_with("ws://"), "got: {}", gateway_url);
    assert!(gateway_url.contains("/gateway/"), "got: {}", gateway_url);
    assert!(gateway_url.contains("/websocket/"), "got: {}", gateway_url);
}

#[tokio::test]
async fn test_resolve_same_room_is_idempotent() {
    let server = ensure_server().await;

    let url1 = rivetkit::resolve_gateway_ws_url(&server.endpoint(), "idempotent-room")
        .await
        .unwrap();
    let url2 = rivetkit::resolve_gateway_ws_url(&server.endpoint(), "idempotent-room")
        .await
        .unwrap();
    let url3 = rivetkit::resolve_gateway_ws_url(&server.endpoint(), "idempotent-room")
        .await
        .unwrap();

    assert_eq!(url1, url2);
    assert_eq!(url2, url3);
}

#[tokio::test]
async fn test_different_rooms_get_different_actors() {
    let server = ensure_server().await;

    let url_a = rivetkit::resolve_gateway_ws_url(&server.endpoint(), "room-alpha")
        .await
        .unwrap();
    let url_b = rivetkit::resolve_gateway_ws_url(&server.endpoint(), "room-beta")
        .await
        .unwrap();

    assert_ne!(url_a, url_b);
}

// ─── Connection & join tests ─────────────────────────────────────────────────

#[tokio::test]
async fn test_connect_receives_joined_message() {
    let server = ensure_server().await;
    let (mut transport, mut receiver) = connect_to_room(server, "join-test").await;

    let joined = wait_for_ephemeral(&mut receiver, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    assert_eq!(joined["type"], "joined");
    assert!(joined["actor_id"].is_number(), "actor_id should be a number, got: {}", joined);

    transport.close().await.unwrap();
}

#[tokio::test]
async fn test_connect_receives_participants_list() {
    let server = ensure_server().await;
    let (mut transport, mut receiver) = connect_to_room(server, "participants-solo-test").await;

    // Should get joined, then participantsChanged
    let _joined = wait_for_ephemeral(&mut receiver, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let participants = wait_for_ephemeral(
        &mut receiver,
        |j| j["type"] == "participantsChanged",
        Duration::from_secs(5),
    )
    .await;

    let list = participants["participants"].as_array().expect("participants should be an array");
    assert_eq!(list.len(), 1, "Solo connection should see 1 participant");
    assert_eq!(list[0]["is_self"], true);

    transport.close().await.unwrap();
}

#[tokio::test]
async fn test_two_clients_see_each_other_in_participants() {
    let server = ensure_server().await;
    let room = unique_room("two-clients-participants");
    let room = room.as_str();

    // Client 1 connects
    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let joined1 = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let actor_id_1 = joined1["actor_id"].as_i64().unwrap();

    // Drain client 1's initial participantsChanged (solo)
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "participantsChanged", Duration::from_secs(5)).await;

    // Client 2 connects
    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let joined2 = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let actor_id_2 = joined2["actor_id"].as_i64().unwrap();

    assert_ne!(actor_id_1, actor_id_2, "Each client should get a unique actor_id");

    // Client 2 should get a participantsChanged with 2 participants
    let p2 = wait_for_ephemeral(
        &mut r2,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"].as_array().map_or(false, |a| a.len() == 2)
        },
        Duration::from_secs(5),
    )
    .await;
    let list2 = p2["participants"].as_array().unwrap();
    assert_eq!(list2.len(), 2);
    // Exactly one should be is_self=true
    assert_eq!(
        list2.iter().filter(|p| p["is_self"] == true).count(),
        1,
        "Exactly one participant should be is_self for client 2"
    );

    // Client 1 should also get an updated participantsChanged with 2 participants
    let p1 = wait_for_ephemeral(
        &mut r1,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"].as_array().map_or(false, |a| a.len() == 2)
        },
        Duration::from_secs(5),
    )
    .await;
    let list1 = p1["participants"].as_array().unwrap();
    assert_eq!(list1.len(), 2);
    assert_eq!(
        list1.iter().filter(|p| p["is_self"] == true).count(),
        1,
        "Exactly one participant should be is_self for client 1"
    );

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
async fn test_participant_removed_on_disconnect() {
    let server = ensure_server().await;
    let room = unique_room("disconnect-participants");
    let room = room.as_str();

    // Client 1 connects
    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "participantsChanged", Duration::from_secs(5)).await;

    // Client 2 connects
    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Wait for both to see 2 participants
    let _ = wait_for_ephemeral(
        &mut r1,
        |j| j["type"] == "participantsChanged" && j["participants"].as_array().map_or(false, |a| a.len() == 2),
        Duration::from_secs(5),
    ).await;

    // Client 2 disconnects — close transport, then drop everything
    // Keep receiver alive briefly so the close handshake can complete
    t2.close().await.unwrap();
    // Drain any final messages on r2 (close ack, etc.) before dropping
    let _ = collect_messages(&mut r2, Duration::from_millis(500)).await;
    drop(t2);
    drop(r2);

    // Client 1 should receive participantsChanged back to 1.
    // The server fires this on WebSocket "close" event, but TCP close
    // detection can be slow/unreliable in tests. Use a generous timeout
    // and collect whatever we get.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut got_single_participant = false;
    loop {
        match tokio::time::timeout_at(deadline, r1.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(json) = parse_ephemeral(&msg) {
                    if json["type"] == "participantsChanged" {
                        if let Some(arr) = json["participants"].as_array() {
                            if arr.len() == 1 {
                                got_single_participant = true;
                                break;
                            }
                        }
                    }
                }
            }
            _ => break,
        }
    }

    assert!(
        got_single_participant,
        "Server should broadcast participantsChanged with 1 participant after disconnect"
    );

    t1.close().await.unwrap();
}

// ─── Presence tests ──────────────────────────────────────────────────────────

#[tokio::test]
async fn test_presence_update_reflected_in_participants() {
    let server = ensure_server().await;
    let room = unique_room("presence");
    let room = room.as_str();

    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "participantsChanged", Duration::from_secs(5)).await;

    // Send presence update
    let presence = serde_json::json!({
        "type": "presence",
        "data": { "avatarHue": 270.0, "avatarShape": 5 }
    });
    send_ephemeral(&mut t1, &presence).await;

    // Should receive participantsChanged with updated presence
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

    let participant = &p["participants"][0];
    assert_eq!(participant["avatar_hue"], 270.0);
    assert_eq!(participant["avatar_shape"], 5);

    t1.close().await.unwrap();
}

#[tokio::test]
async fn test_presence_visible_to_other_client() {
    let server = ensure_server().await;
    let room = unique_room("presence-cross");
    let room = room.as_str();

    // Client 1 connects and sets presence
    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "participantsChanged", Duration::from_secs(5)).await;

    send_ephemeral(&mut t1, &serde_json::json!({
        "type": "presence",
        "data": { "avatarHue": 120.0, "avatarShape": 3 }
    })).await;

    // Wait for presence to be applied
    let _ = wait_for_ephemeral(
        &mut r1,
        |j| j["type"] == "participantsChanged" && j["participants"].as_array().and_then(|a| a.first()).map_or(false, |p| p["avatar_hue"] == 120.0),
        Duration::from_secs(5),
    ).await;

    // Client 2 connects — should see client 1's presence in the participants list
    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let p = wait_for_ephemeral(
        &mut r2,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"].as_array().map_or(false, |a| a.len() == 2)
        },
        Duration::from_secs(5),
    )
    .await;

    let list = p["participants"].as_array().unwrap();
    // Find client 1's entry (the one that is NOT is_self for client 2)
    let other = list.iter().find(|p| p["is_self"] == false).expect("Should find non-self participant");
    assert_eq!(other["avatar_hue"], 120.0, "Client 2 should see client 1's avatar_hue");
    assert_eq!(other["avatar_shape"], 3, "Client 2 should see client 1's avatar_shape");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

// ─── Loro CRDT document sync tests ──────────────────────────────────────────

#[tokio::test]
async fn test_loro_update_forwarded_to_other_client() {
    let server = ensure_server().await;
    let room = unique_room("loro-forward");
    let room = room.as_str();

    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;

    // Client 1 creates a document and sends an update
    let doc1 = LoroDoc::new();
    doc1.get_text("content").insert(0, "Hello from Rust!").unwrap();
    let update = doc1.export(loro::ExportMode::updates(&Default::default())).unwrap();

    send_loro_update(&mut t1, &update).await;

    // Client 2 should receive the update
    let received = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;

    // Apply and verify
    let doc2 = LoroDoc::new();
    doc2.import(&received).unwrap();
    assert_eq!(doc2.get_text("content").to_string(), "Hello from Rust!");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
async fn test_loro_update_not_echoed_to_sender() {
    let server = ensure_server().await;
    let room = unique_room("loro-no-echo");
    let room = room.as_str();

    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;

    // Send a Loro update
    let doc = LoroDoc::new();
    doc.get_text("x").insert(0, "test").unwrap();
    let update = doc.export(loro::ExportMode::updates(&Default::default())).unwrap();
    send_loro_update(&mut t1, &update).await;

    // Wait briefly and collect — should NOT receive a %LOR back
    let msgs = collect_messages(&mut r1, Duration::from_millis(500)).await;
    let loro_msgs: Vec<_> = msgs.iter().filter(|m| parse_loro_update(m).is_some()).collect();
    assert!(
        loro_msgs.is_empty(),
        "Sender should NOT receive their own Loro update back, got {} messages",
        loro_msgs.len()
    );

    t1.close().await.unwrap();
}

#[tokio::test]
async fn test_bidirectional_loro_sync() {
    let server = ensure_server().await;
    let room = unique_room("loro-bidirectional");
    let room = room.as_str();

    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;

    // Client 1 → Client 2: write to "title"
    let doc1 = LoroDoc::new();
    doc1.get_text("title").insert(0, "My Document").unwrap();
    let update1 = doc1.export(loro::ExportMode::updates(&Default::default())).unwrap();
    send_loro_update(&mut t1, &update1).await;

    let received1 = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;
    let doc2 = LoroDoc::new();
    doc2.import(&received1).unwrap();
    assert_eq!(doc2.get_text("title").to_string(), "My Document");

    // Client 2 → Client 1: write to "body"
    let vv_before = doc2.oplog_vv();
    doc2.get_text("body").insert(0, "Some content").unwrap();
    let update2 = doc2.export(loro::ExportMode::updates(&vv_before)).unwrap();
    send_loro_update(&mut t2, &update2).await;

    let received2 = wait_for_loro_update(&mut r1, Duration::from_secs(5)).await;
    doc1.import(&received2).unwrap();
    assert_eq!(doc1.get_text("body").to_string(), "Some content");
    // Client 1 should still have title
    assert_eq!(doc1.get_text("title").to_string(), "My Document");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
async fn test_late_joiner_receives_document_snapshot() {
    let server = ensure_server().await;
    let room = unique_room("late-joiner-snapshot");
    let room = room.as_str();

    // Client 1 connects and sends data
    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;

    let doc1 = LoroDoc::new();
    doc1.get_text("title").insert(0, "Pre-existing data").unwrap();
    let update = doc1.export(loro::ExportMode::updates(&Default::default())).unwrap();
    send_loro_update(&mut t1, &update).await;

    // Wait a bit for the server to process and save
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Client 2 connects late — should receive a snapshot with the existing data
    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // The server should send the document snapshot as a %LOR message
    let snapshot = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;

    let doc2 = LoroDoc::new();
    doc2.import(&snapshot).unwrap();
    assert_eq!(
        doc2.get_text("title").to_string(),
        "Pre-existing data",
        "Late joiner should receive existing document state"
    );

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
async fn test_three_clients_all_sync() {
    let server = ensure_server().await;
    let room = unique_room("three-client-sync");
    let room = room.as_str();

    // Connect 3 clients
    let (mut t1, mut r1) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r1, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t2, mut r2) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r2, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    let (mut t3, mut r3) = connect_to_room(server, room).await;
    let _ = wait_for_ephemeral(&mut r3, |j| j["type"] == "joined", Duration::from_secs(5)).await;

    // Drain all initial messages
    tokio::time::sleep(Duration::from_millis(500)).await;
    let _ = collect_messages(&mut r1, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r2, Duration::from_millis(100)).await;
    let _ = collect_messages(&mut r3, Duration::from_millis(100)).await;

    // Client 1 sends an update
    let doc = LoroDoc::new();
    doc.get_text("shared").insert(0, "Hello all!").unwrap();
    let update = doc.export(loro::ExportMode::updates(&Default::default())).unwrap();
    send_loro_update(&mut t1, &update).await;

    // Both client 2 and 3 should receive it
    let data2 = wait_for_loro_update(&mut r2, Duration::from_secs(5)).await;
    let data3 = wait_for_loro_update(&mut r3, Duration::from_secs(5)).await;

    let d2 = LoroDoc::new();
    d2.import(&data2).unwrap();
    assert_eq!(d2.get_text("shared").to_string(), "Hello all!");

    let d3 = LoroDoc::new();
    d3.import(&data3).unwrap();
    assert_eq!(d3.get_text("shared").to_string(), "Hello all!");

    t1.close().await.unwrap();
    t2.close().await.unwrap();
    t3.close().await.unwrap();
}

// ─── SyncClient high-level API tests ─────────────────────────────────────────

#[tokio::test]
async fn test_sync_client_connect_and_join_room() {
    let server = ensure_server().await;

    let mut client = loro_sync::SyncClient::<NativeTransport>::new(&server.ws_base_url());
    client.connect().await.expect("Failed to connect");
    assert!(client.is_connected());

    let doc = Arc::new(RwLock::new(LoroDoc::new()));
    let room = client
        .join_room("sync-client-test-room", doc.clone())
        .await
        .expect("Failed to join room");

    assert_eq!(room.room_id(), "sync-client-test-room");

    client.disconnect().await.unwrap();
}
