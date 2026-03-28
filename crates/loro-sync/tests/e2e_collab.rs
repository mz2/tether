//! End-to-end collaboration tests.
//!
//! These tests simulate the full collaboration flow that the WASM collab worker
//! performs, but using native WebSocket clients. They exercise:
//!
//! - RivetKit actor resolution → WebSocket connection
//! - Joined / participantsChanged ephemeral messages
//! - Loro CRDT state updates (field changes) via %LOR frames
//! - Presence updates via %EPH frames
//! - Full two-client collaboration: state sync, avatar visibility, late joiner
//!
//! Run: `cargo test -p loro-sync --features native --test e2e_collab -- --test-threads=1`

use std::collections::HashMap;
use std::io::{BufRead, BufReader};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use loro::LoroDoc;
use loro_sync::rivetkit;
use loro_sync::transport::native::NativeTransport;
use loro_sync::transport::{Transport, TransportMessage};
use tokio::sync::OnceCell;

// ─── Shared test infrastructure (same as rivetkit_integration.rs) ────────────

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

async fn start_server() -> ServerInfo {
    let dir = server_dir();
    assert!(dir.join("package.json").exists(), "rivet-sync-server not found at {:?}", dir);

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
    std::thread::spawn(move || {
        let reader = BufReader::new(stdout);
        let mut sent = false;
        for line in reader.lines() {
            let line = match line { Ok(l) => l, Err(_) => continue };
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
            return ServerInfo { port, _child: std::sync::Mutex::new(child) };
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
    ).await else { return false };

    let req = format!("GET /health HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n", port);
    if stream.write_all(req.as_bytes()).await.is_err() { return false }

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

const LORO_PREFIX: &[u8] = b"%LOR";
const EPH_PREFIX: &[u8] = b"%EPH";

/// A simulated collaboration client, mirroring what the WASM collab worker does.
struct CollabClient {
    transport: NativeTransport,
    receiver: Box<dyn futures_util::Stream<Item = Result<TransportMessage, loro_sync::SyncError>> + Unpin + Send>,
    doc: LoroDoc,
    local_actor_id: Option<i32>,
    room: String,
}

impl CollabClient {
    /// Connect to a room via the RivetKit gateway (same as the collab worker does).
    async fn connect(server: &ServerInfo, room: &str) -> Self {
        let gateway_url = rivetkit::resolve_gateway_ws_url(&server.endpoint(), room)
            .await
            .expect("Failed to resolve gateway URL");
        let (transport, receiver) = NativeTransport::connect(&gateway_url)
            .await
            .expect("Failed to connect to gateway");
        Self {
            transport,
            receiver: Box::new(receiver),
            doc: LoroDoc::new(),
            local_actor_id: None,
            room: room.to_string(),
        }
    }

    /// Wait for the "joined" message and store the local actor_id.
    async fn wait_for_join(&mut self) -> i32 {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, self.receiver.next()).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(json) = parse_ephemeral(&msg) {
                        if json["type"] == "joined" {
                            let actor_id = json["actor_id"].as_i64().expect("No actor_id") as i32;
                            self.local_actor_id = Some(actor_id);
                            return actor_id;
                        }
                    }
                }
                Ok(Some(Err(e))) => panic!("Error waiting for join: {}", e),
                Ok(None) => panic!("Connection closed before join"),
                Err(_) => panic!("Timeout waiting for join message"),
            }
        }
    }

    /// Wait for participantsChanged with a specific count.
    async fn wait_for_participants(&mut self, count: usize) -> Vec<serde_json::Value> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, self.receiver.next()).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(json) = parse_ephemeral(&msg) {
                        if json["type"] == "participantsChanged" {
                            if let Some(arr) = json["participants"].as_array() {
                                if arr.len() == count {
                                    return arr.clone();
                                }
                            }
                        }
                    }
                    // Also handle Loro updates that might arrive first (late joiner snapshot)
                    if let Some(data) = parse_loro_update(&msg) {
                        let _ = self.doc.import(&data);
                    }
                }
                Ok(Some(Err(e))) => panic!("Error waiting for participants: {}", e),
                Ok(None) => panic!("Connection closed before participants"),
                Err(_) => panic!("Timeout waiting for {} participants", count),
            }
        }
    }

    /// Send a presence update (same as collab worker does).
    async fn send_presence(&mut self, hue: f32, shape: u8) {
        let eph = format!(
            r#"{{"type":"presence","data":{{"avatarHue":{},"avatarShape":{}}}}}"#,
            hue, shape
        );
        let mut msg = EPH_PREFIX.to_vec();
        msg.extend_from_slice(eph.as_bytes());
        self.transport.send_binary(msg).await.unwrap();
    }

    /// Update a Loro document field and send the update (same as collab worker does).
    async fn update_field(&mut self, key: &str, value: f64) {
        let vv_before = self.doc.oplog_vv();
        let root_map = self.doc.get_map("root");
        root_map.insert(key, value).unwrap();

        let update = self.doc.export(loro::ExportMode::updates(&vv_before)).unwrap();
        let mut msg = LORO_PREFIX.to_vec();
        msg.extend_from_slice(&update);
        self.transport.send_binary(msg).await.unwrap();
    }

    /// Wait for a Loro update from the server and apply it to the local doc.
    async fn wait_for_loro_update(&mut self) -> loro_sync::error::SyncError {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, self.receiver.next()).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(data) = parse_loro_update(&msg) {
                        self.doc.import(&data).unwrap();
                        // Read back to verify
                        return loro_sync::error::SyncError::NotConnected; // placeholder
                    }
                }
                Ok(Some(Err(e))) => panic!("Error waiting for Loro update: {}", e),
                Ok(None) => panic!("Connection closed before Loro update"),
                Err(_) => panic!("Timeout waiting for Loro update"),
            }
        }
    }

    /// Wait for a Loro update and return the raw data (without auto-import).
    async fn recv_loro_update_raw(&mut self) -> Vec<u8> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            match tokio::time::timeout_at(deadline, self.receiver.next()).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(data) = parse_loro_update(&msg) {
                        return data;
                    }
                }
                Ok(Some(Err(e))) => panic!("Error: {}", e),
                Ok(None) => panic!("Connection closed"),
                Err(_) => panic!("Timeout waiting for Loro update"),
            }
        }
    }

    /// Drain messages for a duration, collecting any Loro updates into the doc.
    async fn drain_and_apply(&mut self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            match tokio::time::timeout_at(deadline, self.receiver.next()).await {
                Ok(Some(Ok(msg))) => {
                    if let Some(data) = parse_loro_update(&msg) {
                        let _ = self.doc.import(&data);
                    }
                }
                _ => break,
            }
        }
    }

    /// Read a field value from the local Loro doc.
    fn read_field(&self, key: &str) -> Option<f64> {
        let root_map = self.doc.get_map("root");
        root_map.get(key).and_then(|voc| match voc {
            loro::ValueOrContainer::Value(loro::LoroValue::Double(v)) => Some(v),
            _ => None,
        })
    }

    async fn close(mut self) {
        let _ = self.transport.close().await;
    }
}

fn parse_ephemeral(msg: &TransportMessage) -> Option<serde_json::Value> {
    match msg {
        TransportMessage::Binary(data) if data.len() > 4 && &data[..4] == EPH_PREFIX => {
            serde_json::from_slice(&data[4..]).ok()
        }
        TransportMessage::Text(text) if text.starts_with("%EPH") => {
            serde_json::from_str(&text[4..]).ok()
        }
        _ => None,
    }
}

fn parse_loro_update(msg: &TransportMessage) -> Option<Vec<u8>> {
    match msg {
        TransportMessage::Binary(data) if data.len() > 4 && &data[..4] == LORO_PREFIX => {
            Some(data[4..].to_vec())
        }
        _ => None,
    }
}

// ─── E2E Tests ───────────────────────────────────────────────────────────────

/// Test: Two clients connect to the same room, both get unique actor_ids and
/// see each other in the participants list.
#[tokio::test]
async fn e2e_two_clients_see_each_other() {
    let server = ensure_server().await;
    let room = unique_room("e2e-see-each-other");

    let mut client_a = CollabClient::connect(server, &room).await;
    let actor_a = client_a.wait_for_join().await;
    let _ = client_a.wait_for_participants(1).await; // solo

    let mut client_b = CollabClient::connect(server, &room).await;
    let actor_b = client_b.wait_for_join().await;

    assert_ne!(actor_a, actor_b, "Each client should get a unique actor_id");

    // Both should see 2 participants
    let p_b = client_b.wait_for_participants(2).await;
    assert_eq!(p_b.len(), 2);

    let p_a = client_a.wait_for_participants(2).await;
    assert_eq!(p_a.len(), 2);

    client_a.close().await;
    client_b.close().await;
}

/// Test: Client A sends presence (avatar_hue, avatar_shape), Client B sees it
/// in participantsChanged. This is the avatar display flow.
#[tokio::test]
async fn e2e_presence_visible_to_other_client() {
    let server = ensure_server().await;
    let room = unique_room("e2e-presence-visible");

    let mut client_a = CollabClient::connect(server, &room).await;
    let _actor_a = client_a.wait_for_join().await;
    let _ = client_a.wait_for_participants(1).await;

    // Client A sets presence
    client_a.send_presence(270.0, 5).await;

    // Wait for presence to be reflected
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match tokio::time::timeout_at(deadline, client_a.receiver.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(json) = parse_ephemeral(&msg) {
                    if json["type"] == "participantsChanged" {
                        if let Some(arr) = json["participants"].as_array() {
                            if arr.iter().any(|p| p["avatar_hue"] == 270.0) {
                                break; // Presence applied
                            }
                        }
                    }
                }
            }
            _ => panic!("Timeout waiting for presence to be reflected"),
        }
    }

    // Client B connects — should see client A's presence
    let mut client_b = CollabClient::connect(server, &room).await;
    let _actor_b = client_b.wait_for_join().await;

    let participants = client_b.wait_for_participants(2).await;
    let other = participants.iter().find(|p| p["is_self"] == false).expect("Should find other participant");
    assert_eq!(other["avatar_hue"], 270.0, "Client B should see Client A's avatar_hue");
    assert_eq!(other["avatar_shape"], 5, "Client B should see Client A's avatar_shape");

    client_a.close().await;
    client_b.close().await;
}

/// Test: Client A updates a Loro document field, Client B receives the update.
/// This is the core note/state sync flow.
#[tokio::test]
async fn e2e_state_update_syncs_to_other_client() {
    let server = ensure_server().await;
    let room = unique_room("e2e-state-sync");

    let mut client_a = CollabClient::connect(server, &room).await;
    let _ = client_a.wait_for_join().await;

    let mut client_b = CollabClient::connect(server, &room).await;
    let _ = client_b.wait_for_join().await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    client_a.drain_and_apply(Duration::from_millis(100)).await;
    client_b.drain_and_apply(Duration::from_millis(100)).await;

    // Client A sets HandpanBrightness = 0.42
    client_a.update_field("handpan_brightness", 0.42).await;

    // Client B should receive the update
    let data = client_b.recv_loro_update_raw().await;
    client_b.doc.import(&data).unwrap();

    let brightness = client_b.read_field("handpan_brightness");
    assert_eq!(brightness, Some(0.42), "Client B should see HandpanBrightness = 0.42");

    client_a.close().await;
    client_b.close().await;
}

/// Test: Client A sets multiple fields, Client B receives all of them.
#[tokio::test]
async fn e2e_multiple_field_updates_sync() {
    let server = ensure_server().await;
    let room = unique_room("e2e-multi-field");

    let mut client_a = CollabClient::connect(server, &room).await;
    let _ = client_a.wait_for_join().await;

    let mut client_b = CollabClient::connect(server, &room).await;
    let _ = client_b.wait_for_join().await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    client_a.drain_and_apply(Duration::from_millis(100)).await;
    client_b.drain_and_apply(Duration::from_millis(100)).await;

    // Client A sets several fields
    client_a.update_field("handpan_brightness", 0.75).await;
    client_a.update_field("gong_size", 0.6).await;
    client_a.update_field("bowl_volume", 0.9).await;

    // Give time for messages to propagate
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Client B should receive all updates
    client_b.drain_and_apply(Duration::from_secs(2)).await;

    assert_eq!(client_b.read_field("handpan_brightness"), Some(0.75));
    assert_eq!(client_b.read_field("gong_size"), Some(0.6));
    assert_eq!(client_b.read_field("bowl_volume"), Some(0.9));

    client_a.close().await;
    client_b.close().await;
}

/// Test: Bidirectional state sync — both clients update fields and see each other's changes.
#[tokio::test]
async fn e2e_bidirectional_state_sync() {
    let server = ensure_server().await;
    let room = unique_room("e2e-bidi-sync");

    let mut client_a = CollabClient::connect(server, &room).await;
    let _ = client_a.wait_for_join().await;

    let mut client_b = CollabClient::connect(server, &room).await;
    let _ = client_b.wait_for_join().await;

    // Drain initial messages
    tokio::time::sleep(Duration::from_millis(300)).await;
    client_a.drain_and_apply(Duration::from_millis(100)).await;
    client_b.drain_and_apply(Duration::from_millis(100)).await;

    // Client A updates one field
    client_a.update_field("handpan_brightness", 0.42).await;

    // Client B receives it
    let data = client_b.recv_loro_update_raw().await;
    client_b.doc.import(&data).unwrap();
    assert_eq!(client_b.read_field("handpan_brightness"), Some(0.42));

    // Client B updates a different field
    let vv_before = client_b.doc.oplog_vv();
    client_b.doc.get_map("root").insert("gong_size", 0.8).unwrap();
    let update = client_b.doc.export(loro::ExportMode::updates(&vv_before)).unwrap();
    let mut msg = LORO_PREFIX.to_vec();
    msg.extend_from_slice(&update);
    client_b.transport.send_binary(msg).await.unwrap();

    // Client A receives it
    let data = client_a.recv_loro_update_raw().await;
    client_a.doc.import(&data).unwrap();
    assert_eq!(client_a.read_field("gong_size"), Some(0.8));

    // Both docs should now have both fields
    assert_eq!(client_a.read_field("handpan_brightness"), Some(0.42));
    assert_eq!(client_b.read_field("gong_size"), Some(0.8));

    client_a.close().await;
    client_b.close().await;
}

/// Test: Late joiner receives the existing document state.
#[tokio::test]
async fn e2e_late_joiner_gets_state() {
    let server = ensure_server().await;
    let room = unique_room("e2e-late-joiner");

    // Client A connects and sets state
    let mut client_a = CollabClient::connect(server, &room).await;
    let _ = client_a.wait_for_join().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    client_a.drain_and_apply(Duration::from_millis(100)).await;

    client_a.update_field("handpan_brightness", 0.77).await;
    client_a.update_field("gong_size", 0.55).await;

    // Wait for server to persist
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Client B connects late
    let mut client_b = CollabClient::connect(server, &room).await;
    let _ = client_b.wait_for_join().await;

    // Client B should receive a snapshot with client A's state
    client_b.drain_and_apply(Duration::from_secs(3)).await;

    assert_eq!(client_b.read_field("handpan_brightness"), Some(0.77),
        "Late joiner should have handpan_brightness from client A");
    assert_eq!(client_b.read_field("gong_size"), Some(0.55),
        "Late joiner should have gong_size from client A");

    client_a.close().await;
    client_b.close().await;
}

/// Test: Full collaboration scenario — create room, join, update state, check sync,
/// send presence, verify avatars, late joiner gets everything.
#[tokio::test]
async fn e2e_full_collaboration_scenario() {
    let server = ensure_server().await;
    let room = unique_room("e2e-full-scenario");

    // === Phase 1: Client A creates room and sets initial state ===
    let mut client_a = CollabClient::connect(server, &room).await;
    let actor_a = client_a.wait_for_join().await;
    let _ = client_a.wait_for_participants(1).await;

    // Set presence
    client_a.send_presence(180.0, 3).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    client_a.drain_and_apply(Duration::from_millis(200)).await;

    // Set state
    client_a.update_field("handpan_brightness", 0.5).await;
    client_a.update_field("bpm", 120.0).await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    // === Phase 2: Client B joins ===
    let mut client_b = CollabClient::connect(server, &room).await;
    let actor_b = client_b.wait_for_join().await;
    assert_ne!(actor_a, actor_b);

    // Client B should see 2 participants, including A's presence
    let participants = client_b.wait_for_participants(2).await;
    assert_eq!(participants.len(), 2);
    let other = participants.iter().find(|p| p["is_self"] == false)
        .expect("Should see other participant");
    assert_eq!(other["avatar_hue"], 180.0, "B should see A's avatar_hue");

    // Client B should receive A's state via snapshot
    client_b.drain_and_apply(Duration::from_secs(2)).await;
    assert_eq!(client_b.read_field("handpan_brightness"), Some(0.5));
    assert_eq!(client_b.read_field("bpm"), Some(120.0));

    // Client A should also see 2 participants
    let _ = client_a.wait_for_participants(2).await;

    // === Phase 3: Client B updates state, A sees it ===
    let vv_before = client_b.doc.oplog_vv();
    client_b.doc.get_map("root").insert("gong_size", 0.7).unwrap();
    let update = client_b.doc.export(loro::ExportMode::updates(&vv_before)).unwrap();
    let mut msg = LORO_PREFIX.to_vec();
    msg.extend_from_slice(&update);
    client_b.transport.send_binary(msg).await.unwrap();

    let data = client_a.recv_loro_update_raw().await;
    client_a.doc.import(&data).unwrap();
    assert_eq!(client_a.read_field("gong_size"), Some(0.7));

    // === Phase 4: Client C joins late, gets everything ===
    let mut client_c = CollabClient::connect(server, &room).await;
    let _ = client_c.wait_for_join().await;
    let p3 = client_c.wait_for_participants(3).await;
    assert_eq!(p3.len(), 3);

    client_c.drain_and_apply(Duration::from_secs(2)).await;
    assert_eq!(client_c.read_field("handpan_brightness"), Some(0.5));
    assert_eq!(client_c.read_field("bpm"), Some(120.0));
    assert_eq!(client_c.read_field("gong_size"), Some(0.7));

    client_a.close().await;
    client_b.close().await;
    client_c.close().await;
}
