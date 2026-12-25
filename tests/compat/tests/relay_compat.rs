//! The Rust client against a running tether-relay: actor resolution, joining,
//! presence, Loro updates and snapshots, ephemeral broadcasts, and (distilled
//! from orbiter's collaboration tests) leaving, convergence, value round trips
//! and rejoining.
//!
//! Run with a relay on :6420 (or TETHER_RELAY_URL):
//!   cargo test -p tether-compat-tests -- --ignored --test-threads=1
//!
//! The server must be started externally before running these tests.
//! In CI, the workflow starts the server as a background service.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures_util::StreamExt;
use loro::LoroDoc;
use tether_client::transport::native::NativeTransport;
use tether_client::transport::{Transport, TransportMessage};
use tether_client::SyncError;

fn server_endpoint() -> String {
    std::env::var("TETHER_RELAY_URL").unwrap_or_else(|_| "http://127.0.0.1:6420".to_string())
}

// ─── Actor resolution (uses shared tether_client implementation) ─────────────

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
    impl futures_util::Stream<Item = Result<TransportMessage, SyncError>> + Unpin,
) {
    let gateway_url = tether_client::resolve_gateway_url(&server_endpoint(), room)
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
            Some(text.as_bytes()[4..].to_vec())
        }
        _ => None,
    }
}

async fn collect_messages(
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, SyncError>> + Unpin),
    timeout: Duration,
) -> Vec<TransportMessage> {
    let mut msgs = Vec::new();
    let deadline = tokio::time::Instant::now() + timeout;
    while let Ok(Some(Ok(msg))) = tokio::time::timeout_at(deadline, receiver.next()).await {
        msgs.push(msg);
    }
    msgs
}

async fn wait_for_ephemeral(
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, SyncError>> + Unpin),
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
    receiver: &mut (impl futures_util::Stream<Item = Result<TransportMessage, SyncError>> + Unpin),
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_resolve_actor_returns_gateway_url() {
    let url = tether_client::resolve_gateway_url(&server_endpoint(), "elx-resolve-test")
        .await
        .expect("Failed to resolve gateway URL");

    assert!(url.starts_with("ws://"), "got: {}", url);
    assert!(url.contains("/gateway/"), "got: {}", url);
    assert!(url.contains("/websocket/"), "got: {}", url);
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_resolve_same_room_is_idempotent() {
    let url1 = tether_client::resolve_gateway_url(&server_endpoint(), "elx-idempotent")
        .await
        .unwrap();
    let url2 = tether_client::resolve_gateway_url(&server_endpoint(), "elx-idempotent")
        .await
        .unwrap();
    assert_eq!(url1, url2);
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_different_rooms_get_different_actors() {
    let url_a = tether_client::resolve_gateway_url(&server_endpoint(), "elx-room-a")
        .await
        .unwrap();
    let url_b = tether_client::resolve_gateway_url(&server_endpoint(), "elx-room-b")
        .await
        .unwrap();
    assert_ne!(url_a, url_b);
}

// ─── Connection & join ──────────────────────────────────────────────────────

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
                && j["participants"].as_array().is_some_and(|a| a.len() == 2)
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
                    .is_some_and(|p| p["avatar_hue"] == 270.0)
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
    doc1.get_text("title").insert(0, "My Document").unwrap();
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
    doc2.get_text("body").insert(0, "Some content").unwrap();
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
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

// ─── Distilled from orbiter's collaboration tests ───────────────────────────
// orbiter's backend tests (session lifecycle, shared-field round trips,
// concurrent edits) exercised these relay behaviours through its own state
// model; here they are stated against the relay directly.

/// Joins and reads until the participants list: the room's state so far.
async fn join_and_sync(
    room: &str,
) -> (
    NativeTransport,
    impl futures_util::Stream<Item = Result<TransportMessage, SyncError>> + Unpin,
    LoroDoc,
) {
    let (t, mut r) = connect_to_room(room).await;
    let doc = LoroDoc::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        match tokio::time::timeout_at(deadline, r.next()).await {
            Ok(Some(Ok(msg))) => {
                if let Some(update) = parse_loro_update(&msg) {
                    doc.import(&update).unwrap();
                } else if parse_ephemeral(&msg).is_some_and(|j| j["type"] == "participantsChanged")
                {
                    break;
                }
            }
            other => panic!(
                "no participants list after joining: {:?}",
                other.map(|_| ())
            ),
        }
    }
    (t, r, doc)
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_participant_leaving_is_reported() {
    let room = unique_room("leave");
    let (mut t1, mut r1, _) = join_and_sync(&room).await;
    let (mut t2, _r2, _) = join_and_sync(&room).await;
    wait_for_ephemeral(
        &mut r1,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"].as_array().is_some_and(|a| a.len() == 2)
        },
        Duration::from_secs(5),
    )
    .await;

    t2.close().await.unwrap();
    wait_for_ephemeral(
        &mut r1,
        |j| {
            j["type"] == "participantsChanged"
                && j["participants"].as_array().is_some_and(|a| a.len() == 1)
        },
        Duration::from_secs(5),
    )
    .await;
    t1.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_concurrent_edits_converge() {
    let room = unique_room("converge");
    let (mut t1, mut r1, doc1) = join_and_sync(&room).await;
    let (mut t2, mut r2, doc2) = join_and_sync(&room).await;

    // Both edit the same map at once, on different keys, from the same version.
    let v1 = doc1.oplog_vv();
    doc1.get_map("state").insert("tempo", 92).unwrap();
    doc1.commit();
    let v2 = doc2.oplog_vv();
    doc2.get_map("state").insert("scale", "dorian").unwrap();
    doc2.commit();
    send_loro_update(
        &mut t1,
        &doc1.export(loro::ExportMode::updates(&v1)).unwrap(),
    )
    .await;
    send_loro_update(
        &mut t2,
        &doc2.export(loro::ExportMode::updates(&v2)).unwrap(),
    )
    .await;

    doc1.import(&wait_for_loro_update(&mut r1, Duration::from_secs(5)).await)
        .unwrap();
    doc2.import(&wait_for_loro_update(&mut r2, Duration::from_secs(5)).await)
        .unwrap();
    let expected = serde_json::json!({"state": {"tempo": 92, "scale": "dorian"}});
    assert_eq!(
        serde_json::to_value(doc1.get_deep_value()).unwrap(),
        expected
    );
    assert_eq!(
        serde_json::to_value(doc2.get_deep_value()).unwrap(),
        expected
    );

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_value_types_round_trip() {
    let room = unique_room("types");
    let (mut t1, _r1, doc1) = join_and_sync(&room).await;

    let v = doc1.oplog_vv();
    let m = doc1.get_map("fields");
    m.insert("text", "handpan").unwrap();
    m.insert("int", -7).unwrap();
    m.insert("float", 0.25).unwrap();
    m.insert("bool", true).unwrap();
    m.insert("null", loro::LoroValue::Null).unwrap();
    m.insert(
        "list",
        vec![loro::LoroValue::from(1), loro::LoroValue::from("two")],
    )
    .unwrap();
    let nested = m.insert_container("nested", loro::LoroMap::new()).unwrap();
    nested.insert("deep", "yes").unwrap();
    doc1.get_text("notes")
        .insert(0, "a text container")
        .unwrap();
    doc1.commit();
    send_loro_update(
        &mut t1,
        &doc1.export(loro::ExportMode::updates(&v)).unwrap(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;

    // A late joiner gets all of it, value for value, from the relay's snapshot.
    let (mut t2, _r2, doc2) = join_and_sync(&room).await;
    assert_eq!(doc2.get_deep_value(), doc1.get_deep_value());

    t1.close().await.unwrap();
    t2.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs a running relay: TETHER_RELAY_URL, default http://127.0.0.1:6420"]
async fn test_rejoining_client_catches_up() {
    let room = unique_room("rejoin");
    let (mut t1, _r1, doc1) = join_and_sync(&room).await;
    let v = doc1.oplog_vv();
    doc1.get_map("state").insert("step", 1).unwrap();
    doc1.commit();
    send_loro_update(
        &mut t1,
        &doc1.export(loro::ExportMode::updates(&v)).unwrap(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    t1.close().await.unwrap();

    // While it is away another client changes the room.
    let (mut t2, _r2, doc2) = join_and_sync(&room).await;
    let v = doc2.oplog_vv();
    doc2.get_map("state").insert("step", 2).unwrap();
    doc2.commit();
    send_loro_update(
        &mut t2,
        &doc2.export(loro::ExportMode::updates(&v)).unwrap(),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Coming back, it gets the room as it is now.
    let (mut t3, _r3, doc3) = join_and_sync(&room).await;
    assert_eq!(
        serde_json::to_value(doc3.get_deep_value()).unwrap(),
        serde_json::json!({"state": {"step": 2}})
    );
    t2.close().await.unwrap();
    t3.close().await.unwrap();
}

#[tokio::test]
#[ignore = "needs a running relay"]
async fn sync_client_receives_initial_state_live_edits_and_presence() {
    use std::sync::Arc;
    use tether_client::{Presence, RoomEvent, RoomHandle, SyncClient};
    use tokio::sync::RwLock;

    async fn wait_for_presence(room: &RoomHandle<NativeTransport>, own: bool, hue: f32, shape: u8) {
        tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(RoomEvent::ParticipantsChanged(ps)) = room.recv_event().await {
                if ps
                    .iter()
                    .any(|p| p.is_self == own && p.avatar_hue == hue && p.avatar_shape == shape)
                {
                    return;
                }
            }
            panic!("participant stream interrupted");
        })
        .await
        .expect("timed out waiting for presence");
    }

    let name = unique_room("high-level");
    let url = tether_client::resolve_gateway_url(&server_endpoint(), &name)
        .await
        .unwrap();
    let mut a = SyncClient::<NativeTransport>::new(&url);
    a.connect().await.unwrap();
    let first = a
        .join_room(&name, Arc::new(RwLock::new(LoroDoc::new())))
        .await
        .unwrap();
    first
        .doc()
        .write()
        .await
        .get_map("notes")
        .insert("initial", 1)
        .unwrap();
    first.sync_local_changes().await.unwrap();

    // A send can finish before the room processes the edit. Wait for the
    // following presence message on the same socket before joining a peer
    // that expects the edit in its initial snapshot.
    first
        .update_presence(Presence {
            avatar_hue: 12.0,
            avatar_shape: 1,
        })
        .await
        .unwrap();
    wait_for_presence(&first, true, 12.0, 1).await;

    let mut b = SyncClient::<NativeTransport>::new(&url);
    b.connect().await.unwrap();
    // The relay can deliver its snapshot before join_room attaches the document.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let local = LoroDoc::new();
    local.get_map("notes").insert("offline", 2).unwrap();
    let second = b
        .join_room(&name, Arc::new(RwLock::new(local)))
        .await
        .unwrap();
    assert!(second
        .doc()
        .read()
        .await
        .get_map("notes")
        .get("initial")
        .is_some());
    assert_eq!(second.participants().len(), 2);
    assert!(second
        .participants()
        .iter()
        .any(|p| p.is_self && p.connection_id == b.connection_id()));
    second.sync_local_changes().await.unwrap();
    first
        .doc()
        .write()
        .await
        .get_map("notes")
        .insert("live", 3)
        .unwrap();
    first.sync_local_changes().await.unwrap();
    first
        .update_presence(Presence {
            avatar_hue: 93.0,
            avatar_shape: 4,
        })
        .await
        .unwrap();

    wait_for_presence(&second, false, 93.0, 4).await;
    tokio::time::timeout(Duration::from_secs(5), async {
        assert!(second
            .doc()
            .read()
            .await
            .get_map("notes")
            .get("live")
            .is_some());
        while first
            .doc()
            .read()
            .await
            .get_map("notes")
            .get("offline")
            .is_none()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    second.leave().await.unwrap();
    assert!(!b.is_connected());
    assert!(second.sync_local_changes().await.is_err());
    assert!(matches!(
        tokio::time::timeout(Duration::from_secs(2), second.recv_event()).await,
        Ok(Some(RoomEvent::Disconnected))
    ));
    a.disconnect().await.unwrap();
}

#[tokio::test]
async fn credentials_reject_plaintext_and_unrelated_gateways_before_connecting() {
    let auth: tether_client::RelayCredentials = serde_json::from_value(serde_json::json!({
        "relay": "https://relay.example", "token": "test", "connect_ip": "127.0.0.1"
    }))
    .unwrap();
    for url in [
        "ws://relay.example/gateway/a/websocket/",
        "wss://relay.example.invalid/gateway/a/websocket/",
        "wss://relay.example:9999/gateway/a/websocket/",
        "wss://relay.example/other",
    ] {
        assert!(matches!(
            NativeTransport::connect_with_credentials(url, &auth).await,
            Err(SyncError::AccessDenied)
        ));
    }
}

#[tokio::test]
#[ignore = "needs a running relay"]
async fn health_identifies_the_relay() {
    let response = reqwest::get(format!(
        "{}/health",
        server_endpoint().trim_end_matches('/')
    ))
    .await
    .unwrap();
    assert_eq!(response.status(), reqwest::StatusCode::OK);
    let server = if std::env::var("TETHER_LEGACY_HEALTH").as_deref() == Ok("1") {
        "rivetkit-compatible"
    } else {
        "tether"
    };
    assert_eq!(
        response.json::<serde_json::Value>().await.unwrap(),
        serde_json::json!({"server": server, "status": "ok"})
    );
}

#[tokio::test]
#[ignore = "needs a running relay"]
async fn readiness_reports_available_storage() {
    // The pinned historical relay predates the probe.
    if std::env::var("TETHER_LEGACY_HEALTH").as_deref() == Ok("1") {
        return;
    }
    let url = format!("{}/ready", server_endpoint().trim_end_matches('/'));
    assert_eq!(
        reqwest::get(url).await.unwrap().status(),
        reqwest::StatusCode::OK
    );
}
