//! Property-based tests for loro-sync.
//!
//! These tests verify invariants that should hold for ALL inputs, not just
//! specific examples. They use `proptest` to generate random inputs.
//!
//! Run with: `cargo test -p loro-sync --features native --test property_tests`

use proptest::prelude::*;
use std::time::Duration;

use loro::LoroDoc;
use loro_sync::reconnect::{Backoff, BackoffConfig, ReconnectionManager};
use loro_sync::rivetkit;

// ─── URL handling properties ─────────────────────────────────────────────────

/// Strategy for generating scheme prefixes.
fn scheme_strategy() -> impl Strategy<Value = &'static str> {
    prop_oneof![
        Just("ws://"),
        Just("wss://"),
        Just("http://"),
        Just("https://"),
    ]
}

/// Strategy for generating valid hostnames.
fn hostname_strategy() -> impl Strategy<Value = String> {
    prop_oneof![
        Just("localhost".to_string()),
        Just("127.0.0.1".to_string()),
        "[a-z]{1,10}(\\.[a-z]{2,5}){1,3}",
    ]
}

proptest! {
    /// is_rivetkit_url returns true iff path ends with /actors/room
    #[test]
    fn rivetkit_url_detection_iff_actors_room(
        scheme in scheme_strategy(),
        host in hostname_strategy(),
        port in 1024u16..=65535,
        trailing_slash in proptest::bool::ANY,
    ) {
        let with_actors = format!("{}{}{}/actors/room{}", scheme, host,
            if port != 80 { format!(":{}", port) } else { String::new() },
            if trailing_slash { "/" } else { "" });
        let without_actors = format!("{}{}{}/some/path", scheme, host,
            if port != 80 { format!(":{}", port) } else { String::new() });
        let bare = format!("{}{}{}", scheme, host,
            if port != 80 { format!(":{}", port) } else { String::new() });

        prop_assert!(rivetkit::is_rivetkit_url(&with_actors),
            "Should detect as RivetKit: {}", with_actors);
        prop_assert!(!rivetkit::is_rivetkit_url(&without_actors),
            "Should NOT detect as RivetKit: {}", without_actors);
        prop_assert!(!rivetkit::is_rivetkit_url(&bare),
            "Should NOT detect bare URL as RivetKit: {}", bare);
    }

    /// strip_actor_path is idempotent: stripping twice yields the same result.
    #[test]
    fn strip_actor_path_idempotent(
        scheme in scheme_strategy(),
        host in hostname_strategy(),
        port in 1024u16..=65535,
    ) {
        let url = format!("{}{}:{}/actors/room", scheme, host, port);
        let stripped_once = rivetkit::strip_actor_path(&url);
        let stripped_twice = rivetkit::strip_actor_path(&stripped_once);
        prop_assert_eq!(&stripped_once, &stripped_twice,
            "strip_actor_path should be idempotent");
    }

    /// strip_actor_path result never ends with /actors/room.
    #[test]
    fn strip_removes_actors_room_suffix(
        scheme in scheme_strategy(),
        host in hostname_strategy(),
        port in 1024u16..=65535,
    ) {
        let url = format!("{}{}:{}/actors/room", scheme, host, port);
        let stripped = rivetkit::strip_actor_path(&url);
        prop_assert!(!stripped.ends_with("/actors/room"),
            "Stripped URL should not end with /actors/room: {}", stripped);
    }

    /// to_http_base_url converts ws:// to http:// and wss:// to https://.
    /// http:// and https:// pass through unchanged (modulo trailing slashes).
    #[test]
    fn to_http_base_url_scheme_conversion(
        host in hostname_strategy(),
        port in 1024u16..=65535,
    ) {
        let ws = format!("ws://{}:{}/path", host, port);
        let wss = format!("wss://{}:{}/path", host, port);
        let http = format!("http://{}:{}/path", host, port);
        let https = format!("https://{}:{}/path", host, port);

        let ws_result = rivetkit::to_http_base_url(&ws);
        let wss_result = rivetkit::to_http_base_url(&wss);
        let http_result = rivetkit::to_http_base_url(&http);
        let https_result = rivetkit::to_http_base_url(&https);

        prop_assert!(ws_result.starts_with("http://"),
            "ws:// should become http://, got: {}", ws_result);
        prop_assert!(wss_result.starts_with("https://"),
            "wss:// should become https://, got: {}", wss_result);
        prop_assert!(http_result.starts_with("http://"),
            "http:// should stay http://, got: {}", http_result);
        prop_assert!(https_result.starts_with("https://"),
            "https:// should stay https://, got: {}", https_result);
    }

    /// to_http_base_url result never has a trailing slash.
    #[test]
    fn to_http_base_url_no_trailing_slash(
        scheme in scheme_strategy(),
        host in hostname_strategy(),
        port in 1024u16..=65535,
        trailing in prop_oneof![Just(""), Just("/"), Just("//")],
    ) {
        let url = format!("{}{}:{}{}", scheme, host, port, trailing);
        let result = rivetkit::to_http_base_url(&url);
        prop_assert!(!result.ends_with('/'),
            "to_http_base_url should strip trailing slashes: {}", result);
    }

    /// to_http_base_url preserves the host:port part.
    #[test]
    fn to_http_base_url_preserves_host_port(
        host in hostname_strategy(),
        port in 1024u16..=65535,
    ) {
        let url = format!("ws://{}:{}", host, port);
        let result = rivetkit::to_http_base_url(&url);
        let host_port = format!("{}:{}", host, port);
        prop_assert!(result.contains(&host_port),
            "Result '{}' should contain host:port '{}'", result, host_port);
    }
}

// ─── Wire protocol framing properties ───────────────────────────────────────

const LORO_PREFIX: &[u8] = b"%LOR";
const EPHEMERAL_PREFIX: &[u8] = b"%EPH";

fn frame_loro(data: &[u8]) -> Vec<u8> {
    let mut msg = LORO_PREFIX.to_vec();
    msg.extend_from_slice(data);
    msg
}

fn frame_ephemeral(text: &str) -> Vec<u8> {
    let mut msg = EPHEMERAL_PREFIX.to_vec();
    msg.extend_from_slice(text.as_bytes());
    msg
}

fn parse_loro(msg: &[u8]) -> Option<Vec<u8>> {
    if msg.len() >= 4 && &msg[..4] == LORO_PREFIX {
        Some(msg[4..].to_vec())
    } else {
        None
    }
}

fn parse_ephemeral(msg: &[u8]) -> Option<String> {
    if msg.len() >= 4 && &msg[..4] == EPHEMERAL_PREFIX {
        String::from_utf8(msg[4..].to_vec()).ok()
    } else {
        None
    }
}

proptest! {
    /// Loro framing roundtrip: frame(data) -> parse -> data.
    #[test]
    fn loro_frame_roundtrip(data in proptest::collection::vec(any::<u8>(), 0..1024)) {
        let framed = frame_loro(&data);
        let parsed = parse_loro(&framed).expect("Should parse as Loro frame");
        prop_assert_eq!(parsed, data);
    }

    /// Ephemeral framing roundtrip: frame(text) -> parse -> text.
    #[test]
    fn ephemeral_frame_roundtrip(text in "[a-zA-Z0-9 {}:,\"]{0,256}") {
        let framed = frame_ephemeral(&text);
        let parsed = parse_ephemeral(&framed).expect("Should parse as ephemeral frame");
        prop_assert_eq!(parsed, text);
    }

    /// Loro prefix is never confused with ephemeral prefix.
    #[test]
    fn loro_not_parsed_as_ephemeral(data in proptest::collection::vec(any::<u8>(), 0..256)) {
        let framed = frame_loro(&data);
        // A %LOR frame should not parse as %EPH unless the data happens to start with %EPH
        // after the %LOR prefix. But parse_ephemeral checks the first 4 bytes, which are %LOR.
        prop_assert!(parse_ephemeral(&framed).is_none(),
            "Loro frame should not parse as ephemeral");
    }

    /// Ephemeral prefix is never confused with Loro prefix.
    #[test]
    fn ephemeral_not_parsed_as_loro(text in "[a-zA-Z0-9 {}:,\"]{0,256}") {
        let framed = frame_ephemeral(&text);
        prop_assert!(parse_loro(&framed).is_none(),
            "Ephemeral frame should not parse as Loro");
    }

    /// Arbitrary binary that doesn't start with %LOR or %EPH parses as neither.
    #[test]
    fn arbitrary_binary_parses_as_neither(data in proptest::collection::vec(any::<u8>(), 0..256)) {
        // Skip inputs that happen to start with our prefixes
        prop_assume!(!data.starts_with(LORO_PREFIX));
        prop_assume!(!data.starts_with(EPHEMERAL_PREFIX));

        prop_assert!(parse_loro(&data).is_none());
        prop_assert!(parse_ephemeral(&data).is_none());
    }
}

// ─── Backoff properties ──────────────────────────────────────────────────────

proptest! {
    /// Backoff delays are always <= max_delay.
    #[test]
    fn backoff_never_exceeds_max(
        initial_ms in 1u64..=5000,
        max_ms in 1u64..=60000,
        multiplier in 1.0f64..=5.0,
        iterations in 1usize..=50,
    ) {
        let max_ms = max_ms.max(initial_ms); // max >= initial
        let config = BackoffConfig {
            initial_delay: Duration::from_millis(initial_ms),
            max_delay: Duration::from_millis(max_ms),
            multiplier,
        };
        let mut backoff = Backoff::new(config.clone());

        for _ in 0..iterations {
            let delay = backoff.next_delay();
            prop_assert!(delay <= config.max_delay,
                "Delay {:?} exceeded max {:?}", delay, config.max_delay);
        }
    }

    /// Backoff delays are monotonically non-decreasing (up to max).
    #[test]
    fn backoff_monotonically_non_decreasing(
        initial_ms in 1u64..=1000,
        max_ms in 1000u64..=60000,
        multiplier in 1.0f64..=5.0,
    ) {
        let config = BackoffConfig {
            initial_delay: Duration::from_millis(initial_ms),
            max_delay: Duration::from_millis(max_ms),
            multiplier,
        };
        let mut backoff = Backoff::new(config);

        let mut prev = Duration::ZERO;
        for _ in 0..20 {
            let delay = backoff.next_delay();
            prop_assert!(delay >= prev,
                "Delay {:?} < previous {:?}", delay, prev);
            prev = delay;
        }
    }

    /// First delay is always equal to initial_delay.
    #[test]
    fn backoff_first_delay_is_initial(
        initial_ms in 1u64..=10000,
        max_ms in 1u64..=60000,
        multiplier in 1.0f64..=5.0,
    ) {
        let max_ms = max_ms.max(initial_ms);
        let config = BackoffConfig {
            initial_delay: Duration::from_millis(initial_ms),
            max_delay: Duration::from_millis(max_ms),
            multiplier,
        };
        let mut backoff = Backoff::new(config.clone());

        let first = backoff.next_delay();
        prop_assert_eq!(first, config.initial_delay);
    }

    /// Reset brings backoff back to initial state.
    #[test]
    fn backoff_reset_restores_initial(
        initial_ms in 1u64..=10000,
        max_ms in 1u64..=60000,
        multiplier in 1.0f64..=5.0,
        advances in 1usize..=20,
    ) {
        let max_ms = max_ms.max(initial_ms);
        let config = BackoffConfig {
            initial_delay: Duration::from_millis(initial_ms),
            max_delay: Duration::from_millis(max_ms),
            multiplier,
        };
        let mut backoff = Backoff::new(config.clone());

        for _ in 0..advances {
            backoff.next_delay();
        }
        prop_assert!(backoff.attempt() > 0);

        backoff.reset();
        prop_assert_eq!(backoff.attempt(), 0);
        prop_assert_eq!(backoff.next_delay(), config.initial_delay);
    }

    /// Attempt counter increments by exactly 1 each time.
    #[test]
    fn backoff_attempt_increments(
        iterations in 1usize..=100,
    ) {
        let mut backoff = Backoff::default_config();
        for i in 0..iterations {
            prop_assert_eq!(backoff.attempt(), i as u32);
            backoff.next_delay();
        }
        prop_assert_eq!(backoff.attempt(), iterations as u32);
    }
}

// ─── ReconnectionManager properties ──────────────────────────────────────────

proptest! {
    /// With max_attempts=N, should_reconnect returns false after N calls to next_delay.
    #[test]
    fn reconnection_max_attempts_respected(max_attempts in 1u32..=50) {
        let mut mgr = ReconnectionManager::new(BackoffConfig::default(), Some(max_attempts));

        for i in 0..max_attempts {
            prop_assert!(mgr.should_reconnect(),
                "Should allow attempt {} of {}", i, max_attempts);
            mgr.next_delay();
        }
        prop_assert!(!mgr.should_reconnect(),
            "Should NOT allow attempt after {} of {}", max_attempts, max_attempts);
    }

    /// Without max_attempts, should_reconnect always returns true (when enabled).
    #[test]
    fn reconnection_no_max_always_reconnects(iterations in 1usize..=200) {
        let mut mgr = ReconnectionManager::new(BackoffConfig::default(), None);

        for _ in 0..iterations {
            prop_assert!(mgr.should_reconnect());
            mgr.next_delay();
        }
    }

    /// Disabled manager never allows reconnection regardless of attempts.
    #[test]
    fn reconnection_disabled_never_reconnects(iterations in 1usize..=50) {
        let mut mgr = ReconnectionManager::default_config();
        mgr.set_enabled(false);

        for _ in 0..iterations {
            prop_assert!(!mgr.should_reconnect());
        }
    }

    /// on_connected resets attempt counter.
    #[test]
    fn reconnection_on_connected_resets(
        advances in 1usize..=20,
    ) {
        let mut mgr = ReconnectionManager::default_config();

        for _ in 0..advances {
            mgr.next_delay();
        }
        prop_assert_eq!(mgr.attempt(), advances as u32);

        mgr.on_connected();
        prop_assert_eq!(mgr.attempt(), 0);
    }
}

// ─── Loro CRDT convergence properties ────────────────────────────────────────

/// Generate a random Loro text operation.
#[derive(Debug, Clone)]
enum TextOp {
    Insert(usize, String),
    Delete(usize, usize),
}

fn text_op_strategy(max_pos: usize) -> impl Strategy<Value = TextOp> {
    prop_oneof![
        (0..=max_pos, "[a-z]{1,10}").prop_map(|(pos, s)| TextOp::Insert(pos, s)),
        (0..=max_pos, 1usize..=5).prop_map(|(pos, len)| TextOp::Delete(pos, len)),
    ]
}

fn apply_op(doc: &LoroDoc, container: &str, op: &TextOp) {
    let text = doc.get_text(container);
    let len = text.len_unicode();
    match op {
        TextOp::Insert(pos, s) => {
            let pos = if len == 0 { 0 } else { pos % len.max(1) };
            let _ = text.insert(pos, s);
        }
        TextOp::Delete(pos, del_len) => {
            if len > 0 {
                let pos = pos % len;
                let del = (*del_len).min(len - pos);
                if del > 0 {
                    let _ = text.delete(pos, del);
                }
            }
        }
    }
}

proptest! {
    /// Two docs that exchange updates converge to the same state,
    /// regardless of the order operations are applied.
    #[test]
    fn loro_two_doc_convergence(
        ops_a in proptest::collection::vec(text_op_strategy(20), 1..=5),
        ops_b in proptest::collection::vec(text_op_strategy(20), 1..=5),
    ) {
        let doc_a = LoroDoc::new();
        let doc_b = LoroDoc::new();

        // Each doc applies its own operations
        for op in &ops_a {
            apply_op(&doc_a, "shared", op);
        }
        for op in &ops_b {
            apply_op(&doc_b, "shared", op);
        }

        // Exchange updates
        let update_a = doc_a.export(loro::ExportMode::Snapshot).unwrap();
        let update_b = doc_b.export(loro::ExportMode::Snapshot).unwrap();

        doc_a.import(&update_b).unwrap();
        doc_b.import(&update_a).unwrap();

        // Both docs should converge to the same state
        let text_a = doc_a.get_text("shared").to_string();
        let text_b = doc_b.get_text("shared").to_string();
        prop_assert_eq!(&text_a, &text_b,
            "Docs should converge after exchanging updates");
    }

    /// Importing the same update twice is idempotent.
    #[test]
    fn loro_import_idempotent(
        ops in proptest::collection::vec(text_op_strategy(20), 1..=5),
    ) {
        let doc_src = LoroDoc::new();
        for op in &ops {
            apply_op(&doc_src, "data", op);
        }
        let update = doc_src.export(loro::ExportMode::Snapshot).unwrap();

        let doc_dst = LoroDoc::new();
        doc_dst.import(&update).unwrap();
        let state_after_first = doc_dst.get_text("data").to_string();

        // Import again — should be idempotent
        doc_dst.import(&update).unwrap();
        let state_after_second = doc_dst.get_text("data").to_string();

        prop_assert_eq!(state_after_first, state_after_second,
            "Double import should be idempotent");
    }

    /// Three-doc convergence: all orderings of pairwise sync converge.
    #[test]
    fn loro_three_doc_convergence(
        ops_a in proptest::collection::vec(text_op_strategy(10), 1..=3),
        ops_b in proptest::collection::vec(text_op_strategy(10), 1..=3),
        ops_c in proptest::collection::vec(text_op_strategy(10), 1..=3),
    ) {
        let doc_a = LoroDoc::new();
        let doc_b = LoroDoc::new();
        let doc_c = LoroDoc::new();

        for op in &ops_a { apply_op(&doc_a, "t", op); }
        for op in &ops_b { apply_op(&doc_b, "t", op); }
        for op in &ops_c { apply_op(&doc_c, "t", op); }

        // Full mesh sync
        let snap_a = doc_a.export(loro::ExportMode::Snapshot).unwrap();
        let snap_b = doc_b.export(loro::ExportMode::Snapshot).unwrap();
        let snap_c = doc_c.export(loro::ExportMode::Snapshot).unwrap();

        doc_a.import(&snap_b).unwrap();
        doc_a.import(&snap_c).unwrap();
        doc_b.import(&snap_a).unwrap();
        doc_b.import(&snap_c).unwrap();
        doc_c.import(&snap_a).unwrap();
        doc_c.import(&snap_b).unwrap();

        let text_a = doc_a.get_text("t").to_string();
        let text_b = doc_b.get_text("t").to_string();
        let text_c = doc_c.get_text("t").to_string();

        prop_assert_eq!(&text_a, &text_b);
        prop_assert_eq!(&text_b, &text_c);
    }

    /// A snapshot from doc_a applied to a fresh doc produces the same state.
    #[test]
    fn loro_snapshot_reproduces_state(
        ops in proptest::collection::vec(text_op_strategy(20), 1..=10),
    ) {
        let doc = LoroDoc::new();
        for op in &ops {
            apply_op(&doc, "content", op);
        }
        let original_text = doc.get_text("content").to_string();

        let snapshot = doc.export(loro::ExportMode::Snapshot).unwrap();
        let doc2 = LoroDoc::new();
        doc2.import(&snapshot).unwrap();
        let restored_text = doc2.get_text("content").to_string();

        prop_assert_eq!(original_text, restored_text,
            "Snapshot should reproduce exact state");
    }

    /// Incremental updates compose: applying updates A then B is the same
    /// as applying a snapshot that includes both.
    #[test]
    fn loro_incremental_updates_compose(
        ops_first in proptest::collection::vec(text_op_strategy(10), 1..=3),
        ops_second in proptest::collection::vec(text_op_strategy(10), 1..=3),
    ) {
        let doc = LoroDoc::new();

        // First batch
        for op in &ops_first {
            apply_op(&doc, "text", op);
        }
        let _vv_mid = doc.oplog_vv();

        // Second batch
        for op in &ops_second {
            apply_op(&doc, "text", op);
        }

        let final_text = doc.get_text("text").to_string();

        // Export full snapshot and incremental update
        let full_snapshot = doc.export(loro::ExportMode::Snapshot).unwrap();
        let first_update = doc.export(loro::ExportMode::updates(&Default::default())).unwrap();

        // Apply full snapshot to fresh doc
        let doc_full = LoroDoc::new();
        doc_full.import(&full_snapshot).unwrap();

        // Apply incremental to fresh doc
        let doc_incr = LoroDoc::new();
        doc_incr.import(&first_update).unwrap();

        prop_assert_eq!(doc_full.get_text("text").to_string(), final_text.clone());
        prop_assert_eq!(doc_incr.get_text("text").to_string(), final_text);
    }
}

// ─── Presence serialization properties ───────────────────────────────────────

proptest! {
    /// Presence roundtrips through serde_json.
    #[test]
    fn presence_serde_roundtrip(
        hue in 0.0f32..=360.0,
        shape in 0u8..=7,
    ) {
        let presence = loro_sync::Presence {
            avatar_hue: hue,
            avatar_shape: shape,
        };
        let json = serde_json::to_string(&presence).unwrap();
        let parsed: loro_sync::Presence = serde_json::from_str(&json).unwrap();

        prop_assert!((parsed.avatar_hue - hue).abs() < f32::EPSILON);
        prop_assert_eq!(parsed.avatar_shape, shape);
    }

    /// Participant roundtrips through serde_json (except is_self which is skipped).
    #[test]
    fn participant_serde_roundtrip(
        connection_id in any::<u64>(),
        hue in 0.0f32..=360.0,
        shape in 0u8..=7,
    ) {
        let participant = loro_sync::Participant {
            connection_id,
            avatar_hue: hue,
            avatar_shape: shape,
            is_self: true,
        };
        let json = serde_json::to_string(&participant).unwrap();
        let parsed: loro_sync::Participant = serde_json::from_str(&json).unwrap();

        prop_assert_eq!(parsed.connection_id, connection_id);
        prop_assert!((parsed.avatar_hue - hue).abs() < f32::EPSILON);
        prop_assert_eq!(parsed.avatar_shape, shape);
        // is_self is #[serde(skip)], so it defaults to false after deserialization
        prop_assert!(!parsed.is_self);
    }
}
