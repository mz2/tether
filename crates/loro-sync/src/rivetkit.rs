//! RivetKit actor resolution.
//!
//! RivetKit servers require a two-step connection flow:
//! 1. HTTP PUT `/actors` to resolve/create the actor → returns an `actor_id`
//! 2. WebSocket connect to `/gateway/{actor_id}/websocket/`
//!
//! This module provides the resolution step for both native and WASM targets.

use crate::error::SyncError;

/// Given a RivetKit base URL (e.g. `http://localhost:6420`) and a room name,
/// resolves the actor and returns the full WebSocket gateway URL.
///
/// The returned URL is ready to pass to `Transport::connect`.
pub async fn resolve_gateway_ws_url(
    base_url: &str,
    room_name: &str,
) -> Result<String, SyncError> {
    let actor_id = resolve_actor(base_url, room_name).await?;

    // Build gateway WebSocket URL: ws(s)://host/gateway/{actor_id}/websocket/
    let ws_url = if let Some(rest) = base_url.strip_prefix("https://") {
        format!("wss://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("http://") {
        format!("ws://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("wss://") {
        format!("wss://{rest}/gateway/{actor_id}/websocket/")
    } else if let Some(rest) = base_url.strip_prefix("ws://") {
        format!("ws://{rest}/gateway/{actor_id}/websocket/")
    } else {
        return Err(SyncError::ConnectionFailed(format!(
            "Unsupported URL scheme: {base_url}",
        )));
    };

    tracing::info!(ws_url = %ws_url, actor_id = %actor_id, "Resolved RivetKit gateway URL");
    Ok(ws_url)
}

/// Extract the HTTP base URL from any form of server URL.
/// Converts ws:// → http://, wss:// → https://, or passes http(s):// through.
pub fn to_http_base_url(url: &str) -> String {
    if let Some(rest) = url.strip_prefix("ws://") {
        format!("http://{}", rest.trim_end_matches('/'))
    } else if let Some(rest) = url.strip_prefix("wss://") {
        format!("https://{}", rest.trim_end_matches('/'))
    } else {
        url.trim_end_matches('/').to_string()
    }
}

/// Check if a URL looks like a RivetKit server URL (as opposed to a direct
/// WebSocket endpoint like the Rust loro-sync-server).
///
/// We treat any URL whose path ends with `/actors/room` as a RivetKit URL.
pub fn is_rivetkit_url(url: &str) -> bool {
    // Strip scheme
    let path_start = url.find("://").map(|i| i + 3).unwrap_or(0);
    let after_scheme = &url[path_start..];
    // Get path portion (after host)
    let path = after_scheme
        .find('/')
        .map(|i| &after_scheme[i..])
        .unwrap_or("/");
    let path = path.trim_end_matches('/');
    path.ends_with("/actors/room")
}

/// Strip the `/actors/room` suffix to get the RivetKit base endpoint.
pub fn strip_actor_path(url: &str) -> String {
    let url = url.trim_end_matches('/');
    if let Some(pos) = url.find("/actors/room") {
        url[..pos].to_string()
    } else {
        url.to_string()
    }
}

// ─── Native implementation ───────────────────────────────────────────────────

#[cfg(all(feature = "native", not(feature = "wasm")))]
async fn resolve_actor(base_url: &str, room_name: &str) -> Result<String, SyncError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream;

    let http_url = to_http_base_url(base_url);

    // Parse host:port from URL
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
        (
            host_port,
            if http_url.starts_with("https") {
                443
            } else {
                80
            },
        )
    };

    let body = serde_json::json!({
        "name": "room",
        "key": serde_json::to_string(&[room_name]).unwrap_or_else(|_| format!("[\"{}\"]", room_name)),
        "runner_name_selector": "",
        "crash_policy": "sleep"
    });
    let body_str = body.to_string();

    let request = format!(
        "PUT /actors HTTP/1.1\r\n\
         Host: {}\r\n\
         Content-Type: application/json\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\
         \r\n\
         {}",
        host_port,
        body_str.len(),
        body_str
    );

    tracing::debug!(host = %host, port = %port, "Resolving RivetKit actor");

    let mut stream = TcpStream::connect((host, port))
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("TCP connect failed: {}", e)))?;

    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("HTTP write failed: {}", e)))?;

    let mut response = Vec::new();
    stream
        .read_to_end(&mut response)
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("HTTP read failed: {}", e)))?;

    parse_actor_id_from_response(&response)
}

// ─── WASM implementation ─────────────────────────────────────────────────────

#[cfg(feature = "wasm")]
async fn resolve_actor(base_url: &str, room_name: &str) -> Result<String, SyncError> {
    use js_sys::{JSON, Uint8Array};
    use wasm_bindgen::JsCast;
    use wasm_bindgen_futures::JsFuture;
    use web_sys::{Request, RequestInit, RequestMode, Response};

    let http_url = to_http_base_url(base_url);
    let url = format!("{}/actors", http_url);

    let body = serde_json::json!({
        "name": "room",
        "key": serde_json::to_string(&[room_name]).unwrap_or_else(|_| format!("[\"{}\"]", room_name)),
        "runner_name_selector": "",
        "crash_policy": "sleep"
    });
    let body_str = body.to_string();

    let opts = RequestInit::new();
    opts.set_method("PUT");
    opts.set_mode(RequestMode::Cors);
    opts.set_body(&wasm_bindgen::JsValue::from_str(&body_str));

    let request = Request::new_with_str_and_init(&url, &opts)
        .map_err(|e| SyncError::ConnectionFailed(format!("Request creation failed: {:?}", e)))?;
    request
        .headers()
        .set("Content-Type", "application/json")
        .map_err(|e| SyncError::ConnectionFailed(format!("Header set failed: {:?}", e)))?;

    let global = js_sys::global();
    let resp_value = JsFuture::from(
        js_sys::Reflect::get(&global, &wasm_bindgen::JsValue::from_str("fetch"))
            .ok()
            .and_then(|f| f.dyn_into::<js_sys::Function>().ok())
            .map(|fetch_fn| {
                fetch_fn
                    .call1(&global, &request)
                    .expect("fetch call failed")
            })
            .and_then(|p| p.dyn_into::<js_sys::Promise>().ok())
            .ok_or_else(|| SyncError::ConnectionFailed("fetch not available".into()))?,
    )
    .await
    .map_err(|e| SyncError::ConnectionFailed(format!("Fetch failed: {:?}", e)))?;

    let resp: Response = resp_value
        .dyn_into()
        .map_err(|_| SyncError::ConnectionFailed("Invalid fetch response".into()))?;

    if !resp.ok() {
        return Err(SyncError::ConnectionFailed(format!(
            "Actor resolve HTTP {}: {}",
            resp.status(),
            resp.status_text()
        )));
    }

    let json_promise = resp
        .text()
        .map_err(|e| SyncError::ConnectionFailed(format!("Response text failed: {:?}", e)))?;
    let json_value = JsFuture::from(json_promise)
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("Response read failed: {:?}", e)))?;
    let json_str = json_value
        .as_string()
        .ok_or_else(|| SyncError::ConnectionFailed("Response not a string".into()))?;

    extract_actor_id(&json_str)
}

// ─── Shared JSON parsing ────────────────────────────────────────────────────

/// Parse the actor_id from a RivetKit `/actors` PUT response JSON body.
fn extract_actor_id(json: &str) -> Result<String, SyncError> {
    let parsed: serde_json::Value = serde_json::from_str(json)
        .map_err(|e| SyncError::ConnectionFailed(format!("Invalid JSON response: {}", e)))?;

    parsed["actor"]["actor_id"]
        .as_str()
        .map(|s| s.to_string())
        .ok_or_else(|| {
            SyncError::ConnectionFailed(format!(
                "Missing actor.actor_id in response: {}",
                json
            ))
        })
}

/// Parse actor_id from a raw HTTP response (native only).
#[cfg(all(feature = "native", not(feature = "wasm")))]
fn parse_actor_id_from_response(response: &[u8]) -> Result<String, SyncError> {
    let response_str = String::from_utf8_lossy(response);

    // Find the body (after \r\n\r\n)
    let body = response_str
        .find("\r\n\r\n")
        .map(|i| &response_str[i + 4..])
        .unwrap_or(&response_str);

    // Check HTTP status
    if let Some(first_line) = response_str.lines().next() {
        if !first_line.contains("200") {
            return Err(SyncError::ConnectionFailed(format!(
                "Actor resolve failed: {} — body: {}",
                first_line, body
            )));
        }
    }

    extract_actor_id(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_rivetkit_url() {
        assert!(is_rivetkit_url("ws://localhost:6420/actors/room"));
        assert!(is_rivetkit_url("ws://localhost:6420/actors/room/"));
        assert!(is_rivetkit_url("wss://sync.example.com/actors/room"));
        assert!(is_rivetkit_url("http://localhost:6420/actors/room"));

        assert!(!is_rivetkit_url("ws://localhost:9000/ws"));
        assert!(!is_rivetkit_url("ws://localhost:6420/gateway/abc/websocket/"));
        assert!(!is_rivetkit_url("ws://localhost:6420"));
    }

    #[test]
    fn test_strip_actor_path() {
        assert_eq!(
            strip_actor_path("ws://localhost:6420/actors/room"),
            "ws://localhost:6420"
        );
        assert_eq!(
            strip_actor_path("ws://localhost:6420/actors/room/"),
            "ws://localhost:6420"
        );
        assert_eq!(
            strip_actor_path("http://localhost:6420/actors/room"),
            "http://localhost:6420"
        );
    }

    #[test]
    fn test_to_http_base_url() {
        assert_eq!(
            to_http_base_url("ws://localhost:6420/actors/room"),
            "http://localhost:6420/actors/room"
        );
        assert_eq!(
            to_http_base_url("wss://sync.example.com/actors/room"),
            "https://sync.example.com/actors/room"
        );
        assert_eq!(
            to_http_base_url("http://localhost:6420"),
            "http://localhost:6420"
        );
    }

    #[test]
    fn test_extract_actor_id() {
        let json = r#"{"actor":{"actor_id":"abc123","name":"room"},"created":true}"#;
        assert_eq!(extract_actor_id(json).unwrap(), "abc123");
    }

    #[test]
    fn test_extract_actor_id_missing() {
        let json = r#"{"error":"not found"}"#;
        assert!(extract_actor_id(json).is_err());
    }
}
