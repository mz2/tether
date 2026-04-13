//! Actor resolution for the RivetKit-compatible sync server protocol.
//!
//! Before connecting a WebSocket, the client must resolve a room name
//! to a gateway WebSocket URL via a PUT /actors REST call:
//!
//! 1. PUT `{base_url}/actors` with room info → server returns `actor_id`
//! 2. Connect WebSocket to `{base_url}/gateway/{actor_id}/websocket/`

use crate::SyncError;

/// Request body for actor resolution.
fn actor_request_body(room_id: &str) -> String {
    serde_json::json!({
        "name": "room",
        "key": serde_json::to_string(&[room_id]).unwrap_or_else(|_| format!("[\"{}\"]", room_id)),
        "runner_name_selector": "",
        "crash_policy": "sleep"
    })
    .to_string()
}

/// Convert a base URL to its HTTP equivalent for REST calls.
fn to_http_url(base_url: &str) -> String {
    if let Some(rest) = base_url.strip_prefix("ws://") {
        format!("http://{}", rest.trim_end_matches('/'))
    } else if let Some(rest) = base_url.strip_prefix("wss://") {
        format!("https://{}", rest.trim_end_matches('/'))
    } else {
        base_url.trim_end_matches('/').to_string()
    }
}

/// Build the gateway WebSocket URL from a base URL and actor_id.
fn build_gateway_url(base_url: &str, actor_id: &str) -> String {
    let (scheme, host) = if base_url.starts_with("wss://") || base_url.starts_with("https://") {
        (
            "wss",
            base_url
                .trim_start_matches("wss://")
                .trim_start_matches("https://")
                .trim_end_matches('/'),
        )
    } else {
        (
            "ws",
            base_url
                .trim_start_matches("ws://")
                .trim_start_matches("http://")
                .trim_end_matches('/'),
        )
    };
    format!("{scheme}://{host}/gateway/{actor_id}/websocket/")
}

/// Resolve a room to a gateway WebSocket URL.
///
/// Sends PUT /actors to the server and returns the full WebSocket URL
/// for the room's gateway endpoint.
///
/// If the URL already contains a `/gateway/` path (i.e. is already resolved),
/// it is returned as-is. If the URL contains `/actors/room` or similar path
/// suffixes, they are stripped to derive the base URL before resolution.
pub async fn resolve_gateway_url(base_url: &str, room_id: &str) -> Result<String, SyncError> {
    // Already a resolved gateway URL — return as-is
    if base_url.contains("/gateway/") {
        return Ok(base_url.to_string());
    }

    // Strip known path suffixes to get the base server URL
    let base = strip_path_suffix(base_url);
    let actor_id = resolve_actor_id(&base, room_id).await?;
    Ok(build_gateway_url(&base, &actor_id))
}

/// Strip known path suffixes (/actors/room, /ws, etc.) from a server URL
/// to derive the base URL for actor resolution.
fn strip_path_suffix(url: &str) -> String {
    // Find the scheme + host portion
    let scheme_end = url.find("://").map(|i| i + 3).unwrap_or(0);
    let host_end = url[scheme_end..].find('/').map(|i| i + scheme_end);
    match host_end {
        Some(i) => url[..i].to_string(),
        None => url.to_string(),
    }
}

/// Platform-specific actor resolution implementation.
async fn resolve_actor_id(base_url: &str, room_id: &str) -> Result<String, SyncError> {
    let http_url = to_http_url(base_url);
    let url = format!("{http_url}/actors");
    let body = actor_request_body(room_id);

    #[cfg(feature = "native")]
    {
        resolve_actor_id_native(&url, &body).await
    }

    #[cfg(feature = "wasm")]
    {
        resolve_actor_id_wasm(&url, &body).await
    }

    #[cfg(not(any(feature = "native", feature = "wasm")))]
    {
        let _ = (url, body);
        Err(SyncError::ConnectionFailed(
            "No transport feature enabled (need 'native' or 'wasm')".into(),
        ))
    }
}

#[cfg(feature = "native")]
async fn resolve_actor_id_native(url: &str, body: &str) -> Result<String, SyncError> {
    let client = reqwest::Client::new();
    let resp = client
        .put(url)
        .header("Content-Type", "application/json")
        .body(body.to_string())
        .send()
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("Actor resolve request failed: {e}")))?;

    if !resp.status().is_success() {
        return Err(SyncError::ConnectionFailed(format!(
            "Actor resolve returned status {}",
            resp.status()
        )));
    }

    let json: serde_json::Value = resp
        .json()
        .await
        .map_err(|e| SyncError::ConnectionFailed(format!("Invalid JSON response: {e}")))?;

    json["actor"]["actor_id"]
        .as_str()
        .map(|s| s.to_string())
        .ok_or_else(|| {
            SyncError::ConnectionFailed(format!(
                "Missing actor.actor_id in response: {}",
                json
            ))
        })
}

#[cfg(feature = "wasm")]
async fn resolve_actor_id_wasm(url: &str, body: &str) -> Result<String, SyncError> {
    use wasm_bindgen::JsCast;
    use web_sys::{Request, RequestInit, RequestMode, Response};

    let mut opts = RequestInit::new();
    opts.method("PUT");
    opts.mode(RequestMode::Cors);
    opts.body(Some(&wasm_bindgen::JsValue::from_str(body)));

    let request = Request::new_with_str_and_init(url, &opts)
        .map_err(|e| SyncError::ConnectionFailed(format!("Failed to create request: {e:?}")))?;
    request
        .headers()
        .set("Content-Type", "application/json")
        .map_err(|e| SyncError::ConnectionFailed(format!("Failed to set header: {e:?}")))?;

    let global = js_sys::global();
    let fetch = js_sys::Reflect::get(&global, &wasm_bindgen::JsValue::from_str("fetch"))
        .map_err(|_| SyncError::ConnectionFailed("fetch not available".into()))?;
    let fetch: js_sys::Function = fetch
        .dyn_into()
        .map_err(|_| SyncError::ConnectionFailed("fetch is not a function".into()))?;

    let resp_value = wasm_bindgen_futures::JsFuture::from(js_sys::Promise::from(
        fetch
            .call1(&wasm_bindgen::JsValue::undefined(), &request)
            .map_err(|e| SyncError::ConnectionFailed(format!("fetch call failed: {e:?}")))?,
    ))
    .await
    .map_err(|e| SyncError::ConnectionFailed(format!("fetch failed: {e:?}")))?;

    let resp: Response = resp_value
        .dyn_into()
        .map_err(|_| SyncError::ConnectionFailed("response is not a Response".into()))?;

    if !resp.ok() {
        return Err(SyncError::ConnectionFailed(format!(
            "Actor resolve returned status {}",
            resp.status()
        )));
    }

    let json = wasm_bindgen_futures::JsFuture::from(
        resp.json()
            .map_err(|e| SyncError::ConnectionFailed(format!("json() failed: {e:?}")))?,
    )
    .await
    .map_err(|e| SyncError::ConnectionFailed(format!("json parse failed: {e:?}")))?;

    let actor_id = js_sys::Reflect::get(&json, &wasm_bindgen::JsValue::from_str("actor"))
        .ok()
        .and_then(|actor| {
            js_sys::Reflect::get(&actor, &wasm_bindgen::JsValue::from_str("actor_id")).ok()
        })
        .and_then(|v| v.as_string())
        .ok_or_else(|| {
            let debug = js_sys::JSON::stringify(&json)
                .map(String::from)
                .unwrap_or_default();
            SyncError::ConnectionFailed(format!("Missing actor.actor_id in response: {debug}"))
        })?;

    Ok(actor_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_to_http_url() {
        assert_eq!(to_http_url("ws://localhost:6420"), "http://localhost:6420");
        assert_eq!(to_http_url("wss://example.com"), "https://example.com");
        assert_eq!(
            to_http_url("https://example.com/"),
            "https://example.com"
        );
        assert_eq!(to_http_url("http://example.com"), "http://example.com");
    }

    #[test]
    fn test_build_gateway_url() {
        assert_eq!(
            build_gateway_url("ws://localhost:6420", "abc-123"),
            "ws://localhost:6420/gateway/abc-123/websocket/"
        );
        assert_eq!(
            build_gateway_url("wss://example.com", "abc-123"),
            "wss://example.com/gateway/abc-123/websocket/"
        );
        assert_eq!(
            build_gateway_url("https://example.com/", "abc-123"),
            "wss://example.com/gateway/abc-123/websocket/"
        );
    }

    #[test]
    fn test_strip_path_suffix() {
        assert_eq!(
            strip_path_suffix("wss://example.com/actors/room"),
            "wss://example.com"
        );
        assert_eq!(
            strip_path_suffix("wss://example.com/ws"),
            "wss://example.com"
        );
        assert_eq!(
            strip_path_suffix("wss://example.com"),
            "wss://example.com"
        );
        assert_eq!(
            strip_path_suffix("http://localhost:6420/actors/room"),
            "http://localhost:6420"
        );
    }

    #[test]
    fn test_actor_request_body() {
        let body = actor_request_body("my-room");
        let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
        assert_eq!(parsed["name"], "room");
        assert_eq!(parsed["crash_policy"], "sleep");
    }
}
