//! `tether`: read and write a tether-relay room from the command line.
//!
//! A room holds one Loro document. Its top-level keys are Loro root maps, and
//! a path is dot-separated: `agents.theia.t8` is key `t8` in map `theia` in
//! the root map `agents`. JSON objects are stored as nested maps, so two
//! writers changing different fields of one object both keep their change;
//! anything else (strings, numbers, arrays) is one value. Nested maps are
//! Loro's mergeable maps, identified by their place: two writers creating
//! `claims.AIML-171` at once get one map, not one each.
//!
//! ```sh
//! tether get team                      # the whole document, as JSON
//! tether get team agents.theia         # one part of it
//! tether put team claims.AIML-171 '{"by": "mz2", "at": "2026-12-24"}'
//! tether delete team claims.AIML-171
//! tether watch team agents             # JSON lines, one per change
//! ```
//!
//! The relay is `--relay` or `TETHER_RELAY_URL` (default http://127.0.0.1:6420).

use std::io::BufRead;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use clap::{Parser, Subcommand};
use futures_util::StreamExt;
use loro::{ExportMode, LoroDoc, LoroMap, LoroValue, ValueOrContainer};
use tether_client::transport::native::NativeTransport;
use tether_client::transport::{Transport, TransportMessage};
use tether_client::{RelayCredentials, RoomEvent, SyncClient};
use tokio::sync::{mpsc, RwLock};

#[derive(Parser)]
#[command(name = "tether", version, about = "Read and write a tether-relay room")]
struct Cli {
    /// The relay's base URL.
    #[arg(long, env = "TETHER_RELAY_URL", global = true)]
    relay: Option<String>,
    /// Private JSON file containing an HTTPS relay origin and its bearer token.
    #[arg(long, env = "TETHER_CREDENTIALS_FILE", global = true)]
    credentials_file: Option<std::path::PathBuf>,
    /// Room timeout in milliseconds (5000, or 20000 for authenticated TLS).
    #[arg(long, global = true)]
    timeout_ms: Option<u64>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Print the document, or the part at PATH, as JSON.
    Get { room: String, path: Option<String> },
    /// Set PATH to a JSON value (objects become nested maps).
    Put {
        room: String,
        path: String,
        /// JSON literal, or - to read JSON from standard input.
        json: String,
    },
    /// Replace PATH with each JSON line from stdin on one connection.
    Stream { room: String, path: String },
    /// Remove PATH.
    Delete { room: String, path: String },
    /// Print the value at PATH (or the whole document) now and after every change, as JSON lines.
    Watch { room: String, path: Option<String> },
}

/// A joined room: the transport, its incoming messages and the document as
/// the relay sent it.
struct Room {
    transport: NativeTransport,
    rx: Box<
        dyn futures_util::Stream<Item = Result<TransportMessage, tether_client::SyncError>>
            + Unpin
            + Send,
    >,
    doc: LoroDoc,
}

fn loro_payload(msg: &TransportMessage) -> Option<&[u8]> {
    match msg {
        TransportMessage::Binary(d) if d.len() >= 4 && &d[..4] == b"%LOR" => Some(&d[4..]),
        _ => None,
    }
}

fn ephemeral_type(msg: &TransportMessage) -> Option<String> {
    let body: &[u8] = match msg {
        TransportMessage::Text(t) if t.starts_with("%EPH") => &t.as_bytes()[4..],
        TransportMessage::Binary(d) if d.len() >= 4 && &d[..4] == b"%EPH" => &d[4..],
        _ => return None,
    };
    let v: serde_json::Value = serde_json::from_slice(body).ok()?;
    v.get("type").and_then(|t| t.as_str()).map(str::to_string)
}

enum Endpoint {
    Anonymous(String),
    Private(RelayCredentials),
}

impl Endpoint {
    fn new(relay: Option<String>, file: Option<std::path::PathBuf>) -> Result<Self> {
        if let Some(path) = file {
            let bytes = std::fs::read(path).context("cannot read credentials file")?;
            let auth: RelayCredentials = serde_json::from_slice(&bytes)
                .map_err(|_| anyhow!("expected a credentials file with relay and token"))?;
            let origin = auth
                .origin()
                .context("credentials require an HTTPS origin and a nonempty token")?;
            if relay
                .as_ref()
                .is_some_and(|url| url.trim_end_matches('/') != origin)
            {
                bail!("credential belongs to a different relay");
            }
            return Ok(Self::Private(auth));
        }
        Ok(Self::Anonymous(
            relay.unwrap_or_else(|| "http://127.0.0.1:6420".to_owned()),
        ))
    }

    async fn resolve(&self, room: &str) -> Result<String, tether_client::SyncError> {
        match self {
            Self::Private(auth) => auth.resolve(room).await,
            Self::Anonymous(url) => tether_client::resolve_gateway_url(url, room).await,
        }
    }
}

/// Joins ROOM and reads until the relay has sent the current state. On join
/// the relay sends "joined", then the snapshot (if the room has content),
/// then the participants list, so everything before that list is the state.
async fn join(relay: &Endpoint, room: &str, timeout: Duration) -> Result<Room> {
    let url = relay
        .resolve(room)
        .await
        .context("could not resolve room")?;
    let (transport, rx) = match relay {
        Endpoint::Private(auth) => NativeTransport::connect_with_credentials(&url, auth).await,
        Endpoint::Anonymous(_) => NativeTransport::connect(&url).await,
    }
    .context("could not connect to the relay")?;
    let mut rx: Box<dyn futures_util::Stream<Item = _> + Unpin + Send> = Box::new(rx);
    let doc = LoroDoc::new();
    let ready = async {
        while let Some(msg) = rx.next().await {
            let msg = msg?;
            if let Some(update) = loro_payload(&msg) {
                doc.import(update)
                    .map_err(|e| anyhow!("bad update from the relay: {e}"))?;
            } else if ephemeral_type(&msg).as_deref() == Some("participantsChanged") {
                return Ok(());
            }
        }
        bail!("the relay closed the connection")
    };
    tokio::time::timeout(timeout, ready)
        .await
        .context("timed out waiting for the room's state")??;
    Ok(Room { transport, rx, doc })
}

fn split(path: &str) -> Result<Vec<&str>> {
    let parts: Vec<&str> = path.split('.').collect();
    if parts.iter().any(|p| p.is_empty()) {
        bail!("bad path {path:?}: use dot-separated keys, like agents.theia");
    }
    Ok(parts)
}

/// A path to write to: a root and at least one key.
fn split_entry(path: &str) -> Result<Vec<&str>> {
    let parts = split(path)?;
    if parts.len() < 2 {
        bail!("{path:?} names a whole section: write to a key in it, like {path}.AIML-171");
    }
    Ok(parts)
}

fn to_json(v: LoroValue) -> serde_json::Value {
    serde_json::to_value(v).unwrap_or(serde_json::Value::Null)
}

/// The value at PATH, or None when there is nothing there.
fn value_at(doc: &LoroDoc, path: Option<&str>) -> Result<Option<serde_json::Value>> {
    let Some(path) = path else {
        return Ok(Some(to_json(doc.get_deep_value())));
    };
    let parts = split(path)?;
    let mut map = doc.get_map(parts[0]);
    if parts.len() == 1 {
        return Ok(Some(to_json(map.get_deep_value())));
    }
    for (i, key) in parts[1..].iter().enumerate() {
        let last = i == parts.len() - 2;
        match map.get(key) {
            None => return Ok(None),
            Some(v) if last => return Ok(Some(to_json(v.get_deep_value()))),
            Some(ValueOrContainer::Value(_)) => return Ok(None),
            Some(ValueOrContainer::Container(c)) => match c.into_map() {
                Ok(m) => map = m,
                Err(_) => return Ok(None),
            },
        }
    }
    Ok(None)
}

/// The map that holds PATH's last key, creating the maps on the way.
fn parent_map<'a>(doc: &LoroDoc, parts: &[&'a str]) -> Result<(LoroMap, &'a str)> {
    if parts.len() < 2 {
        bail!("a path needs a root and a key, like claims.AIML-171");
    }
    let mut map = doc.get_map(parts[0]);
    for key in &parts[1..parts.len() - 1] {
        map = child_map(&map, key)?;
    }
    Ok((map, parts[parts.len() - 1]))
}

/// The mergeable map at KEY, replacing a plain value that is in the way.
///
/// A mergeable map is identified by its place, so one that stood here before
/// the value comes back with its old fields: when it replaces a value, it is
/// cleared.
fn child_map(map: &LoroMap, key: &str) -> Result<LoroMap> {
    match map.ensure_mergeable_map(key) {
        Ok(m) => Ok(m),
        Err(_) => {
            map.delete(key)?;
            let m = map.ensure_mergeable_map(key)?;
            m.clear()?;
            Ok(m)
        }
    }
}

/// Writes a JSON value under KEY: objects as nested maps, the rest as values.
fn write(map: &LoroMap, key: &str, value: &serde_json::Value) -> Result<()> {
    match value {
        serde_json::Value::Object(fields) => {
            // Publishers replace a host repeatedly. Leave unchanged fields alone
            // so a heartbeat doesn't add every session to the history again.
            let child = child_map(map, key)?;
            for old in child.keys().collect::<Vec<_>>() {
                if !fields.contains_key(old.as_str()) {
                    child.delete(old.as_str())?;
                }
            }
            for (k, v) in fields {
                write(&child, k, v)?;
            }
        }
        other => {
            let v: LoroValue = serde_json::from_value(other.clone())?;
            if !matches!(map.get(key), Some(ValueOrContainer::Value(old)) if old == v) {
                map.insert(key, v)?;
            }
        }
    }
    Ok(())
}

/// Commits the local change and sends it to the relay as one update.
async fn send_change(room: &mut Room, before: &loro::VersionVector) -> Result<()> {
    room.doc.commit();
    let update = room.doc.export(ExportMode::updates(before))?;
    let mut msg = b"%LOR".to_vec();
    msg.extend_from_slice(&update);
    room.transport.send_binary(msg).await?;
    // The protocol has no acknowledgement: give the relay a moment to take
    // the update before the connection closes.
    tokio::time::sleep(Duration::from_millis(300)).await;
    room.transport.close().await.ok();
    Ok(())
}

/// Keep reading the relay while stdin is idle. A blocking stdin read on a
/// Tokio worker would prevent shutdown when the relay disconnects.
async fn stream(relay: &Endpoint, room: &str, path: &str, timeout: Duration) -> Result<()> {
    let parts = split_entry(path)?;
    let handle = tokio::time::timeout(timeout, async {
        let url = relay.resolve(room).await?;
        let mut client = SyncClient::<NativeTransport>::new(&url);
        match relay {
            Endpoint::Private(auth) => client.connect_with_credentials(auth).await?,
            Endpoint::Anonymous(_) => client.connect().await?,
        }
        client
            .join_room(room, Arc::new(RwLock::new(LoroDoc::new())))
            .await
    })
    .await
    .context("timed out joining room")??;
    let (tx, mut lines) = mpsc::channel(1);
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines() {
            if tx.blocking_send(line).is_err() {
                break;
            }
        }
    });
    let mut n = 0u64;
    loop {
        tokio::select! {
            line = lines.recv() => {
                let Some(line) = line else { break };
                let value = serde_json::from_str(&line?).context("expected one JSON value per line")?;
                {
                    let doc = handle.doc().write().await;
                    let (map, key) = parent_map(&doc, &parts)?;
                    write(&map, key, &value)?;
                }
                handle.sync_local_changes().await?;
                n += 1;
                println!("{}", serde_json::json!({"sent": n}));
            }
            event = handle.recv_event() => match event {
                Some(RoomEvent::Error(e)) => return Err(e.into()),
                Some(RoomEvent::Disconnected) | None => bail!("the relay closed the connection"),
                _ => {}
            }
        }
    }
    handle.leave().await?;
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let relay = Endpoint::new(cli.relay, cli.credentials_file)?;
    let default_ms = if matches!(relay, Endpoint::Private(_)) {
        20_000
    } else {
        5_000
    };
    let timeout = Duration::from_millis(cli.timeout_ms.unwrap_or(default_ms));
    match cli.command {
        Command::Get { room, path } => {
            let mut r = join(&relay, &room, timeout).await?;
            let v = value_at(&r.doc, path.as_deref())?;
            r.transport.close().await.ok();
            match v {
                Some(v) => println!("{}", serde_json::to_string_pretty(&v)?),
                None => std::process::exit(1),
            }
        }
        Command::Put { room, path, json } => {
            let value: serde_json::Value = if json == "-" {
                serde_json::from_reader(std::io::stdin().lock())
            } else {
                serde_json::from_str(&json)
            }
            .context("the value is not JSON")?;
            let parts = split_entry(&path)?;
            let mut r = join(&relay, &room, timeout).await?;
            let before = r.doc.oplog_vv();
            let (map, key) = parent_map(&r.doc, &parts)?;
            write(&map, key, &value)?;
            send_change(&mut r, &before).await?;
        }
        Command::Stream { room, path } => stream(&relay, &room, &path, timeout).await?,
        Command::Delete { room, path } => {
            let parts = split_entry(&path)?;
            let mut r = join(&relay, &room, timeout).await?;
            let before = r.doc.oplog_vv();
            let (map, key) = parent_map(&r.doc, &parts)?;
            map.delete(key)?;
            send_change(&mut r, &before).await?;
        }
        Command::Watch { room, path } => {
            let mut r = join(&relay, &room, timeout).await?;
            let mut last = value_at(&r.doc, path.as_deref())?;
            println!("{}", serde_json::to_string(&last)?);
            while let Some(msg) = r.rx.next().await {
                let msg = msg?;
                if let Some(update) = loro_payload(&msg) {
                    r.doc
                        .import(update)
                        .map_err(|e| anyhow!("bad update from the relay: {e}"))?;
                    let now = value_at(&r.doc, path.as_deref())?;
                    if now != last {
                        println!("{}", serde_json::to_string(&now)?);
                        last = now;
                    }
                }
            }
            bail!("the relay closed the connection");
        }
    }
    Ok(())
}
