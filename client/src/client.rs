//! Native, long-lived connections to a resolved tether gateway.

use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use loro::{ExportMode, LoroDoc, VersionVector};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch, Mutex, RwLock};

use crate::{Participant, Presence, RoomEvent, SyncError, Transport, TransportMessage};

const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

/// One connection per gateway. Resolve the room with [`crate::resolve_gateway_url`] first.
pub struct SyncClient<T: Transport> {
    url: String,
    connection: Option<Arc<Connection<T>>>,
    receiver: Option<T::Receiver>,
}

struct Connection<T> {
    id: u64,
    transport: Mutex<T>,
    connected: watch::Sender<bool>,
}

impl<T: Transport> Connection<T> {
    async fn send(&self, prefix: &[u8], payload: &[u8]) -> Result<(), SyncError> {
        let mut transport = self.transport.lock().await;
        if !*self.connected.borrow() {
            return Err(SyncError::NotConnected);
        }
        let result = transport.send_binary([prefix, payload].concat()).await;
        if result.is_err() {
            self.connected.send_replace(false);
        }
        result
    }

    async fn close(&self) -> Result<(), SyncError> {
        if self.connected.send_replace(false) {
            self.transport.lock().await.close().await?;
        }
        Ok(())
    }
}

impl<T: Transport> std::fmt::Debug for SyncClient<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncClient")
            .field("url", &self.url)
            .finish()
    }
}

fn ephemeral(message: &TransportMessage) -> Option<Value> {
    let bytes = match message {
        TransportMessage::Binary(bytes) => bytes.as_slice(),
        TransportMessage::Text(text) => text.as_bytes(),
    };
    serde_json::from_slice(bytes.strip_prefix(b"%EPH")?).ok()
}

impl SyncClient<crate::NativeTransport> {
    /// Authenticate this gateway connection using an application credential.
    pub async fn connect_with_credentials(
        &mut self,
        auth: &crate::RelayCredentials,
    ) -> Result<(), SyncError> {
        if self.is_connected() {
            return Ok(());
        }
        let (transport, receiver) =
            crate::NativeTransport::connect_with_credentials(&self.url, auth).await?;
        self.accept(transport, receiver).await
    }
}

impl<T: Transport + 'static> SyncClient<T> {
    /// Create a client for an already resolved WebSocket gateway URL.
    pub fn new(url: &str) -> Self {
        Self {
            url: url.into(),
            connection: None,
            receiver: None,
        }
    }

    /// Wait for the relay's joined message. Keep the stream intact until a
    /// document is attached, even if the snapshot arrives immediately.
    pub async fn connect(&mut self) -> Result<(), SyncError> {
        if self.is_connected() {
            return Ok(());
        }
        let (transport, receiver) = T::connect(&self.url).await?;
        self.accept(transport, receiver).await
    }

    async fn accept(&mut self, transport: T, mut receiver: T::Receiver) -> Result<(), SyncError> {
        let msg = tokio::time::timeout(JOIN_TIMEOUT, receiver.next())
            .await
            .map_err(|_| SyncError::ConnectionFailed("timed out waiting for joined".into()))?
            .ok_or(SyncError::NotConnected)??;
        let reply = ephemeral(&msg);
        if let Some(error) = reply.as_ref().filter(|v| v["type"] == "error") {
            return Err(match error["code"].as_str() {
                Some("room_full") => SyncError::RoomFull,
                Some("room_expired") => SyncError::ConnectionFailed("room expired".into()),
                _ => SyncError::ServerError("could not join room".into()),
            });
        }
        let id = reply
            .filter(|v| v["type"] == "joined")
            .and_then(|v| v["actor_id"].as_u64())
            .ok_or_else(|| SyncError::ProtocolError("expected joined with actor_id".into()))?;
        self.connection = Some(Arc::new(Connection {
            id,
            transport: Mutex::new(transport),
            connected: watch::channel(true).0,
        }));
        self.receiver = Some(receiver);
        Ok(())
    }

    /// Disconnect the current room and invalidate its handle.
    pub async fn disconnect(&mut self) -> Result<(), SyncError> {
        self.receiver = None;
        if let Some(conn) = self.connection.take() {
            conn.close().await?;
        }
        Ok(())
    }

    /// Whether this connection is open.
    pub fn is_connected(&self) -> bool {
        self.connection
            .as_ref()
            .is_some_and(|c| *c.connected.borrow())
    }

    /// The relay-assigned connection ID, or zero before connecting.
    pub fn connection_id(&self) -> u64 {
        self.connection.as_ref().map_or(0, |c| c.id)
    }

    /// Attach the document and wait for the initial snapshot and participant list.
    /// The gateway URL selects the room. `room_id` is its local display name.
    pub async fn join_room(
        &mut self,
        room_id: &str,
        doc: Arc<RwLock<LoroDoc>>,
    ) -> Result<RoomHandle<T>, SyncError> {
        let conn = self.connection.clone().ok_or(SyncError::NotConnected)?;
        let mut receiver = self
            .receiver
            .take()
            .ok_or_else(|| SyncError::ProtocolError("gateway already joined".into()))?;
        // One pending participant notification, then room for an error and
        // disconnect even when a client only reads the document.
        let (events, rx) = mpsc::channel(3);
        let state = Arc::new(RoomState {
            doc,
            known: Mutex::new(VersionVector::default()),
            participants: watch::channel(Vec::new()).0,
        });
        let initial = tokio::time::timeout(JOIN_TIMEOUT, async {
            loop {
                let msg = receiver.next().await.ok_or(SyncError::NotConnected)??;
                if state.receive(msg, &events, conn.id).await? {
                    return Ok(());
                }
            }
        })
        .await
        .unwrap_or_else(|_| {
            Err(SyncError::ProtocolError(
                "missing initial participants".into(),
            ))
        });
        if let Err(e) = initial {
            self.disconnect().await.ok();
            return Err(e);
        }
        let handle = RoomHandle {
            room_id: room_id.into(),
            state: state.clone(),
            conn: conn.clone(),
            events: Mutex::new(rx),
        };
        let mut connected = conn.connected.subscribe();
        tokio::spawn(async move {
            loop {
                let result = tokio::select! {
                    _ = connected.changed() => break,
                    _ = events.closed() => break,
                    msg = receiver.next() => match msg {
                        Some(Ok(msg)) => state.receive(msg, &events, conn.id).await,
                        Some(Err(e)) => Err(e),
                        None => break,
                    },
                };
                if let Err(e) = result {
                    let _ = events.try_send(Notification::Error(e));
                    break;
                }
            }
            conn.close().await.ok();
            let _ = events.try_send(Notification::Disconnected);
        });
        Ok(handle)
    }
}

enum Notification {
    Participants,
    Error(SyncError),
    Disconnected,
}

struct RoomState {
    doc: Arc<RwLock<LoroDoc>>,
    // The local document can already contain unsent changes at import time.
    // Only the versions in the relay's blob are known to be there.
    known: Mutex<VersionVector>,
    participants: watch::Sender<Vec<Participant>>,
}

impl RoomState {
    async fn import(&self, update: &[u8]) -> Result<(), SyncError> {
        let meta = LoroDoc::decode_import_blob_meta(update, false)
            .map_err(|e| SyncError::DocumentError(e.to_string()))?;
        let mut known = self.known.lock().await;
        self.doc
            .write()
            .await
            .import(update)
            .map_err(|e| SyncError::DocumentError(e.to_string()))?;
        known.merge(&meta.partial_end_vv);
        Ok(())
    }

    async fn receive(
        &self,
        msg: TransportMessage,
        events: &mpsc::Sender<Notification>,
        id: u64,
    ) -> Result<bool, SyncError> {
        if let TransportMessage::Binary(bytes) = &msg {
            if let Some(update) = bytes.strip_prefix(b"%LOR") {
                self.import(update).await?;
                return Ok(false);
            }
        }
        let Some(data) = ephemeral(&msg).filter(|v| v["type"] == "participantsChanged") else {
            return Ok(false);
        };
        let rows = data["participants"]
            .as_array()
            .ok_or_else(|| SyncError::ProtocolError("invalid participants list".into()))?;
        let participants: Vec<_> = rows
            .iter()
            .filter_map(|row| {
                let connection_id = row["actor_id"].as_u64()?;
                Some(Participant {
                    connection_id,
                    is_self: connection_id == id,
                    avatar_hue: row["avatar_hue"].as_f64().unwrap_or_default() as f32,
                    avatar_shape: row["avatar_shape"]
                        .as_u64()
                        .and_then(|n| n.try_into().ok())
                        .unwrap_or_default(),
                })
            })
            .collect();
        self.participants.send_replace(participants);
        if events.capacity() == events.max_capacity() {
            let _ = events.try_send(Notification::Participants);
        }
        Ok(true)
    }
}

/// A joined room. Dropping the handle ends the receive loop.
pub struct RoomHandle<T: Transport> {
    room_id: String,
    state: Arc<RoomState>,
    conn: Arc<Connection<T>>,
    events: Mutex<mpsc::Receiver<Notification>>,
}

impl<T: Transport> std::fmt::Debug for RoomHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoomHandle")
            .field("room_id", &self.room_id)
            .field("connection_id", &self.conn.id)
            .finish()
    }
}

impl<T: Transport> RoomHandle<T> {
    /// Get the room name.
    pub fn room_id(&self) -> &str {
        &self.room_id
    }

    /// Get the local connection ID.
    pub fn connection_id(&self) -> u64 {
        self.conn.id
    }

    /// The document updated by the background receiver.
    pub fn doc(&self) -> &Arc<RwLock<LoroDoc>> {
        &self.state.doc
    }

    /// Send changes since the last successful send or import.
    /// Release any document guard before awaiting this method.
    pub async fn sync_local_changes(&self) -> Result<(), SyncError> {
        if !*self.conn.connected.borrow() {
            return Err(SyncError::NotConnected);
        }
        let mut known = self.state.known.lock().await;
        let (update, version) = {
            let doc = self.state.doc.read().await;
            doc.commit();
            let version = doc.oplog_vv();
            if version == *known {
                return Ok(());
            }
            let update = doc
                .export(ExportMode::updates(&known))
                .map_err(|e| SyncError::DocumentError(e.to_string()))?;
            (update, version)
        };
        self.conn.send(b"%LOR", &update).await?;
        *known = version;
        Ok(())
    }

    /// Import an update already known to the relay.
    pub async fn apply_remote_update(&self, update: &[u8]) -> Result<(), SyncError> {
        self.state.import(update).await
    }

    /// Update presence using the relay's camel-case wire fields.
    pub async fn update_presence(&self, presence: Presence) -> Result<(), SyncError> {
        self.broadcast(&json!({"type": "presence", "data": {
            "avatarHue": presence.avatar_hue, "avatarShape": presence.avatar_shape
        }}))
        .await
    }

    /// Broadcast an ephemeral event.
    pub async fn broadcast<E: serde::Serialize>(&self, event: &E) -> Result<(), SyncError> {
        let data =
            serde_json::to_vec(event).map_err(|e| SyncError::SerializationError(e.to_string()))?;
        self.conn.send(b"%EPH", &data).await
    }

    /// The most recent participant list, including this connection.
    pub fn participants(&self) -> Vec<Participant> {
        self.state.participants.borrow().clone()
    }

    /// Receive the next event. Pending presence updates coalesce to the latest list.
    pub async fn recv_event(&self) -> Option<RoomEvent> {
        Some(match self.events.lock().await.recv().await? {
            Notification::Participants => RoomEvent::ParticipantsChanged(self.participants()),
            Notification::Error(error) => RoomEvent::Error(error),
            Notification::Disconnected => RoomEvent::Disconnected,
        })
    }

    /// Leave the room by closing its gateway connection.
    pub async fn leave(&self) -> Result<(), SyncError> {
        self.conn.close().await
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use crate::transport::native::NativeTransport;

    #[tokio::test]
    async fn test_client_creation() {
        let client: SyncClient<NativeTransport> = SyncClient::new("ws://localhost:9000/ws");
        assert!(!client.is_connected());
    }
}
