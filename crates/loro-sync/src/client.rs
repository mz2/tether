//! Sync client for connecting to a loro-sync-server.
//!
//! Provides the main API for synchronizing Loro documents.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;

use futures_util::StreamExt;
use loro::{ExportMode, LoroDoc};
use tokio::sync::{mpsc, RwLock};
use tracing::{debug, error, info};

use crate::error::SyncError;
use crate::transport::{Transport, TransportMessage};
use crate::{Participant, Presence, RoomEvent};

/// Loro Protocol message prefixes.
const LORO_PREFIX: &[u8] = b"%LOR";
const EPHEMERAL_PREFIX: &[u8] = b"%EPH";

/// Sync client for connecting to a loro-sync-server.
pub struct SyncClient<T: Transport> {
    url: String,
    transport: Option<Arc<RwLock<T>>>,
    connection_id: AtomicU64,
    connected: AtomicBool,
    /// Channel to send events to the event loop
    event_tx: Option<mpsc::UnboundedSender<ClientEvent>>,
}

impl<T: Transport + 'static> std::fmt::Debug for SyncClient<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncClient")
            .field("url", &self.url)
            .field("connected", &self.connected.load(Ordering::SeqCst))
            .field("connection_id", &self.connection_id.load(Ordering::SeqCst))
            .finish()
    }
}

/// Internal client events.
enum ClientEvent {
    /// Send a Loro update to the server.
    SendLoroUpdate(Vec<u8>),
    /// Send an ephemeral message.
    SendEphemeral(String),
    /// Disconnect from the server.
    Disconnect,
}

impl<T: Transport + 'static> SyncClient<T> {
    /// Create a new sync client.
    ///
    /// # Arguments
    ///
    /// * `url` - The WebSocket URL of the sync server (e.g., "ws://localhost:6420/actors/room")
    pub fn new(url: &str) -> Self {
        Self {
            url: url.to_string(),
            transport: None,
            connection_id: AtomicU64::new(0),
            connected: AtomicBool::new(false),
            event_tx: None,
        }
    }

    /// Connect to the sync server.
    ///
    /// For RivetKit URLs, this only marks the client as ready — the actual
    /// WebSocket connection is established in [`join_room`] after resolving
    /// the actor.
    pub async fn connect(&mut self) -> Result<(), SyncError> {
        if self.connected.load(Ordering::SeqCst) {
            return Ok(());
        }

        info!(url = %self.url, "Connecting to sync server");

        // For RivetKit, defer the actual WebSocket connection to join_room()
        if crate::rivetkit::is_rivetkit_url(&self.url) {
            self.connected.store(true, Ordering::SeqCst);
            let conn_id = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            self.connection_id.store(conn_id, Ordering::SeqCst);
            info!("RivetKit URL detected — connection deferred to join_room");
            return Ok(());
        }

        let (transport, receiver) = T::connect(&self.url).await?;
        let transport = Arc::new(RwLock::new(transport));

        // Create event channel
        let (event_tx, event_rx) = mpsc::unbounded_channel();

        self.transport = Some(transport.clone());
        self.event_tx = Some(event_tx);
        self.connected.store(true, Ordering::SeqCst);

        // Generate a connection ID (server will assign a real one)
        let conn_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        self.connection_id.store(conn_id, Ordering::SeqCst);

        // Start the event loop in a background task
        let connected = Arc::new(AtomicBool::new(true));
        tokio::spawn(Self::event_loop(transport, receiver, event_rx, connected));

        info!("Connected to sync server");
        Ok(())
    }

    /// Disconnect from the sync server.
    pub async fn disconnect(&mut self) -> Result<(), SyncError> {
        if !self.connected.load(Ordering::SeqCst) {
            return Ok(());
        }

        info!("Disconnecting from sync server");

        if let Some(tx) = &self.event_tx {
            let _ = tx.send(ClientEvent::Disconnect);
        }

        if let Some(transport) = &self.transport {
            transport.write().await.close().await?;
        }

        self.transport = None;
        self.event_tx = None;
        self.connected.store(false, Ordering::SeqCst);

        info!("Disconnected from sync server");
        Ok(())
    }

    /// Check if the client is connected.
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::SeqCst)
    }

    /// Get the connection ID.
    pub fn connection_id(&self) -> u64 {
        self.connection_id.load(Ordering::SeqCst)
    }

    /// Join a collaboration room.
    ///
    /// For RivetKit servers, this resolves the actor via HTTP first, then
    /// reconnects the WebSocket to the gateway URL. For plain WebSocket
    /// servers (e.g. loro-sync-server), it sends a room join message.
    ///
    /// # Arguments
    ///
    /// * `room_id` - The room identifier
    /// * `doc` - The Loro document to synchronize
    ///
    /// # Returns
    ///
    /// A `RoomHandle` for interacting with the room.
    pub async fn join_room(
        &mut self,
        room_id: &str,
        doc: Arc<RwLock<LoroDoc>>,
    ) -> Result<RoomHandle<T>, SyncError> {
        if !self.is_connected() {
            return Err(SyncError::NotConnected);
        }

        info!(room_id = %room_id, "Joining room");

        // For RivetKit URLs, we need to resolve the actor first and reconnect
        // to the gateway WebSocket URL, since RivetKit routes per-actor.
        if crate::rivetkit::is_rivetkit_url(&self.url) {
            let base = crate::rivetkit::strip_actor_path(&self.url);
            let gateway_url = crate::rivetkit::resolve_gateway_ws_url(&base, room_id).await?;

            info!(gateway_url = %gateway_url, "Reconnecting to RivetKit gateway");

            // Close existing connection and reconnect to gateway
            if let Some(transport) = &self.transport {
                let _ = transport.write().await.close().await;
            }

            let (transport, receiver) = T::connect(&gateway_url).await?;
            let transport = Arc::new(RwLock::new(transport));

            let (event_tx, event_rx) = mpsc::unbounded_channel();
            self.transport = Some(transport.clone());
            self.event_tx = Some(event_tx.clone());

            let connected = Arc::new(AtomicBool::new(true));
            tokio::spawn(Self::event_loop(transport.clone(), receiver, event_rx, connected));

            // RivetKit rooms don't need a join message — the actor IS the room
            let (room_event_tx, room_event_rx) = mpsc::unbounded_channel();
            let handle = RoomHandle {
                room_id: room_id.to_string(),
                doc,
                _transport: transport,
                event_tx,
                room_event_rx: RwLock::new(room_event_rx),
                _room_event_tx: room_event_tx,
                connection_id: self.connection_id.load(Ordering::SeqCst),
            };

            info!(room_id = %room_id, "Joined RivetKit room");
            return Ok(handle);
        }

        let transport = self
            .transport
            .as_ref()
            .ok_or(SyncError::NotConnected)?
            .clone();
        let event_tx = self.event_tx.as_ref().ok_or(SyncError::NotConnected)?.clone();

        // Plain server — send room join message
        let join_msg = serde_json::json!({ "room": room_id });
        transport
            .write()
            .await
            .send_text(join_msg.to_string())
            .await?;

        // Create room event channel
        let (room_event_tx, room_event_rx) = mpsc::unbounded_channel();

        let handle = RoomHandle {
            room_id: room_id.to_string(),
            doc,
            _transport: transport,
            event_tx,
            room_event_rx: RwLock::new(room_event_rx),
            _room_event_tx: room_event_tx,
            connection_id: self.connection_id.load(Ordering::SeqCst),
        };

        info!(room_id = %room_id, "Joined room");
        Ok(handle)
    }

    /// Background event loop for processing messages.
    async fn event_loop(
        transport: Arc<RwLock<T>>,
        mut receiver: T::Receiver,
        mut event_rx: mpsc::UnboundedReceiver<ClientEvent>,
        connected: Arc<AtomicBool>,
    ) {
        loop {
            tokio::select! {
                // Handle incoming messages
                msg = receiver.next() => {
                    match msg {
                        Some(Ok(TransportMessage::Binary(data))) => {
                            debug!(len = data.len(), "Received binary message");
                            // Handle in room handle
                        }
                        Some(Ok(TransportMessage::Text(text))) => {
                            debug!(len = text.len(), "Received text message");
                            // Handle in room handle
                        }
                        Some(Err(e)) => {
                            error!(error = %e, "Transport error");
                            break;
                        }
                        None => {
                            debug!("Transport stream ended");
                            break;
                        }
                    }
                }

                // Handle outgoing events
                event = event_rx.recv() => {
                    match event {
                        Some(ClientEvent::SendLoroUpdate(data)) => {
                            let mut msg = LORO_PREFIX.to_vec();
                            msg.extend_from_slice(&data);
                            if let Err(e) = transport.write().await.send_binary(msg).await {
                                error!(error = %e, "Failed to send Loro update");
                            }
                        }
                        Some(ClientEvent::SendEphemeral(text)) => {
                            let mut msg = EPHEMERAL_PREFIX.to_vec();
                            msg.extend_from_slice(text.as_bytes());
                            if let Err(e) = transport.write().await.send_binary(msg).await {
                                error!(error = %e, "Failed to send ephemeral message");
                            }
                        }
                        Some(ClientEvent::Disconnect) | None => {
                            debug!("Event loop shutting down");
                            break;
                        }
                    }
                }
            }
        }

        connected.store(false, Ordering::SeqCst);
    }
}

/// Handle for interacting with a room.
pub struct RoomHandle<T: Transport> {
    room_id: String,
    doc: Arc<RwLock<LoroDoc>>,
    _transport: Arc<RwLock<T>>,
    event_tx: mpsc::UnboundedSender<ClientEvent>,
    _room_event_tx: mpsc::UnboundedSender<RoomEvent>,
    room_event_rx: RwLock<mpsc::UnboundedReceiver<RoomEvent>>,
    connection_id: u64,
}

impl<T: Transport> std::fmt::Debug for RoomHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RoomHandle")
            .field("room_id", &self.room_id)
            .field("connection_id", &self.connection_id)
            .finish()
    }
}

impl<T: Transport + 'static> RoomHandle<T> {
    /// Get the room ID.
    pub fn room_id(&self) -> &str {
        &self.room_id
    }

    /// Get the local connection ID.
    pub fn connection_id(&self) -> u64 {
        self.connection_id
    }

    /// Get the Loro document.
    pub fn doc(&self) -> &Arc<RwLock<LoroDoc>> {
        &self.doc
    }

    /// Send a local document update to the server.
    ///
    /// Call this after making changes to the local document.
    pub async fn sync_local_changes(&self) -> Result<(), SyncError> {
        let doc = self.doc.read().await;
        // Export snapshot for now - in production would track version vectors
        let update = doc
            .export(ExportMode::Snapshot)
            .map_err(|e| SyncError::DocumentError(e.to_string()))?;
        drop(doc);

        if !update.is_empty() {
            self.event_tx
                .send(ClientEvent::SendLoroUpdate(update))
                .map_err(|_| SyncError::NotConnected)?;
        }

        Ok(())
    }

    /// Apply a remote update to the local document.
    pub async fn apply_remote_update(&self, update: &[u8]) -> Result<(), SyncError> {
        let doc = self.doc.write().await;
        doc.import(update)
            .map_err(|e| SyncError::DocumentError(e.to_string()))?;
        Ok(())
    }

    /// Update local presence and broadcast to other participants.
    pub async fn update_presence(&self, presence: Presence) -> Result<(), SyncError> {
        let msg = serde_json::json!({
            "type": "presence",
            "data": presence,
        });

        self.event_tx
            .send(ClientEvent::SendEphemeral(msg.to_string()))
            .map_err(|_| SyncError::NotConnected)?;

        Ok(())
    }

    /// Broadcast a generic ephemeral message.
    pub async fn broadcast<T2: serde::Serialize>(&self, event: &T2) -> Result<(), SyncError> {
        let msg = serde_json::to_string(event)
            .map_err(|e| SyncError::SerializationError(e.to_string()))?;

        self.event_tx
            .send(ClientEvent::SendEphemeral(msg))
            .map_err(|_| SyncError::NotConnected)?;

        Ok(())
    }

    /// Get the list of participants in the room.
    pub fn participants(&self) -> Vec<Participant> {
        // TODO: Track participants from ephemeral messages
        Vec::new()
    }

    /// Receive the next room event.
    pub async fn recv_event(&self) -> Option<RoomEvent> {
        self.room_event_rx.write().await.recv().await
    }

    /// Leave the room.
    pub async fn leave(&self) -> Result<(), SyncError> {
        info!(room_id = %self.room_id, "Leaving room");
        // The server will handle cleanup when the connection is closed
        Ok(())
    }
}

#[cfg(all(test, feature = "native"))]
mod tests {
    use super::*;
    use crate::transport::native::NativeTransport;

    #[tokio::test]
    async fn test_client_creation() {
        let client: SyncClient<NativeTransport> =
            SyncClient::new("ws://localhost:6420/actors/room");
        assert!(!client.is_connected());
    }
}
