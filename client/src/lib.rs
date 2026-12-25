//! # tether-client
//!
//! App-agnostic CRDT synchronization library using [Loro](https://loro.dev/).
//!
//! This crate provides a high-level API for real-time collaboration:
//! - Connect to a sync server via WebSocket
//! - Join/leave collaboration rooms
//! - Synchronize Loro documents with automatic conflict resolution
//! - Ephemeral presence and broadcast events
//!
//! ## Features
//!
//! - `native`: Use tokio-tungstenite for WebSocket (desktop/server)
//! - `wasm`: Use web-sys WebSocket for browser environments
//!
//! ## Example
//!
//! ```rust,no_run
//! # #[cfg(feature = "native")]
//! # async fn example() -> Result<(), tether_client::SyncError> {
//! use loro::LoroDoc;
//! use tether_client::{resolve_gateway_url, NativeTransport, SyncClient, Presence};
//! use std::sync::Arc;
//! use tokio::sync::RwLock;
//!
//! let url = resolve_gateway_url("http://127.0.0.1:6420", "my-room").await?;
//! let mut client = SyncClient::<NativeTransport>::new(&url);
//! client.connect().await?;
//!
//! let doc = Arc::new(RwLock::new(LoroDoc::new()));
//! let room = client.join_room("my-room", doc.clone()).await?;
//!
//! room.update_presence(Presence {
//!     avatar_hue: 180.0,
//!     avatar_shape: 2,
//! }).await?;
//! # Ok(())
//! # }
//! ```

pub mod actor_resolution;
pub mod error;
#[cfg(feature = "native")]
pub mod presence;
pub mod reconnect;
pub mod transport;

#[cfg(feature = "native")]
pub mod client;

pub use actor_resolution::resolve_gateway_url;
#[cfg(feature = "native")]
pub use actor_resolution::RelayCredentials;
pub use error::SyncError;
pub use reconnect::{Backoff, BackoffConfig, ReconnectionManager};

#[cfg(feature = "native")]
pub use client::{RoomHandle, SyncClient};
pub use transport::{Transport, TransportMessage};

#[cfg(feature = "native")]
pub use transport::native::NativeTransport;

#[cfg(feature = "wasm")]
pub use transport::wasm::{WasmReceiver, WasmTransport};

// Re-export loro for convenience
pub use loro;

/// Presence data for a participant
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Presence {
    /// Avatar hue in degrees (0-360)
    pub avatar_hue: f32,
    /// Avatar shape index (0-7)
    pub avatar_shape: u8,
}

/// Participant in a collaboration session
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Participant {
    /// Unique connection identifier
    pub connection_id: u64,
    /// Avatar hue (0-360 degrees)
    pub avatar_hue: f32,
    /// Avatar shape (0-7)
    pub avatar_shape: u8,
    /// Whether this is the local participant
    #[serde(skip)]
    pub is_self: bool,
}

/// Events emitted by a room
#[derive(Debug, Clone)]
pub enum RoomEvent {
    /// Participants list changed
    ParticipantsChanged(Vec<Participant>),
    /// Connection to room lost
    Disconnected,
    /// Reconnected to room
    Reconnected,
    /// Room error occurred
    Error(SyncError),
}

/// A broadcast event from another participant
#[derive(Debug, Clone)]
pub struct BroadcastEvent<T> {
    /// ID of the participant who sent this
    pub sender_id: u64,
    /// The event data
    pub data: T,
}
