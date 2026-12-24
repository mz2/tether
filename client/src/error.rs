//! Error types for tether-client

/// Errors that can occur during sync operations
#[derive(Debug, Clone, thiserror::Error)]
pub enum SyncError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Not connected to server")]
    NotConnected,

    #[error("Room not found: {0}")]
    RoomNotFound(String),

    #[error("Room access denied")]
    AccessDenied,

    #[error("Room is full")]
    RoomFull,

    #[error("Server error: {0}")]
    ServerError(String),

    #[error("Serialization error: {0}")]
    SerializationError(String),

    #[error("WebSocket error: {0}")]
    WebSocketError(String),

    #[error("Protocol error: {0}")]
    ProtocolError(String),

    #[error("Document error: {0}")]
    DocumentError(String),
}
