//! Presence tracking for room participants.
//!
//! Manages ephemeral presence data for collaboration sessions.

use std::collections::HashMap;
use std::sync::Arc;

use tokio::sync::{mpsc, RwLock};

use crate::{Participant, Presence, RoomEvent};

/// Manages presence state for a room.
#[derive(Debug)]
pub struct PresenceManager {
    /// Local participant ID.
    local_id: u64,
    /// Local presence data.
    local_presence: RwLock<Option<Presence>>,
    /// Remote participants.
    participants: RwLock<HashMap<u64, Participant>>,
    /// Event sender for broadcasting changes.
    event_tx: mpsc::UnboundedSender<RoomEvent>,
}

impl PresenceManager {
    /// Create a new presence manager.
    pub fn new(local_id: u64, event_tx: mpsc::UnboundedSender<RoomEvent>) -> Self {
        Self {
            local_id,
            local_presence: RwLock::new(None),
            participants: RwLock::new(HashMap::new()),
            event_tx,
        }
    }

    /// Update local presence.
    pub async fn update_local(&self, presence: Presence) {
        *self.local_presence.write().await = Some(presence);
        self.broadcast_change().await;
    }

    /// Handle a presence update from a remote participant.
    pub async fn handle_presence_update(&self, client_id: u64, presence: Presence) {
        if client_id == self.local_id {
            return; // Ignore our own presence
        }

        let participant = Participant {
            connection_id: client_id,
            avatar_hue: presence.avatar_hue,
            avatar_shape: presence.avatar_shape,
            is_self: false,
        };

        self.participants
            .write()
            .await
            .insert(client_id, participant);
        self.broadcast_change().await;
    }

    /// Handle a participant leaving.
    pub async fn handle_participant_leave(&self, client_id: u64) {
        self.participants.write().await.remove(&client_id);
        self.broadcast_change().await;
    }

    /// Handle a participants changed message from the server.
    pub async fn handle_participants_changed(&self, participants: Vec<serde_json::Value>) {
        let mut map = self.participants.write().await;
        map.clear();

        for p in participants {
            if let (Some(id), Some(presence)) = (
                p.get("clientId").and_then(|v| v.as_u64()),
                p.get("presence"),
            ) {
                if id == self.local_id {
                    continue;
                }

                let avatar_hue = presence
                    .get("avatar_hue")
                    .and_then(|v| v.as_f64())
                    .unwrap_or(0.0) as f32;
                let avatar_shape = presence
                    .get("avatar_shape")
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0) as u8;

                map.insert(
                    id,
                    Participant {
                        connection_id: id,
                        avatar_hue,
                        avatar_shape,
                        is_self: false,
                    },
                );
            }
        }

        drop(map);
        self.broadcast_change().await;
    }

    /// Get all participants including local.
    pub async fn get_all(&self) -> Vec<Participant> {
        let mut result = Vec::new();

        // Add local participant
        if let Some(presence) = self.local_presence.read().await.clone() {
            result.push(Participant {
                connection_id: self.local_id,
                avatar_hue: presence.avatar_hue,
                avatar_shape: presence.avatar_shape,
                is_self: true,
            });
        }

        // Add remote participants
        for (_, participant) in self.participants.read().await.iter() {
            result.push(participant.clone());
        }

        result
    }

    /// Broadcast a participants changed event.
    async fn broadcast_change(&self) {
        let participants = self.get_all().await;
        let _ = self
            .event_tx
            .send(RoomEvent::ParticipantsChanged(participants));
    }
}

/// Create a presence manager wrapped in Arc for sharing.
pub fn create_presence_manager(
    local_id: u64,
    event_tx: mpsc::UnboundedSender<RoomEvent>,
) -> Arc<PresenceManager> {
    Arc::new(PresenceManager::new(local_id, event_tx))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_presence_manager_local() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let manager = PresenceManager::new(1, tx);

        manager
            .update_local(Presence {
                avatar_hue: 180.0,
                avatar_shape: 2,
            })
            .await;

        let participants = manager.get_all().await;
        assert_eq!(participants.len(), 1);
        assert!(participants[0].is_self);
        assert_eq!(participants[0].avatar_hue, 180.0);

        // Should have received an event
        let event = rx.try_recv().unwrap();
        match event {
            RoomEvent::ParticipantsChanged(p) => {
                assert_eq!(p.len(), 1);
            }
            _ => panic!("Expected ParticipantsChanged event"),
        }
    }

    #[tokio::test]
    async fn test_presence_manager_remote() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let manager = PresenceManager::new(1, tx);

        // Add remote participant
        manager
            .handle_presence_update(
                2,
                Presence {
                    avatar_hue: 90.0,
                    avatar_shape: 3,
                },
            )
            .await;

        let participants = manager.get_all().await;
        assert_eq!(participants.len(), 1);
        assert!(!participants[0].is_self);
        assert_eq!(participants[0].connection_id, 2);
    }

    #[tokio::test]
    async fn test_presence_manager_leave() {
        let (tx, _rx) = mpsc::unbounded_channel();
        let manager = PresenceManager::new(1, tx);

        manager
            .handle_presence_update(
                2,
                Presence {
                    avatar_hue: 90.0,
                    avatar_shape: 3,
                },
            )
            .await;
        assert_eq!(manager.get_all().await.len(), 1);

        manager.handle_participant_leave(2).await;
        assert_eq!(manager.get_all().await.len(), 0);
    }
}
