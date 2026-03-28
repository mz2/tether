//! Reconnection logic with exponential backoff.
//!
//! Provides automatic reconnection for WebSocket connections.

use std::time::Duration;

/// Exponential backoff configuration.
#[derive(Debug, Clone)]
pub struct BackoffConfig {
    /// Initial delay before first reconnection attempt.
    pub initial_delay: Duration,
    /// Maximum delay between reconnection attempts.
    pub max_delay: Duration,
    /// Multiplier for each subsequent attempt.
    pub multiplier: f64,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        Self {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            multiplier: 2.0,
        }
    }
}

/// Exponential backoff state.
#[derive(Debug, Clone)]
pub struct Backoff {
    config: BackoffConfig,
    current_delay: Duration,
    attempt: u32,
}

impl Backoff {
    /// Create a new backoff with the given configuration.
    pub fn new(config: BackoffConfig) -> Self {
        Self {
            current_delay: config.initial_delay,
            config,
            attempt: 0,
        }
    }

    /// Create a new backoff with default configuration.
    pub fn default_config() -> Self {
        Self::new(BackoffConfig::default())
    }

    /// Get the next delay and increment the attempt counter.
    pub fn next_delay(&mut self) -> Duration {
        let delay = self.current_delay;

        // Calculate next delay
        let next_millis =
            (self.current_delay.as_millis() as f64 * self.config.multiplier) as u64;
        self.current_delay = Duration::from_millis(next_millis).min(self.config.max_delay);
        self.attempt += 1;

        delay
    }

    /// Reset the backoff to initial state.
    pub fn reset(&mut self) {
        self.current_delay = self.config.initial_delay;
        self.attempt = 0;
    }

    /// Get the current attempt number.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Check if we've exceeded a maximum number of attempts.
    pub fn exceeded_max_attempts(&self, max: u32) -> bool {
        self.attempt >= max
    }
}

/// Reconnection manager for a client connection.
#[derive(Debug)]
pub struct ReconnectionManager {
    backoff: Backoff,
    max_attempts: Option<u32>,
    enabled: bool,
}

impl ReconnectionManager {
    /// Create a new reconnection manager.
    pub fn new(config: BackoffConfig, max_attempts: Option<u32>) -> Self {
        Self {
            backoff: Backoff::new(config),
            max_attempts,
            enabled: true,
        }
    }

    /// Create with default configuration.
    pub fn default_config() -> Self {
        Self::new(BackoffConfig::default(), None)
    }

    /// Enable or disable automatic reconnection.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
    }

    /// Check if reconnection is enabled.
    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    /// Check if we should attempt reconnection.
    pub fn should_reconnect(&self) -> bool {
        if !self.enabled {
            return false;
        }

        if let Some(max) = self.max_attempts {
            return !self.backoff.exceeded_max_attempts(max);
        }

        true
    }

    /// Get the delay for the next reconnection attempt.
    pub fn next_delay(&mut self) -> Duration {
        self.backoff.next_delay()
    }

    /// Reset the backoff after a successful connection.
    pub fn on_connected(&mut self) {
        self.backoff.reset();
    }

    /// Get the current attempt number.
    pub fn attempt(&self) -> u32 {
        self.backoff.attempt()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_backoff_sequence() {
        let config = BackoffConfig {
            initial_delay: Duration::from_secs(1),
            max_delay: Duration::from_secs(30),
            multiplier: 2.0,
        };
        let mut backoff = Backoff::new(config);

        // 1s, 2s, 4s, 8s, 16s, 30s (max), 30s, ...
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
        assert_eq!(backoff.next_delay(), Duration::from_secs(2));
        assert_eq!(backoff.next_delay(), Duration::from_secs(4));
        assert_eq!(backoff.next_delay(), Duration::from_secs(8));
        assert_eq!(backoff.next_delay(), Duration::from_secs(16));
        assert_eq!(backoff.next_delay(), Duration::from_secs(30)); // capped
        assert_eq!(backoff.next_delay(), Duration::from_secs(30)); // stays at max
    }

    #[test]
    fn test_backoff_reset() {
        let mut backoff = Backoff::default_config();

        backoff.next_delay();
        backoff.next_delay();
        assert_eq!(backoff.attempt(), 2);

        backoff.reset();
        assert_eq!(backoff.attempt(), 0);
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
    }

    #[test]
    fn test_reconnection_manager_max_attempts() {
        let mut manager = ReconnectionManager::new(BackoffConfig::default(), Some(3));

        assert!(manager.should_reconnect());
        manager.next_delay();
        assert!(manager.should_reconnect());
        manager.next_delay();
        assert!(manager.should_reconnect());
        manager.next_delay();
        assert!(!manager.should_reconnect()); // exceeded max
    }

    #[test]
    fn test_reconnection_manager_disabled() {
        let mut manager = ReconnectionManager::default_config();

        assert!(manager.should_reconnect());
        manager.set_enabled(false);
        assert!(!manager.should_reconnect());
    }

    #[test]
    fn test_reconnection_manager_reset_on_connect() {
        let mut manager = ReconnectionManager::default_config();

        manager.next_delay();
        manager.next_delay();
        assert_eq!(manager.attempt(), 2);

        manager.on_connected();
        assert_eq!(manager.attempt(), 0);
    }
}
