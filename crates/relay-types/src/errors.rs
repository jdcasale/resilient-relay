//! Error types for the relay service.

use thiserror::Error;

/// Error type for queue operations.
#[derive(Error, Debug, Clone)]
pub enum QueueError {
    #[error("Message already exists (duplicate)")]
    Duplicate,

    #[error("Queue is full")]
    Full,

    #[error("Message not found")]
    NotFound,

    #[error("Queue error: {0}")]
    Other(String),
}

/// Error type for message source operations.
#[derive(Error, Debug)]
pub enum SourceError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Stream closed")]
    StreamClosed,

    #[error("Timeout waiting for message")]
    Timeout,

    #[error("Source error: {0}")]
    Other(String),
}

/// Error type for sink operations.
#[derive(Error, Debug, Clone)]
pub enum SinkError {
    #[error("Connection failed: {0}")]
    ConnectionFailed(String),

    #[error("Send failed: {0}")]
    SendFailed(String),

    #[error("Timeout")]
    Timeout,

    #[error("Remote rejected message: {0}")]
    Rejected(String),

    #[error("Sink closed")]
    Closed,

    #[error("Operation not supported: {0}")]
    NotSupported(String),
}

impl SinkError {
    /// Returns true if this error is ambiguous - we don't know if the sink
    /// actually received and processed the message.
    ///
    /// Ambiguous errors should NOT be retried because:
    /// - The sink might have succeeded (causing duplicates on retry)
    /// - After max retries, we'd dead-letter a message that was actually delivered
    ///
    /// Instead, ambiguous failures should be immediately dead-lettered and
    /// routed through a separate low-volume path that can handle dedup.
    pub fn is_ambiguous(&self) -> bool {
        match self {
            // Explicit rejection - sink told us it failed, safe to retry
            SinkError::Rejected(_) => false,

            // Not supported is not ambiguous - we know it didn't process
            SinkError::NotSupported(_) => false,

            // Ambiguous - request may have been processed
            SinkError::Timeout => true,
            SinkError::ConnectionFailed(_) => true,
            SinkError::SendFailed(_) => true,
            SinkError::Closed => true,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_queue_error_display() {
        assert!(QueueError::Duplicate.to_string().contains("duplicate"));
        assert!(QueueError::Full.to_string().contains("full"));
        assert!(QueueError::NotFound.to_string().contains("not found"));
        assert!(QueueError::Other("custom".to_string())
            .to_string()
            .contains("custom"));
    }

    #[test]
    fn test_source_error_display() {
        assert!(SourceError::ConnectionFailed("network down".to_string())
            .to_string()
            .contains("Connection failed"));
        assert!(SourceError::StreamClosed
            .to_string()
            .contains("Stream closed"));
        assert!(SourceError::Timeout.to_string().contains("Timeout"));
        assert!(SourceError::Other("custom error".to_string())
            .to_string()
            .contains("custom error"));
    }

    #[test]
    fn test_sink_error_display() {
        assert!(SinkError::ConnectionFailed("timeout".to_string())
            .to_string()
            .contains("Connection failed"));
        assert!(SinkError::SendFailed("network error".to_string())
            .to_string()
            .contains("Send failed"));
        assert!(SinkError::Timeout.to_string().contains("Timeout"));
        assert!(SinkError::Rejected("bad request".to_string())
            .to_string()
            .contains("rejected"));
        assert!(SinkError::Closed.to_string().contains("closed"));
    }

    #[test]
    fn test_sink_error_is_ambiguous() {
        // Rejected is NOT ambiguous - sink explicitly told us it failed
        assert!(!SinkError::Rejected("bad request".to_string()).is_ambiguous());

        // All others ARE ambiguous - we don't know if sink processed the message
        assert!(SinkError::Timeout.is_ambiguous());
        assert!(SinkError::ConnectionFailed("reset".to_string()).is_ambiguous());
        assert!(SinkError::SendFailed("network error".to_string()).is_ambiguous());
        assert!(SinkError::Closed.is_ambiguous());
    }
}
