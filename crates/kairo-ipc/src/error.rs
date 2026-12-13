//! Kairo local IPC protocol errors.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("I/O error in IPC: {0}")]
    Io(#[from] std::io::Error),

    #[error("IPC serialization error: {0}")]
    Serde(#[from] serde_json::Error),

    #[error("invalid IPC protocol: {0}")]
    Protocol(String),

    #[error("IPC payload exceeds the line limit")]
    PayloadTooLarge,

    #[error("IPC operation timed out")]
    Timeout,
}
