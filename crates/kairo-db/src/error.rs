//! Kairo persistence-layer errors.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    #[error("database actor channel was closed")]
    ChannelClosed,

    #[error("lease lost for run '{run_id}'")]
    LeaseLost { run_id: String },

    #[error("approval '{id}' not found")]
    ApprovalNotFound { id: String },

    #[error("approval '{id}' is not pending (status: {status})")]
    ApprovalNotPending { id: String, status: String },

    #[error("approval '{id}' expired")]
    ApprovalExpired { id: String },

    #[error("invalid data: {0}")]
    InvalidData(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}
