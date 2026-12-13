//! Kairo execution sandbox errors.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum SandboxError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid tool name '{name}'")]
    InvalidToolName { name: String },

    #[error("command not found: '{command}'")]
    CommandNotFound { command: String },
}
