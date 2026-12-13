//! Runner execution errors.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum RunnerError {
    #[error("failed to start runner '{command}': {source}")]
    SpawnFailed {
        command: String,
        #[source]
        source: std::io::Error,
    },

    #[error("I/O error in runner: {0}")]
    Io(#[from] std::io::Error),

    #[error("unsupported runner: {0}")]
    UnsupportedRunner(String),

    #[error("invalid runner output: {0}")]
    InvalidOutput(String),

    #[error("runner HTTP error: {0}")]
    HttpError(String),

    #[error("failed to parse runner response: {0}")]
    ParseError(String),
}
