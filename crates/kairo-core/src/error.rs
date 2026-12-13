//! Typed errors for the Kairo foundation.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("failed to parse TOML: {0}")]
    TomlParse(#[from] toml::de::Error),

    #[error("invalid value '{value}' for {kind}")]
    InvalidEnum { kind: &'static str, value: String },

    #[error("invalid configuration: {0}")]
    InvalidConfig(String),

    #[error("could not resolve the home directory (HOME is not set)")]
    HomeDirUnavailable,
}
