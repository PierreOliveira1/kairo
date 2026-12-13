//! Kairo encrypted secrets vault errors.

use std::path::PathBuf;

use thiserror::Error;

#[derive(Debug, Error)]
pub enum VaultError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("vault already exists at {}", path.display())]
    AlreadyExists { path: PathBuf },

    #[error("vault not found at {}", path.display())]
    NotFound { path: PathBuf },

    #[error("invalid secret name '{name}'")]
    InvalidKeyName { name: String },

    #[error("insecure permissions on {}: mode {mode:o}", path.display())]
    InsecurePermissions { path: PathBuf, mode: u32 },

    #[error("could not decrypt the vault (wrong passphrase or tampered file)")]
    DecryptionFailed,

    #[error("failed to serialize the vault: {0}")]
    Serialization(#[from] serde_json::Error),

    #[error("cryptography error: {0}")]
    Crypto(String),
}
