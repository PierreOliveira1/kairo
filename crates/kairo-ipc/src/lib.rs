//! Kairo local IPC: UDS with NDJSON.

pub mod client;
pub mod error;
pub mod protocol;
pub mod server;

pub use client::IpcClient;
pub use error::IpcError;
pub use protocol::{
    IpcRequest, IpcResponse, DEFAULT_WAIT_SECS, EXEC_TOOL_MAX_SECS, HOOK_TIMEOUT_SECS,
    MAX_IPC_LINE_BYTES, MAX_WAIT_SECS, SHIM_IPC_TIMEOUT_SECS,
};
pub use server::{IpcFuture, IpcHandler, IpcServer};
