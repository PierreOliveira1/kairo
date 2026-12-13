//! Kairo NDJSON UDS client.

use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

use crate::error::IpcError;
use crate::protocol::{IpcRequest, IpcResponse, MAX_IPC_LINE_BYTES};

const IPC_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone)]
pub struct IpcClient {
    socket_path: PathBuf,
    timeout: Duration,
}

impl IpcClient {
    pub fn new(socket_path: PathBuf) -> Self {
        Self {
            socket_path,
            timeout: IPC_TIMEOUT,
        }
    }

    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub async fn request(&self, req: &IpcRequest) -> Result<IpcResponse, IpcError> {
        let mut payload = serde_json::to_vec(req)?;
        payload.push(b'\n');
        if payload.len() > MAX_IPC_LINE_BYTES {
            return Err(IpcError::PayloadTooLarge);
        }

        let exchange = async {
            let mut stream = UnixStream::connect(&self.socket_path).await?;
            stream.write_all(&payload).await?;
            stream.flush().await?;

            let mut limited = stream.take((MAX_IPC_LINE_BYTES + 1) as u64);
            let mut response_bytes = Vec::new();
            limited.read_to_end(&mut response_bytes).await?;

            if response_bytes.len() > MAX_IPC_LINE_BYTES {
                return Err(IpcError::PayloadTooLarge);
            }

            let line = response_bytes
                .split(|byte| *byte == b'\n')
                .next()
                .filter(|line| !line.is_empty())
                .ok_or_else(|| IpcError::Protocol("empty IPC response".to_string()))?;

            let response: IpcResponse = serde_json::from_slice(line)?;
            Ok(response)
        };

        tokio::time::timeout(self.timeout, exchange)
            .await
            .map_err(|_| IpcError::Timeout)?
    }
}
