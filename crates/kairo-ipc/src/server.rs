//! Kairo NDJSON UDS server.

use std::future::Future;
use std::io::ErrorKind;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::watch;

use crate::error::IpcError;
use crate::protocol::{IpcRequest, IpcResponse, MAX_IPC_LINE_BYTES};

const IPC_TIMEOUT: Duration = Duration::from_secs(30);

pub type IpcFuture = Pin<Box<dyn Future<Output = IpcResponse> + Send>>;

pub trait IpcHandler: Send + Sync + 'static {
    fn handle(&self, req: IpcRequest) -> IpcFuture;
}

pub struct IpcServer {
    listener: UnixListener,
    socket_path: PathBuf,
    socket_identity: (u64, u64),
}

impl IpcServer {
    /// Creates the parent directory (0700), the socket, and restricts its permission to 0600.
    pub fn bind(socket_path: &Path) -> Result<Self, IpcError> {
        ensure_parent_dir(socket_path)?;

        match std::fs::symlink_metadata(socket_path) {
            Ok(metadata) => {
                if metadata.file_type().is_socket() {
                    match std::os::unix::net::UnixStream::connect(socket_path) {
                        Ok(_stream) => {
                            return Err(IpcError::Protocol(
                                "daemon already running on this socket".to_string(),
                            ));
                        }
                        Err(error)
                            if error.kind() == ErrorKind::ConnectionRefused
                                || error.kind() == ErrorKind::NotFound =>
                        {
                            if let Err(remove_error) = std::fs::remove_file(socket_path) {
                                if remove_error.kind() != ErrorKind::NotFound {
                                    return Err(IpcError::Io(remove_error));
                                }
                            }
                        }
                        Err(error) => return Err(IpcError::Io(error)),
                    }
                } else {
                    return Err(IpcError::Protocol(format!(
                        "{} already exists and is not a socket",
                        socket_path.display()
                    )));
                }
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(IpcError::Io(error)),
        }

        let listener = UnixListener::bind(socket_path)?;
        if let Err(error) =
            std::fs::set_permissions(socket_path, std::fs::Permissions::from_mode(0o600))
        {
            let _ = std::fs::remove_file(socket_path);
            return Err(IpcError::Io(error));
        }

        let metadata = std::fs::symlink_metadata(socket_path)?;
        let socket_identity = (metadata.dev(), metadata.ino());

        Ok(Self {
            listener,
            socket_path: socket_path.to_path_buf(),
            socket_identity,
        })
    }

    pub async fn serve(
        self,
        handler: Arc<dyn IpcHandler>,
        mut shutdown: watch::Receiver<bool>,
    ) -> Result<(), IpcError> {
        if *shutdown.borrow() {
            return Ok(());
        }

        loop {
            tokio::select! {
                accepted = self.listener.accept() => {
                    match accepted {
                        Ok((stream, _addr)) => {
                            let handler = Arc::clone(&handler);
                            tokio::spawn(async move {
                                if let Err(error) = handle_connection(stream, handler).await {
                                    tracing::warn!(%error, "IPC connection ended with an error");
                                }
                            });
                        }
                        Err(error) => {
                            tracing::warn!(%error, "transient IPC accept error");
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() {
                        break;
                    }
                }
            }
        }

        Ok(())
    }
}

impl Drop for IpcServer {
    fn drop(&mut self) {
        remove_socket(&self.socket_path, self.socket_identity);
    }
}

fn ensure_parent_dir(socket_path: &Path) -> Result<(), IpcError> {
    let Some(parent) = socket_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    else {
        return Ok(());
    };

    if parent.exists() {
        return Ok(());
    }

    let mut builder = std::fs::DirBuilder::new();
    builder.recursive(true).mode(0o700);
    builder.create(parent)?;
    Ok(())
}

fn remove_socket(path: &Path, identity: (u64, u64)) {
    if let Ok(metadata) = std::fs::symlink_metadata(path) {
        if metadata.file_type().is_socket() && (metadata.dev(), metadata.ino()) == identity {
            let _ = std::fs::remove_file(path);
        }
    }
}

async fn handle_connection(
    mut stream: UnixStream,
    handler: Arc<dyn IpcHandler>,
) -> Result<(), IpcError> {
    let line = match tokio::time::timeout(IPC_TIMEOUT, read_line_limited(&mut stream)).await {
        Ok(Ok(line)) => line,
        Ok(Err(IpcError::PayloadTooLarge)) => {
            write_response_with_timeout(
                &mut stream,
                &IpcResponse::err(
                    "payload_too_large",
                    format!("IPC line exceeds {MAX_IPC_LINE_BYTES} bytes"),
                ),
            )
            .await?;
            return Ok(());
        }
        Ok(Err(error)) => return Err(error),
        Err(_) => return Err(IpcError::Timeout),
    };

    let request = match serde_json::from_slice::<IpcRequest>(&line) {
        Ok(request) => request,
        Err(error) => {
            write_response_with_timeout(
                &mut stream,
                &IpcResponse::err("protocol", format!("invalid JSON: {error}")),
            )
            .await?;
            return Ok(());
        }
    };

    let response = handler.handle(request).await;
    write_response_with_timeout(&mut stream, &response).await
}

async fn read_line_limited(stream: &mut UnixStream) -> Result<Vec<u8>, IpcError> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 8192];

    loop {
        if let Some(position) = buffer.iter().position(|byte| *byte == b'\n') {
            if position + 1 > MAX_IPC_LINE_BYTES {
                return Err(IpcError::PayloadTooLarge);
            }
            buffer.truncate(position + 1);
            return Ok(buffer);
        }

        if buffer.len() > MAX_IPC_LINE_BYTES {
            return Err(IpcError::PayloadTooLarge);
        }

        let remaining = MAX_IPC_LINE_BYTES + 1 - buffer.len();
        let to_read = remaining.min(chunk.len());
        let read = stream.read(&mut chunk[..to_read]).await?;
        if read == 0 {
            return Err(IpcError::Protocol(if buffer.is_empty() {
                "connection closed without data".to_string()
            } else {
                "connection closed before the end of the line".to_string()
            }));
        }
        buffer.extend_from_slice(&chunk[..read]);
    }
}

async fn write_response_with_timeout(
    stream: &mut UnixStream,
    response: &IpcResponse,
) -> Result<(), IpcError> {
    tokio::time::timeout(IPC_TIMEOUT, write_response(stream, response))
        .await
        .map_err(|_| IpcError::Timeout)?
}

async fn write_response(stream: &mut UnixStream, response: &IpcResponse) -> Result<(), IpcError> {
    let mut payload = serde_json::to_vec(response)?;
    payload.push(b'\n');
    stream.write_all(&payload).await?;
    stream.flush().await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::client::IpcClient;
    use serde_json::json;

    struct TestHandler;

    impl IpcHandler for TestHandler {
        fn handle(&self, req: IpcRequest) -> IpcFuture {
            Box::pin(async move {
                match req {
                    IpcRequest::Ping => IpcResponse::ok(json!({"pong": true})),
                    _ => IpcResponse::err("unsupported", "request not supported in the test"),
                }
            })
        }
    }

    fn start_server(
        socket: &Path,
    ) -> (
        watch::Sender<bool>,
        tokio::task::JoinHandle<Result<(), IpcError>>,
    ) {
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let server = IpcServer::bind(socket).expect("server bind");
        let handle = tokio::spawn(server.serve(Arc::new(TestHandler), shutdown_rx));
        (shutdown_tx, handle)
    }

    fn assert_ok(response: IpcResponse) {
        match response {
            IpcResponse::Ok { data } => {
                assert_eq!(data.get("pong").and_then(|v| v.as_bool()), Some(true))
            }
            other => panic!("unexpected response: {other:?}"),
        }
    }

    #[tokio::test]
    async fn socket_and_parent_directory_have_restricted_permissions() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("d").join("k.sock");

        let server = IpcServer::bind(&socket).expect("bind");

        let socket_mode = std::fs::metadata(&socket)
            .expect("socket metadata")
            .permissions()
            .mode()
            & 0o777;
        let parent = socket.parent().expect("parent directory");
        let dir_mode = std::fs::metadata(parent)
            .expect("directory metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(socket_mode, 0o600);
        assert_eq!(dir_mode, 0o700);

        drop(server);
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn ping_roundtrip_and_concurrent_requests() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("k.sock");
        let (shutdown, serve) = start_server(&socket);
        let client = IpcClient::new(socket.clone());

        assert_ok(client.request(&IpcRequest::Ping).await.expect("ping"));

        let mut tasks = Vec::new();
        for _ in 0..10 {
            let client = client.clone();
            tasks.push(tokio::spawn(async move {
                client.request(&IpcRequest::Ping).await
            }));
        }
        for task in tasks {
            assert_ok(task.await.expect("join").expect("concurrent request"));
        }

        shutdown.send(true).expect("signal shutdown");
        serve.await.expect("server join").expect("serve");
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn shutdown_via_watch_removes_socket_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("k.sock");
        let (shutdown, serve) = start_server(&socket);

        assert!(socket.exists());
        shutdown.send(true).expect("signal shutdown");
        serve.await.expect("server join").expect("serve");

        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn oversized_line_is_rejected_without_stopping_server() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("k.sock");
        let (shutdown, serve) = start_server(&socket);

        let mut stream = UnixStream::connect(&socket).await.expect("connect");
        stream
            .write_all(&vec![b'a'; MAX_IPC_LINE_BYTES + 1])
            .await
            .expect("write large payload");
        stream.shutdown().await.expect("close write side");

        let mut response_bytes = Vec::new();
        stream
            .read_to_end(&mut response_bytes)
            .await
            .expect("read response");
        let line = response_bytes
            .split(|byte| *byte == b'\n')
            .next()
            .expect("response line");
        let response: IpcResponse = serde_json::from_slice(line).expect("JSON response");
        match response {
            IpcResponse::Err { code, .. } => assert_eq!(code, "payload_too_large"),
            other => panic!("unexpected response: {other:?}"),
        }

        let client = IpcClient::new(socket.clone());
        assert_ok(
            client
                .request(&IpcRequest::Ping)
                .await
                .expect("server still alive"),
        );

        shutdown.send(true).expect("signal shutdown");
        serve.await.expect("server join").expect("serve");
    }

    #[tokio::test]
    async fn empty_connection_closes_without_stopping_server() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("k.sock");
        let (shutdown, serve) = start_server(&socket);

        let stream = UnixStream::connect(&socket).await.expect("connect");
        drop(stream);

        let client = IpcClient::new(socket.clone());
        assert_ok(
            client
                .request(&IpcRequest::Ping)
                .await
                .expect("server still alive after EOF"),
        );

        shutdown.send(true).expect("signal shutdown");
        serve.await.expect("server join").expect("serve");
    }

    #[tokio::test]
    async fn bind_refuses_to_steal_a_live_socket() {
        let dir = tempfile::tempdir().expect("tempdir");
        let socket = dir.path().join("k.sock");
        let (shutdown, serve) = start_server(&socket);

        let second = IpcServer::bind(&socket);
        assert!(matches!(second, Err(IpcError::Protocol(_))));
        drop(second);
        assert!(socket.exists());

        let client = IpcClient::new(socket.clone());
        assert_ok(
            client
                .request(&IpcRequest::Ping)
                .await
                .expect("first server still alive"),
        );

        shutdown.send(true).expect("signal shutdown");
        serve.await.expect("server join").expect("serve");
        assert!(!socket.exists());
    }

    #[test]
    fn bind_refuses_to_overwrite_non_socket() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("not-a-socket");
        std::fs::write(&path, b"content").expect("create file");

        let result = IpcServer::bind(&path);

        assert!(matches!(result, Err(IpcError::Protocol(_))));
        assert_eq!(std::fs::read(&path).expect("read file"), b"content");
    }
}
