//! `argv[0]` multi-call router: when the Kairo binary is invoked through a
//! tool symlink, the call is forwarded to the daemon over IPC.

use std::env;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use kairo_ipc::{IpcClient, IpcError, IpcRequest, IpcResponse};
use serde_json::Value;

const EXIT_POLICY_DENIED: i32 = 126;
const EXIT_APPROVAL_PENDING: i32 = 75;
const EXIT_UNKNOWN_TIMEOUT: i32 = 124;

/// Extracts the tool name from `argv[0]`.
///
/// Returns `None` for the `kairo` binary itself (or `.exe` variants) and for
/// empty basenames.
pub fn detect_shim_tool_name(argv0: &str) -> Option<String> {
    let file_name = Path::new(argv0).file_name()?.to_str()?;
    let lower = file_name.to_ascii_lowercase();
    let name = if lower.ends_with(".exe") {
        &file_name[..file_name.len() - 4]
    } else {
        file_name
    };

    if name.is_empty() || name.eq_ignore_ascii_case("kairo") {
        None
    } else {
        Some(name.to_string())
    }
}

/// Executes a tool shim and returns the process exit code.
pub async fn run_shim(tool_name: &str, argv: Vec<String>) -> i32 {
    let Some(socket) = env::var_os("KAIRO_SOCKET").filter(|value| !value.is_empty()) else {
        write_stderr("STATUS=POLICY_DENIED reason=missing KAIRO_SOCKET or KAIRO_RUN_TOKEN\n");
        return EXIT_POLICY_DENIED;
    };
    let Some(run_token) = env::var_os("KAIRO_RUN_TOKEN").filter(|value| !value.is_empty()) else {
        write_stderr("STATUS=POLICY_DENIED reason=missing KAIRO_SOCKET or KAIRO_RUN_TOKEN\n");
        return EXIT_POLICY_DENIED;
    };

    exec_tool_via_ipc(
        PathBuf::from(socket),
        run_token.to_string_lossy().into_owned(),
        tool_name,
        argv,
    )
    .await
}

pub async fn exec_tool_via_ipc(
    socket: PathBuf,
    run_token: String,
    tool_name: &str,
    argv: Vec<String>,
) -> i32 {
    let request = IpcRequest::ExecTool {
        run_token,
        tool: tool_name.to_string(),
        argv,
    };
    let client =
        IpcClient::new(socket).with_timeout(Duration::from_secs(kairo_ipc::SHIM_IPC_TIMEOUT_SECS));
    let response = match client.request(&request).await {
        Ok(response) => response,
        Err(IpcError::Timeout) => {
            write_stderr(
                "STATUS=UNKNOWN reason=timed out waiting for the daemon; the tool may have run\n",
            );
            return EXIT_UNKNOWN_TIMEOUT;
        }
        Err(error) => {
            write_stderr(&format!(
                "IPC error while executing '{tool_name}': {error}\n"
            ));
            return EXIT_POLICY_DENIED;
        }
    };

    let data = match response {
        IpcResponse::Ok { data } => data,
        IpcResponse::Err { code, message } => {
            write_stderr(&format!("IPC error: {code}: {message}\n"));
            return EXIT_POLICY_DENIED;
        }
    };

    match data.get("outcome").and_then(Value::as_str) {
        Some("executed") => {
            let stdout = data.get("stdout").and_then(Value::as_str).unwrap_or("");
            let stderr = data.get("stderr").and_then(Value::as_str).unwrap_or("");
            let exit_code = data
                .get("exit_code")
                .and_then(Value::as_i64)
                .and_then(|code| i32::try_from(code).ok())
                .unwrap_or(EXIT_POLICY_DENIED);

            write_stdout(stdout);
            write_stderr(stderr);
            exit_code
        }
        Some("approval_pending") => {
            let approval_id = data
                .get("approval_id")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let reason = data.get("reason").and_then(Value::as_str).unwrap_or("");
            write_stdout(&format!(
                "STATUS=APPROVAL_PENDING id={approval_id} reason={reason}\n"
            ));
            EXIT_APPROVAL_PENDING
        }
        Some("policy_denied") => {
            let reason = data.get("reason").and_then(Value::as_str).unwrap_or("");
            write_stderr(&format!("STATUS=POLICY_DENIED reason={reason}\n"));
            EXIT_POLICY_DENIED
        }
        _ => {
            write_stderr("STATUS=POLICY_DENIED reason=invalid IPC response\n");
            EXIT_POLICY_DENIED
        }
    }
}

fn write_stdout(text: &str) {
    let mut stdout = std::io::stdout().lock();
    let _ = stdout.write_all(text.as_bytes());
    let _ = stdout.flush();
}

fn write_stderr(text: &str) {
    let mut stderr = std::io::stderr().lock();
    let _ = stderr.write_all(text.as_bytes());
    let _ = stderr.flush();
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::const_new(());

    struct ShimEnvGuard;

    impl Drop for ShimEnvGuard {
        fn drop(&mut self) {
            env::remove_var("KAIRO_SOCKET");
            env::remove_var("KAIRO_RUN_TOKEN");
        }
    }

    #[test]
    fn detects_tool_name_from_argv0() {
        assert_eq!(
            detect_shim_tool_name("my-tool"),
            Some("my-tool".to_string())
        );
        assert_eq!(
            detect_shim_tool_name("/tmp/run/bin/python3.12"),
            Some("python3.12".to_string())
        );

        assert_eq!(detect_shim_tool_name("kairo"), None);
        assert_eq!(detect_shim_tool_name("/usr/local/bin/kairo"), None);
        assert_eq!(detect_shim_tool_name("KAIRO.exe"), None);
        assert_eq!(detect_shim_tool_name(""), None);
    }

    #[tokio::test]
    async fn missing_socket_or_token_fails_closed() {
        let _guard = ENV_LOCK.lock().await;
        let _env_guard = ShimEnvGuard;
        env::remove_var("KAIRO_SOCKET");
        env::remove_var("KAIRO_RUN_TOKEN");

        assert_eq!(run_shim("my-tool", Vec::new()).await, EXIT_POLICY_DENIED);

        env::set_var("KAIRO_SOCKET", "/tmp/kairo-missing.sock");
        env::set_var("KAIRO_RUN_TOKEN", "rt_test");
        assert_eq!(run_shim("my-tool", Vec::new()).await, EXIT_POLICY_DENIED);
    }
}
