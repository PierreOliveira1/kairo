//! Kairo lifecycle hooks: operator shell command or HTTP(S) POST.
//!
//! The target always comes from `agent.toml` (the operator), never from the
//! agent. This is why the only shell use allowed in Kairo lives here.

use std::env;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::now_epoch_ms;
use kairo_ipc::HOOK_TIMEOUT_SECS;
use kairo_sandbox::{configure_process_group, wait_child_killing_group, KillProcessGroupOnDrop};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

const MAX_HOOK_ERROR_CHARS: usize = 512;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookEvent {
    ApprovalNeeded,
    Escalation,
    BudgetExceeded,
    RunFailed,
    DigestReady,
}

impl HookEvent {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ApprovalNeeded => "on_approval_needed",
            Self::Escalation => "on_escalation",
            Self::BudgetExceeded => "on_budget_exceeded",
            Self::RunFailed => "on_run_failed",
            Self::DigestReady => "on_digest_ready",
        }
    }
}

/// `http://`/`https://` targets receive a JSON POST; any other target runs via
/// `/bin/sh -c` with the JSON on stdin.
pub async fn dispatch_hook(target: &str, event: HookEvent, payload: Value) -> anyhow::Result<()> {
    let envelope = json!({
        "event": event.as_str(),
        "timestamp_ms": now_epoch_ms(),
        "payload": payload,
    });

    if target.starts_with("http://") || target.starts_with("https://") {
        return post_http_hook(target, &envelope).await;
    }

    run_shell_hook(target, &envelope).await
}

/// Fires the hook without ever taking down the daemon or the run.
pub async fn dispatch_hook_best_effort(target: Option<&str>, event: HookEvent, payload: Value) {
    let Some(target) = target else {
        return;
    };

    if let Err(error) = dispatch_hook(target, event, payload).await {
        tracing::warn!(
            hook = event.as_str(),
            %error,
            "lifecycle hook failed (ignored)"
        );
    }
}

async fn post_http_hook(target: &str, envelope: &Value) -> anyhow::Result<()> {
    let origin = http_hook_origin(target);
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(HOOK_TIMEOUT_SECS))
        .build()
        .context("create HTTP hook client")?;

    let response = client
        .post(target)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .json(envelope)
        .send()
        .await
        .map_err(|error| anyhow::anyhow!("HTTP hook {origin} failed: {}", error.without_url()))?;

    let status = response.status();
    if !status.is_success() {
        bail!("HTTP hook {origin} returned status {status}");
    }

    Ok(())
}

fn http_hook_origin(target: &str) -> String {
    match reqwest::Url::parse(target) {
        Ok(url) => match url.host_str() {
            Some(host) => format!("{}://{host}", url.scheme()),
            None => "HTTP hook".to_string(),
        },
        Err(_) => "HTTP hook".to_string(),
    }
}

async fn run_shell_hook(target: &str, envelope: &Value) -> anyhow::Result<()> {
    let body = serde_json::to_vec(envelope).context("serialize hook envelope")?;

    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(target)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear()
        .env("PATH", "/usr/bin:/bin");
    configure_process_group(&mut command);

    if let Some(home) = env::var_os("HOME") {
        command.env("HOME", home);
    }
    if let Some(lang) = env::var_os("LANG") {
        command.env("LANG", lang);
    }

    let mut child = command.spawn().context("start shell hook")?;
    let mut outer_guard = KillProcessGroupOnDrop::new(child.id());
    let stdin = child.stdin.take();

    let exchange = async move {
        if let Some(mut stdin) = stdin {
            stdin
                .write_all(&body)
                .await
                .context("write shell hook stdin")?;
            let _ = stdin.shutdown().await;
        }
        wait_child_killing_group(child, Duration::from_secs(HOOK_TIMEOUT_SECS))
            .await
            .context("wait for shell hook")
    };

    let output = match tokio::time::timeout(Duration::from_secs(HOOK_TIMEOUT_SECS), exchange).await
    {
        Ok(result) => {
            let output = result?;
            outer_guard.disarm();
            output
        }
        Err(_) => bail!("shell hook exceeded {HOOK_TIMEOUT_SECS}s"),
    };

    if output.timed_out {
        bail!("shell hook exceeded {HOOK_TIMEOUT_SECS}s");
    }

    if output.exit_code != Some(0) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        let trimmed = stderr.trim();
        let detail: String = trimmed.chars().take(MAX_HOOK_ERROR_CHARS).collect();
        let status = output
            .exit_code
            .map_or_else(|| "unknown".to_string(), |code| code.to_string());
        if detail.is_empty() {
            bail!("shell hook exited with status {status}");
        }
        bail!("shell hook exited with status {status}: {detail}");
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    #[test]
    fn hook_event_names_are_stable() {
        assert_eq!(HookEvent::ApprovalNeeded.as_str(), "on_approval_needed");
        assert_eq!(HookEvent::Escalation.as_str(), "on_escalation");
        assert_eq!(HookEvent::BudgetExceeded.as_str(), "on_budget_exceeded");
        assert_eq!(HookEvent::RunFailed.as_str(), "on_run_failed");
        assert_eq!(HookEvent::DigestReady.as_str(), "on_digest_ready");
    }

    #[tokio::test]
    async fn shell_hook_receives_the_exact_json_on_stdin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let capture = dir.path().join("hook.json");
        let target = format!("cat > '{}'", capture.display());

        dispatch_hook(
            &target,
            HookEvent::ApprovalNeeded,
            json!({"approval_id": "apr_1", "tool": "git"}),
        )
        .await
        .expect("shell hook");

        let raw = std::fs::read_to_string(&capture).expect("read captured stdin");
        let envelope: Value = serde_json::from_str(&raw).expect("JSON envelope");
        assert_eq!(envelope["event"], "on_approval_needed");
        assert_eq!(envelope["payload"]["approval_id"], "apr_1");
        assert_eq!(envelope["payload"]["tool"], "git");
        assert!(envelope["timestamp_ms"].as_i64().is_some_and(|ts| ts > 0));
    }

    #[tokio::test]
    async fn http_hook_receives_post_json() {
        let (target, body) = start_http_hook_server("200 OK").await;

        dispatch_hook(
            &target,
            HookEvent::Escalation,
            json!({"agent_id": "agent-a", "reason": "test"}),
        )
        .await
        .expect("HTTP hook");

        let envelope = body.await.expect("captured body");
        assert_eq!(envelope["event"], "on_escalation");
        assert_eq!(envelope["payload"]["agent_id"], "agent-a");
        assert_eq!(envelope["payload"]["reason"], "test");
    }

    #[tokio::test]
    async fn http_hook_fails_on_non_2xx_status() {
        let (target, _body) = start_http_hook_server("500 Internal Server Error").await;

        let result = dispatch_hook(&target, HookEvent::RunFailed, json!({"error": "x"})).await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn best_effort_ignores_missing_target_and_errors() {
        dispatch_hook_best_effort(None, HookEvent::DigestReady, json!({})).await;
        dispatch_hook_best_effort(
            Some("/path/that/does/not/exist/kairo-hook"),
            HookEvent::DigestReady,
            json!({}),
        )
        .await;
    }

    async fn start_http_hook_server(status: &'static str) -> (String, oneshot::Receiver<Value>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind hook server");
        let address = listener.local_addr().expect("local address");
        let (body_tx, body_rx) = oneshot::channel();

        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept hook");
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];

            let header_end = loop {
                let read = stream.read(&mut chunk).await.expect("read request");
                if read == 0 {
                    return;
                }
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    break position + 4;
                }
            };

            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);

            while buffer.len() < header_end + content_length {
                let read = stream.read(&mut chunk).await.expect("read body");
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }

            let end = (header_end + content_length).min(buffer.len());
            let body: Value =
                serde_json::from_slice(&buffer[header_end..end]).expect("hook JSON body");
            let _ = body_tx.send(body);

            let response =
                format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
            stream
                .write_all(response.as_bytes())
                .await
                .expect("respond to hook");
        });

        (format!("http://{address}/hook"), body_rx)
    }
}
