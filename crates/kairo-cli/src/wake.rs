use std::env;
use std::path::{Path, PathBuf};
use std::process::{Command as StdCommand, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use kairo_core::is_valid_agent_id;
use serde_json::{json, Value};

use crate::session::WakeMode;
use tokio::process::Command;

const MAX_WAKE_DETAIL_CHARS: usize = 200;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DetectedWake {
    pub driver: &'static str,
    pub wake_cmd: String,
}

pub fn detect_host_wake_cmd(agent_id: &str) -> Option<DetectedWake> {
    if !is_valid_agent_id(agent_id) {
        return None;
    }

    let kairo_bin = env::current_exe()
        .map(|path| path.to_string_lossy().into_owned())
        .unwrap_or_else(|_| "kairo".to_string());
    let quoted_bin = shell_single_quote(&kairo_bin);

    if let Some(session_id) = detect_opencode_session() {
        return Some(DetectedWake {
            driver: "opencode",
            wake_cmd: format!(
                "{} wake-driver opencode --session {} --agent {{{{agent_id}}}}",
                quoted_bin,
                shell_single_quote(&session_id)
            ),
        });
    }

    if let Some(pane) = detect_tmux_pane() {
        return Some(DetectedWake {
            driver: "tmux",
            wake_cmd: format!(
                "{} wake-driver tmux --pane {} --agent {{{{agent_id}}}}",
                quoted_bin,
                shell_single_quote(&pane)
            ),
        });
    }

    None
}

pub async fn run_opencode_wake(
    session_id: &str,
    agent_id: &str,
    event_type: Option<&str>,
    reason: Option<&str>,
    mode: WakeMode,
) -> anyhow::Result<()> {
    if !is_valid_session_id(session_id) {
        bail!("invalid opencode session id");
    }
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id");
    }

    let opencode = find_opencode_binary().context("opencode binary not found")?;
    let inbox_path = format!("/api/session/{session_id}/inbox");
    let mut inbox_command = direct_command(&opencode);
    inbox_command
        .arg("api")
        .arg("get")
        .arg(&inbox_path)
        .stdin(Stdio::null());
    let inbox = tokio::time::timeout(Duration::from_secs(5), inbox_command.output()).await;

    if let Ok(Ok(output)) = inbox {
        if output.status.success() {
            let stdout = String::from_utf8_lossy(&output.stdout);
            if inbox_invites_agent(&stdout, agent_id, mode) {
                return Ok(());
            }
        }
    }

    let text = wake_prompt(agent_id, event_type, reason, mode);
    let payload = opencode_payload(&text, mode);
    let prompt_path = format!("/api/session/{session_id}/prompt");
    let mut prompt_command = direct_command(&opencode);
    prompt_command
        .arg("api")
        .arg("post")
        .arg(&prompt_path)
        .arg("--data")
        .arg(&payload)
        .stdin(Stdio::null());
    let output = tokio::time::timeout(Duration::from_secs(15), prompt_command.output()).await;

    match output {
        Ok(Ok(output)) if output.status.success() => Ok(()),
        Ok(Ok(output)) => {
            let stderr = String::from_utf8_lossy(&output.stderr);
            bail!("opencode prompt failed: {}", stderr.trim());
        }
        Ok(Err(error)) => Err(error).context("run opencode prompt"),
        Err(_) => bail!("opencode prompt timed out"),
    }
}

pub async fn run_tmux_wake(
    pane: &str,
    agent_id: &str,
    event_type: Option<&str>,
    reason: Option<&str>,
    mode: WakeMode,
) -> anyhow::Result<()> {
    if !is_valid_pane(pane) {
        bail!("invalid tmux pane");
    }
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id");
    }

    let prompt = wake_prompt(agent_id, event_type, reason, mode);
    let mut send = direct_command("tmux");
    send.args(["send-keys", "-t", pane, "-l", prompt.as_str()])
        .stdin(Stdio::null());
    let output = send.output().await.context("send keys to tmux pane")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("tmux send-keys failed: {}", stderr.trim());
    }

    let mut enter = direct_command("tmux");
    enter
        .args(["send-keys", "-t", pane, "Enter"])
        .stdin(Stdio::null());
    let output = enter.output().await.context("send Enter to tmux pane")?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        bail!("tmux send-keys Enter failed: {}", stderr.trim());
    }

    Ok(())
}

fn direct_command(bin: impl AsRef<std::ffi::OsStr>) -> Command {
    let mut command = Command::new(bin);
    command.env_clear().kill_on_drop(true);
    for key in ["PATH", "HOME", "LANG"] {
        if let Some(value) = env::var_os(key) {
            command.env(key, value);
        }
    }
    command
}

fn detect_opencode_session() -> Option<String> {
    if let Some(raw) = env::var_os("OPENCODE_SESSION_ID") {
        let value = raw.to_string_lossy();
        if is_valid_session_id(value.as_ref()) {
            return Some(value.into_owned());
        }
    }

    if !process_ancestor_has_opencode() {
        return None;
    }

    let opencode = find_opencode_binary()?;
    let output = run_sync_capture(
        &opencode,
        &["api", "get", "/api/session"],
        Duration::from_secs(2),
    )?;
    let value: Value = serde_json::from_slice(&output.stdout).ok()?;
    let current_dir = env::current_dir().ok()?;
    session_id_for_directory(&value, &current_dir)
}

fn session_id_for_directory(value: &Value, current_dir: &Path) -> Option<String> {
    let current_dir = std::fs::canonicalize(current_dir).ok()?;
    let sessions = value.get("data")?.as_array()?;
    let mut matches = Vec::new();

    for session in sessions {
        let Some(id) = session.get("id").and_then(Value::as_str) else {
            continue;
        };
        if !is_valid_session_id(id) {
            continue;
        }
        let directory = session
            .get("location")
            .and_then(|location| location.get("directory"))
            .or_else(|| session.get("directory"))
            .and_then(Value::as_str);
        let Some(directory) = directory else {
            continue;
        };
        let Ok(directory) = std::fs::canonicalize(directory) else {
            continue;
        };
        if directory == current_dir {
            matches.push(id.to_string());
        }
    }

    if matches.len() == 1 {
        matches.pop()
    } else {
        None
    }
}

fn inbox_invites_agent(inbox: &str, agent_id: &str, mode: WakeMode) -> bool {
    let command = match mode {
        WakeMode::Wake => "next",
        WakeMode::Steer => "inbox",
    };
    inbox.contains(&format!("kairo {command} --agent {agent_id}`"))
}

fn opencode_payload(text: &str, mode: WakeMode) -> String {
    let delivery = match mode {
        WakeMode::Wake => "queue",
        WakeMode::Steer => "steer",
    };
    json!({
        "text": text,
        "delivery": delivery,
        "resume": true,
    })
    .to_string()
}

fn detect_tmux_pane() -> Option<String> {
    let tmux = env::var_os("TMUX")?;
    if tmux.is_empty() {
        return None;
    }
    let pane = env::var_os("TMUX_PANE")?;
    let pane = pane.to_string_lossy();
    if is_valid_pane(pane.as_ref()) {
        Some(pane.into_owned())
    } else {
        None
    }
}

fn process_ancestor_has_opencode() -> bool {
    let mut pid = std::process::id();
    for _ in 0..5 {
        let Some(parent) = read_parent_pid(pid) else {
            break;
        };
        if parent <= 1 {
            break;
        }
        if process_name(parent).is_some_and(|name| name.to_ascii_lowercase().contains("opencode")) {
            return true;
        }
        pid = parent;
    }
    false
}

fn read_parent_pid(pid: u32) -> Option<u32> {
    let pid_arg = pid.to_string();
    let output = StdCommand::new("ps")
        .args(["-o", "ppid=", "-p", pid_arg.as_str()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    String::from_utf8_lossy(&output.stdout).trim().parse().ok()
}

fn process_name(pid: u32) -> Option<String> {
    let pid_arg = pid.to_string();
    let output = StdCommand::new("ps")
        .args(["-o", "comm=", "-p", pid_arg.as_str()])
        .stdin(Stdio::null())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let raw = String::from_utf8_lossy(&output.stdout);
    Path::new(raw.trim())
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
}

fn run_sync_capture(bin: &Path, args: &[&str], timeout: Duration) -> Option<std::process::Output> {
    let mut child = StdCommand::new(bin)
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .ok()?;
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => return child.wait_with_output().ok(),
            Ok(None) if Instant::now() < deadline => {
                std::thread::sleep(Duration::from_millis(50));
            }
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
        }
    }
}

fn find_opencode_binary() -> Option<PathBuf> {
    let mut candidates = Vec::new();
    if let Some(path) = env::var_os("PATH") {
        candidates.extend(env::split_paths(&path).map(|dir| dir.join("opencode")));
    }
    if let Some(home) = env::var_os("HOME") {
        let home = PathBuf::from(home);
        candidates.push(home.join(".bun/bin/opencode"));
        candidates.push(home.join(".local/bin/opencode"));
    }
    candidates.push(PathBuf::from("/usr/local/bin/opencode"));
    candidates.push(PathBuf::from("/opt/homebrew/bin/opencode"));
    candidates.into_iter().find(|path| is_executable(path))
}

fn is_executable(path: &Path) -> bool {
    let Ok(metadata) = std::fs::metadata(path) else {
        return false;
    };
    if !metadata.is_file() {
        return false;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        metadata.permissions().mode() & 0o111 != 0
    }
    #[cfg(not(unix))]
    {
        true
    }
}

fn wake_prompt(
    agent_id: &str,
    event_type: Option<&str>,
    reason: Option<&str>,
    mode: WakeMode,
) -> String {
    let mut detail = String::new();
    if let Some(value) = event_type {
        let value = sanitize_wake_text(value);
        if !value.is_empty() {
            detail.push_str(&format!(" ({value})"));
        }
    }
    if let Some(value) = reason {
        let value = sanitize_wake_text(value);
        if !value.is_empty() {
            detail.push_str(&format!(": {value}"));
        }
    }

    match mode {
        WakeMode::Wake => format!(
            "Kairo event for agent {agent_id}{detail}. Run `kairo next --agent {agent_id}`, review the Partner Context Brief, act or stay quiet if healthy, and finish with `kairo run finish --agent {agent_id}`."
        ),
        WakeMode::Steer => format!(
            "Urgent update arrived for agent {agent_id}{detail}. Run `kairo inbox --agent {agent_id}` now to absorb it into your active run before continuing."
        ),
    }
}

fn sanitize_wake_text(value: &str) -> String {
    value
        .chars()
        .map(|character| {
            if matches!(character, '\r' | '\n') {
                ' '
            } else {
                character
            }
        })
        .collect::<String>()
        .trim()
        .chars()
        .take(MAX_WAKE_DETAIL_CHARS)
        .collect()
}

fn shell_single_quote(value: &str) -> String {
    let mut quoted = String::with_capacity(value.len() + 2);
    quoted.push('\'');
    for character in value.chars() {
        if character == '\'' {
            quoted.push_str("'\\''");
        } else {
            quoted.push(character);
        }
    }
    quoted.push('\'');
    quoted
}

fn is_valid_session_id(value: &str) -> bool {
    (1..=128).contains(&value.len())
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn is_valid_pane(value: &str) -> bool {
    (1..=64).contains(&value.len())
        && value.bytes().all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'%' | b'_' | b'.' | b':' | b'-')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[test]
    fn shell_single_quote_escapes_quotes_and_spaces() {
        assert_eq!(shell_single_quote("kairo"), "'kairo'");
        assert_eq!(shell_single_quote("a'b"), "'a'\\''b'");
        assert_eq!(shell_single_quote("/tmp/a b"), "'/tmp/a b'");
    }

    #[test]
    fn session_and_pane_validation_reject_unsafe_values() {
        assert!(is_valid_session_id("sess_1-abc"));
        assert!(!is_valid_session_id(""));
        assert!(!is_valid_session_id("sess 1"));
        assert!(!is_valid_session_id("sess/1"));

        assert!(is_valid_pane("%1"));
        assert!(is_valid_pane("%12:0.1"));
        assert!(!is_valid_pane(""));
        assert!(!is_valid_pane("pane 1"));
        assert!(!is_valid_pane("pane;rm"));
    }

    #[test]
    fn session_filter_requires_exactly_one_directory_match() {
        let dir = tempfile::tempdir().expect("tempdir");
        let other = tempfile::tempdir().expect("other tempdir");
        let current = std::fs::canonicalize(dir.path()).expect("canonical current");
        let other = std::fs::canonicalize(other.path()).expect("canonical other");

        let none = json!({"data": [
            {"id": "sess_1", "location": {"directory": other}},
        ]});
        assert_eq!(session_id_for_directory(&none, &current), None);

        let one = json!({"data": [
            {"id": "sess_1", "location": {"directory": current}},
        ]});
        assert_eq!(
            session_id_for_directory(&one, &current).as_deref(),
            Some("sess_1")
        );

        let two = json!({"data": [
            {"id": "sess_1", "location": {"directory": current}},
            {"id": "sess_2", "directory": current},
        ]});
        assert_eq!(session_id_for_directory(&two, &current), None);
    }

    #[test]
    fn inbox_dedup_requires_the_exact_agent_name() {
        let ops = wake_prompt("ops", None, None, WakeMode::Wake);
        assert!(inbox_invites_agent(&ops, "ops", WakeMode::Wake));
        assert!(!inbox_invites_agent(&ops, "ops-2", WakeMode::Wake));

        let ops_two = wake_prompt("ops-2", None, None, WakeMode::Wake);
        assert!(inbox_invites_agent(&ops_two, "ops-2", WakeMode::Wake));
        assert!(!inbox_invites_agent(&ops_two, "ops", WakeMode::Wake));

        let steer = wake_prompt("ops", None, None, WakeMode::Steer);
        assert!(steer.contains("kairo inbox --agent ops"));
        assert!(inbox_invites_agent(&steer, "ops", WakeMode::Steer));
        assert!(!inbox_invites_agent(&steer, "ops-2", WakeMode::Steer));
        assert!(!inbox_invites_agent(&steer, "ops", WakeMode::Wake));
    }

    #[test]
    fn opencode_payload_uses_steer_delivery() {
        let payload = opencode_payload("steer text", WakeMode::Steer);
        let value: Value = serde_json::from_str(&payload).expect("steer payload");
        assert_eq!(value["delivery"], json!("steer"));
        assert_eq!(value["text"], json!("steer text"));

        let payload = opencode_payload("wake text", WakeMode::Wake);
        let value: Value = serde_json::from_str(&payload).expect("wake payload");
        assert_eq!(value["delivery"], json!("queue"));
    }

    #[tokio::test]
    async fn detects_opencode_session_from_environment() {
        let _lock = ENV_LOCK.lock().await;
        let previous_session = env::var_os("OPENCODE_SESSION_ID");
        let previous_tmux = env::var_os("TMUX");
        let previous_pane = env::var_os("TMUX_PANE");

        env::set_var("OPENCODE_SESSION_ID", "sess_1");
        env::remove_var("TMUX");
        env::remove_var("TMUX_PANE");

        let detected = detect_host_wake_cmd("agent-a").expect("opencode wake");
        assert_eq!(detected.driver, "opencode");
        assert!(detected.wake_cmd.contains("--session 'sess_1'"));
        assert!(detected.wake_cmd.contains("--agent {{agent_id}}"));

        restore("OPENCODE_SESSION_ID", previous_session);
        restore("TMUX", previous_tmux);
        restore("TMUX_PANE", previous_pane);
    }

    #[tokio::test]
    async fn detects_tmux_pane_from_environment() {
        let _lock = ENV_LOCK.lock().await;
        let previous_session = env::var_os("OPENCODE_SESSION_ID");
        let previous_tmux = env::var_os("TMUX");
        let previous_pane = env::var_os("TMUX_PANE");
        let previous_path = env::var_os("PATH");
        let previous_home = env::var_os("HOME");
        let empty_home = tempfile::tempdir().expect("empty home");

        env::remove_var("OPENCODE_SESSION_ID");
        env::set_var("TMUX", "/tmp/tmux-1000/default,1,0");
        env::set_var("TMUX_PANE", "%1");
        env::set_var("PATH", "/usr/bin:/bin");
        env::set_var("HOME", empty_home.path());

        let detected = detect_host_wake_cmd("agent-a").expect("tmux wake");
        assert_eq!(detected.driver, "tmux");
        assert!(detected.wake_cmd.contains("--pane '%1'"));
        assert!(detected.wake_cmd.contains("--agent {{agent_id}}"));

        restore("OPENCODE_SESSION_ID", previous_session);
        restore("TMUX", previous_tmux);
        restore("TMUX_PANE", previous_pane);
        restore("PATH", previous_path);
        restore("HOME", previous_home);
    }

    fn restore(key: &str, value: Option<std::ffi::OsString>) {
        match value {
            Some(value) => env::set_var(key, value),
            None => env::remove_var(key),
        }
    }
}
