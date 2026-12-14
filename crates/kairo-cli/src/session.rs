use std::env;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{EventRecord, KairoPaths};
use serde_json::json;
use tokio::io::AsyncWriteExt;
use tokio::process::Command;

use crate::process::{configure_process_group, wait_child_killing_group, KillProcessGroupOnDrop};

pub const WAKE_TIMEOUT_SECS: u64 = 15;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WakeMode {
    Wake,
    Steer,
}

impl WakeMode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Wake => "wake",
            Self::Steer => "steer",
        }
    }
}

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn save_session_token(paths: &KairoPaths, agent_id: &str, token: &str) -> anyhow::Result<()> {
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id '{agent_id}'");
    }
    if token.is_empty() {
        bail!("session token cannot be empty");
    }

    let sessions_dir = paths.sessions_dir();
    create_private_dir(&sessions_dir)?;

    #[cfg(unix)]
    match fs::symlink_metadata(paths.session_token_file(agent_id)) {
        Ok(metadata) if metadata.file_type().is_symlink() => {
            bail!("refusing to overwrite a symlinked session token");
        }
        Ok(_) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error).context("inspect session token destination"),
    }

    let temp_path = temp_token_path(&sessions_dir, agent_id);
    let write_result = write_private_file(&temp_path, token.as_bytes());
    if let Err(error) = write_result {
        let _ = fs::remove_file(&temp_path);
        return Err(error);
    }

    if let Err(error) = fs::rename(&temp_path, paths.session_token_file(agent_id)) {
        let _ = fs::remove_file(&temp_path);
        return Err(error).context("publish session token");
    }

    Ok(())
}

pub fn load_session_token(paths: &KairoPaths, agent_id: &str) -> anyhow::Result<String> {
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id '{agent_id}'");
    }

    let path = paths.session_token_file(agent_id);
    let metadata = fs::symlink_metadata(&path)
        .with_context(|| format!("read session token metadata {}", path.display()))?;
    let file_type = metadata.file_type();

    if file_type.is_symlink() || !file_type.is_file() {
        bail!("session token must be a regular file");
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::{MetadataExt, PermissionsExt};

        let sessions_dir = paths.sessions_dir();
        let sessions_metadata = fs::symlink_metadata(&sessions_dir)
            .with_context(|| format!("read sessions metadata {}", sessions_dir.display()))?;
        if metadata.uid() != sessions_metadata.uid() {
            bail!("session token must be owned by the current user");
        }
        if metadata.permissions().mode() & 0o077 != 0 {
            bail!("session token permissions must be 0600");
        }
    }

    let token = fs::read_to_string(&path)
        .with_context(|| format!("read session token {}", path.display()))?;
    let token = token.trim();
    if token.is_empty() {
        bail!("session token is empty");
    }
    Ok(token.to_string())
}

pub fn remove_session_token(paths: &KairoPaths, agent_id: &str) {
    if !is_valid_agent_id(agent_id) {
        return;
    }
    let path = paths.session_token_file(agent_id);
    match fs::remove_file(&path) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%error, path = %path.display(), "failed to remove session token");
        }
    }
}

pub async fn dispatch_wake_cmd(
    wake_cmd: &str,
    agent_id: &str,
    event: &EventRecord,
    pending_count: u64,
    paths: &KairoPaths,
) {
    dispatch_wake_cmd_with_mode(
        wake_cmd,
        agent_id,
        event,
        pending_count,
        paths,
        WakeMode::Wake,
    )
    .await;
}

pub async fn dispatch_wake_cmd_with_mode(
    wake_cmd: &str,
    agent_id: &str,
    event: &EventRecord,
    pending_count: u64,
    paths: &KairoPaths,
    mode: WakeMode,
) {
    if !is_valid_agent_id(agent_id) {
        tracing::warn!(agent_id, "wake command skipped for invalid agent id");
        return;
    }

    let command_line = wake_cmd.replace("{{agent_id}}", agent_id);
    let body = match serde_json::to_vec(&json!({
        "event": "wake",
        "mode": mode.as_str(),
        "agent_id": agent_id,
        "event_id": event.id,
        "event_type": event.event_type,
        "entity_id": event.entity_id,
        "pending_count": pending_count,
    })) {
        Ok(body) => body,
        Err(error) => {
            tracing::warn!(%error, agent_id, "failed to serialize wake payload");
            return;
        }
    };

    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(&command_line)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear();

    for key in ["PATH", "HOME", "LANG"] {
        if let Some(value) = env::var_os(key) {
            command.env(key, value);
        }
    }

    command
        .env("KAIRO_AGENT_ID", agent_id)
        .env("KAIRO_WAKE_MODE", mode.as_str())
        .env("KAIRO_EVENT_ID", &event.id)
        .env("KAIRO_EVENT_TYPE", &event.event_type)
        .env("KAIRO_ENTITY_ID", event.entity_id.as_deref().unwrap_or(""))
        .env("KAIRO_PENDING_COUNT", pending_count.to_string())
        .env("KAIRO_HOME", paths.home())
        .env("KAIRO_SOCKET", paths.socket_file());
    configure_process_group(&mut command);

    let mut child = match command.spawn() {
        Ok(child) => child,
        Err(error) => {
            tracing::warn!(%error, agent_id, "failed to start wake command");
            return;
        }
    };
    let mut outer_guard = KillProcessGroupOnDrop::new(child.id());
    let stdin = child.stdin.take();

    let exchange = async move {
        if let Some(mut stdin) = stdin {
            stdin.write_all(&body).await?;
            let _ = stdin.shutdown().await;
        }
        wait_child_killing_group(child, Duration::from_secs(WAKE_TIMEOUT_SECS)).await
    };

    let output = match tokio::time::timeout(Duration::from_secs(WAKE_TIMEOUT_SECS), exchange).await
    {
        Ok(Ok(output)) => {
            outer_guard.disarm();
            output
        }
        Ok(Err(error)) => {
            tracing::warn!(%error, agent_id, "wake command failed");
            return;
        }
        Err(_) => {
            tracing::warn!(agent_id, "wake command timed out");
            return;
        }
    };

    if output.timed_out {
        tracing::warn!(agent_id, "wake command timed out");
        return;
    }

    if output.exit_code != Some(0) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        tracing::warn!(
            agent_id,
            event_id = %event.id,
            exit_code = ?output.exit_code,
            stderr = %stderr.trim(),
            "wake command exited with a non-zero status"
        );
    }
}

fn temp_token_path(sessions_dir: &Path, agent_id: &str) -> PathBuf {
    let counter = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    sessions_dir.join(format!(".{agent_id}.{}.{counter}.tmp", std::process::id()))
}

fn write_private_file(path: &Path, contents: &[u8]) -> anyhow::Result<()> {
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    let mut file = options
        .open(path)
        .with_context(|| format!("create session token {}", path.display()))?;
    file.write_all(contents)
        .with_context(|| format!("write session token {}", path.display()))?;
    file.sync_all()
        .with_context(|| format!("sync session token {}", path.display()))?;
    Ok(())
}

#[cfg(unix)]
fn create_private_dir(path: &Path) -> anyhow::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    fs::create_dir_all(path).with_context(|| format!("create sessions dir {}", path.display()))?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))
        .with_context(|| format!("restrict sessions dir {}", path.display()))?;
    Ok(())
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> anyhow::Result<()> {
    fs::create_dir_all(path).with_context(|| format!("create sessions dir {}", path.display()))?;
    Ok(())
}

fn is_valid_agent_id(agent_id: &str) -> bool {
    (1..=64).contains(&agent_id.len())
        && agent_id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use kairo_core::EventStatus;

    fn event() -> EventRecord {
        EventRecord {
            id: "evt_1".to_string(),
            agent_id: "agent-a".to_string(),
            event_type: "message".to_string(),
            entity_id: Some("lead:1".to_string()),
            dedup_key: None,
            payload_json: "{}".to_string(),
            priority: 50,
            status: EventStatus::Pending,
            wakeup_depth: 0,
            available_at: 0,
            created_at: 0,
        }
    }

    #[test]
    fn session_token_round_trips_and_is_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));

        assert!(load_session_token(&paths, "agent-a").is_err());
        save_session_token(&paths, "agent-a", "rt_token").expect("save token");
        assert_eq!(
            load_session_token(&paths, "agent-a").expect("load token"),
            "rt_token"
        );

        remove_session_token(&paths, "agent-a");
        assert!(load_session_token(&paths, "agent-a").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn session_token_file_is_private() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        save_session_token(&paths, "agent-a", "rt_token").expect("save token");

        let dir_mode = fs::metadata(paths.sessions_dir())
            .expect("sessions metadata")
            .permissions()
            .mode()
            & 0o777;
        let file_mode = fs::metadata(paths.session_token_file("agent-a"))
            .expect("token metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(file_mode, 0o600);
    }

    #[test]
    fn invalid_agent_ids_are_rejected() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));

        for agent_id in ["", "../escape", "a/b", "a b", "a".repeat(65).as_str()] {
            assert!(save_session_token(&paths, agent_id, "rt_token").is_err());
            assert!(load_session_token(&paths, agent_id).is_err());
        }
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wake_cmd_receives_metadata_through_env_and_stdin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        let output = dir.path().join("wake.json");
        let wake_cmd = format!(
            "printf '%s|%s|%s|%s|%s|%s|%s|%s' \"$KAIRO_AGENT_ID\" \"$KAIRO_EVENT_ID\" \"$KAIRO_EVENT_TYPE\" \"$KAIRO_ENTITY_ID\" \"$KAIRO_PENDING_COUNT\" \"$KAIRO_HOME\" \"$KAIRO_SOCKET\" '{{{{agent_id}}}}' > '{}'; cat >> '{}'",
            output.display(),
            output.display()
        );

        dispatch_wake_cmd(&wake_cmd, "agent-a", &event(), 3, &paths).await;

        let captured = fs::read_to_string(&output).expect("read wake output");
        assert!(captured.starts_with("agent-a|evt_1|message|lead:1|3|"));
        assert!(captured.contains("agent-a"));
        assert!(captured.contains("\"event\":\"wake\""));
        assert!(captured.contains("\"pending_count\":3"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn steer_wake_cmd_receives_mode_through_env_and_stdin() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        let output = dir.path().join("steer.json");
        let wake_cmd = format!(
            "printf '%s' \"$KAIRO_WAKE_MODE\" > '{}'; cat >> '{}'",
            output.display(),
            output.display()
        );

        dispatch_wake_cmd_with_mode(&wake_cmd, "agent-a", &event(), 1, &paths, WakeMode::Steer)
            .await;

        let captured = fs::read_to_string(&output).expect("read steer output");
        assert!(captured.starts_with("steer"));
        assert!(captured.contains("\"mode\":\"steer\""));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn wake_cmd_does_not_interpolate_untrusted_event_fields() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        let marker = dir.path().join("pwned");
        let mut event = event();
        event.event_type = format!("$(touch {})", marker.display());

        dispatch_wake_cmd("true", "agent-a", &event, 1, &paths).await;

        assert!(!marker.exists());
    }
}
