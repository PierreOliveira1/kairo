//! Secure executor for external tools: no shell, `env_clear`, and secrets
//! injected only from the Kairo vault.

use std::env;
use std::path::Path;
use std::process::Stdio;
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use kairo_core::{is_generic_interpreter, new_event_id, KairoPaths, ToolConfig};
use kairo_sandbox::{configure_process_group, wait_child_killing_group};
use kairo_vault::Vault;
use tokio::process::Command;

/// Absolute cap on the text returned by a tool, before JSON escaping.
const MAX_TOOL_OUTPUT_BYTES: usize = 64 * 1024;
const TRUNCATED_HEAD_PERCENT: usize = 60;
const TRUNCATED_TAIL_PERCENT: usize = 30;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolExecResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub duration_ms: u64,
    pub timed_out: bool,
}

/// Blocks vault secrets from reaching a generic interpreter, even when the
/// configured `real_bin` is a symlink to it.
pub fn ensure_tool_secrets_allowed(tool_cfg: &ToolConfig) -> anyhow::Result<()> {
    if tool_cfg.env_from_vault.is_empty() || tool_cfg.allow_interpreter {
        return Ok(());
    }

    let canonical =
        std::fs::canonicalize(&tool_cfg.real_bin).context("canonicalize tool real_bin")?;
    if is_generic_interpreter(&tool_cfg.real_bin) || is_generic_interpreter(&canonical) {
        bail!("secrets blocked in generic interpreter");
    }

    Ok(())
}

/// Runs the tool's real binary directly, without a shell.
///
/// The environment is cleared and contains only `PATH`, `HOME`, and (when
/// present in the daemon) `LANG`; each declared secret is read from the vault
/// and injected into the child.
pub async fn execute_real_tool(
    tool_cfg: &ToolConfig,
    argv: &[String],
    working_dir: &Path,
    vault: Option<&Vault>,
    timeout_secs: u64,
) -> anyhow::Result<ToolExecResult> {
    ensure_tool_secrets_allowed(tool_cfg)?;

    let mut cmd = Command::new(&tool_cfg.real_bin);
    cmd.args(argv)
        .current_dir(working_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .env("HOME", working_dir);
    configure_process_group(&mut cmd);

    if let Some(lang) = env::var_os("LANG") {
        cmd.env("LANG", lang);
    }

    if !tool_cfg.env_from_vault.is_empty() {
        let vault = vault.context("secret vault unavailable for the tool")?;
        for secret_key in &tool_cfg.env_from_vault {
            let value = vault
                .get(secret_key)
                .with_context(|| format!("secret '{secret_key}' missing from the tool vault"))?;
            cmd.env(secret_key, value);
        }
    }

    let started = Instant::now();
    let child = cmd
        .spawn()
        .with_context(|| format!("failed to start tool '{}'", tool_cfg.real_bin.display()))?;

    let timeout = Duration::from_secs(timeout_secs.max(1));
    let output = wait_child_killing_group(child, timeout)
        .await
        .context("failed to wait for tool")?;

    if output.timed_out {
        return Ok(ToolExecResult {
            exit_code: 124,
            stdout: String::new(),
            stderr: "tool timeout".to_string(),
            duration_ms: elapsed_ms(started),
            timed_out: true,
        });
    }

    Ok(ToolExecResult {
        exit_code: output.exit_code.unwrap_or(-1),
        stdout: String::from_utf8_lossy(&output.stdout).into_owned(),
        stderr: String::from_utf8_lossy(&output.stderr).into_owned(),
        duration_ms: elapsed_ms(started),
        timed_out: false,
    })
}

/// Opens the vault only when the tool actually declares secrets.
pub fn open_vault_if_needed(
    paths: &KairoPaths,
    required_secrets: &[String],
) -> anyhow::Result<Option<Vault>> {
    if required_secrets.is_empty() {
        return Ok(None);
    }

    let passphrase = kairo_vault::resolve_passphrase().context("resolve Kairo vault passphrase")?;
    let vault =
        Vault::open(&paths.vault_file(), passphrase.as_str()).context("open Kairo secret vault")?;
    Ok(Some(vault))
}

/// Truncates long output while preserving the head and tail, and writes the
/// full text to a spillover file.
///
/// Returns the text (possibly truncated) and `true` when it was cut. The
/// effective cap is `max_bytes`, limited to 64 KiB to keep the IPC response
/// far below [`kairo_ipc::MAX_IPC_LINE_BYTES`] even after JSON escaping.
/// Spillover write failures never abort the execution: the text stays
/// truncated and the marker reports the failure.
pub fn truncate_tool_output(
    raw: &str,
    max_bytes: usize,
    spillover_dir: &Path,
    label: &str,
) -> (String, bool) {
    let limit = max_bytes.min(MAX_TOOL_OUTPUT_BYTES);
    if raw.len() <= limit {
        return (raw.to_string(), false);
    }

    let head_budget = limit * TRUNCATED_HEAD_PERCENT / 100;
    let tail_budget = limit * TRUNCATED_TAIL_PERCENT / 100;

    let head_end = floor_char_boundary(raw, head_budget);
    let tail_start = ceil_char_boundary(raw, raw.len().saturating_sub(tail_budget));
    let head = &raw[..head_end];
    let tail = &raw[tail_start..];

    let marker = match write_spillover(spillover_dir, label, raw) {
        Ok(path) => format!(
            "\n... [truncated {} bytes; full output saved to {}] ...\n",
            raw.len(),
            path.display()
        ),
        Err(error) => format!(
            "\n... [truncated {} bytes; spillover failed: {error}] ...\n",
            raw.len()
        ),
    };

    (format!("{head}{marker}{tail}"), true)
}

fn floor_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_char_boundary(text: &str, mut index: usize) -> usize {
    index = index.min(text.len());
    while index < text.len() && !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

fn write_spillover(dir: &Path, label: &str, raw: &str) -> std::io::Result<std::path::PathBuf> {
    use std::io::Write;

    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }

    let path = dir.join(format!(
        "{}-{}.log",
        sanitize_label(label),
        spillover_ulid()
    ));

    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }

    let mut file = options.open(&path)?;
    file.write_all(raw.as_bytes())?;
    Ok(path)
}

fn sanitize_label(label: &str) -> String {
    let sanitized: String = label
        .chars()
        .filter(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '-' | '_' | '.')
        })
        .take(32)
        .collect();
    if sanitized.is_empty() {
        "output".to_string()
    } else {
        sanitized
    }
}

fn spillover_ulid() -> String {
    let event_id = new_event_id();
    event_id
        .strip_prefix("evt_")
        .unwrap_or(&event_id)
        .to_string()
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    struct PassphraseGuard;

    impl Drop for PassphraseGuard {
        fn drop(&mut self) {
            env::remove_var("KAIRO_VAULT_PASSPHRASE");
        }
    }

    fn write_script(dir: &Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        fs::write(&path, body).expect("write script");
        let mut permissions = fs::metadata(&path).expect("script metadata").permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(&path, permissions).expect("chmod script");
        path
    }

    fn tool(real_bin: PathBuf, secrets: &[&str]) -> ToolConfig {
        ToolConfig {
            real_bin,
            env_from_vault: secrets.iter().map(|key| (*key).to_string()).collect(),
            allow_interpreter: false,
        }
    }

    #[tokio::test]
    async fn executes_with_only_the_vault_secret_and_secure_base_env() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(
            dir.path(),
            "tool.sh",
            "#!/bin/sh\nprintf 'path=%s\\nhome=%s\\nsecret=%s\\nargs=%s\\n' \"$PATH\" \"$HOME\" \"${MY_SECRET:-}\" \"$*\"\nexit 3\n",
        );
        let vault_path = dir.path().join("vault.enc");
        let mut vault = Vault::init(&vault_path, "test-passphrase").expect("init vault");
        vault
            .set("MY_SECRET", "super-secret-42")
            .expect("store secret");

        let result = execute_real_tool(
            &tool(script, &["MY_SECRET"]),
            &["read".to_string(), "item1".to_string()],
            dir.path(),
            Some(&vault),
            5,
        )
        .await
        .expect("run tool");

        assert!(!result.timed_out);
        assert_eq!(result.exit_code, 3);
        assert!(
            result.stdout.contains("path=/usr/bin:/bin"),
            "{}",
            result.stdout
        );
        assert!(
            result
                .stdout
                .contains(&format!("home={}", dir.path().display())),
            "{}",
            result.stdout
        );
        assert!(result.stdout.contains("secret=super-secret-42"));
        assert!(result.stdout.contains("args=read item1"));
    }

    #[tokio::test]
    async fn fails_closed_without_vault_or_without_the_secret() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(dir.path(), "tool.sh", "#!/bin/sh\nexit 0\n");

        let error = execute_real_tool(
            &tool(script.clone(), &["MY_SECRET"]),
            &[],
            dir.path(),
            None,
            5,
        )
        .await
        .expect_err("missing vault must fail");
        assert!(error.to_string().contains("vault"));

        let vault_path = dir.path().join("vault.enc");
        let mut vault = Vault::init(&vault_path, "test-passphrase").expect("init vault");
        vault.set("OTHER", "x").expect("store another secret");

        let error = execute_real_tool(
            &tool(script, &["MY_SECRET"]),
            &[],
            dir.path(),
            Some(&vault),
            5,
        )
        .await
        .expect_err("missing secret must fail");
        assert!(error.to_string().contains("MY_SECRET"));
    }

    #[tokio::test]
    async fn blocks_vault_secrets_in_generic_interpreters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let error = execute_real_tool(
            &tool(PathBuf::from("/bin/sh"), &["MY_SECRET"]),
            &[],
            dir.path(),
            None,
            5,
        )
        .await
        .expect_err("generic interpreter must fail");

        assert!(error
            .to_string()
            .contains("secrets blocked in generic interpreter"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn blocks_vault_secrets_in_symlinks_to_generic_interpreters() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().expect("tempdir");
        let disguised = dir.path().join("mytool");
        symlink("/bin/sh", &disguised).expect("create symlink to /bin/sh");

        let error = execute_real_tool(&tool(disguised, &["MY_SECRET"]), &[], dir.path(), None, 5)
            .await
            .expect_err("symlink to interpreter must fail");

        assert!(error
            .to_string()
            .contains("secrets blocked in generic interpreter"));
    }

    #[tokio::test]
    async fn timeout_returns_exit_code_124() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(dir.path(), "slow.sh", "#!/bin/sh\nsleep 2\n");

        let result = execute_real_tool(&tool(script, &[]), &[], dir.path(), None, 1)
            .await
            .expect("timeout is not an execution error");

        assert!(result.timed_out);
        assert_eq!(result.exit_code, 124);
        assert_eq!(result.stderr, "tool timeout");
        assert!(result.duration_ms >= 1_000);
    }

    #[tokio::test]
    async fn opens_the_vault_only_when_secrets_are_required() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        fs::create_dir_all(paths.home()).expect("create home");

        assert!(open_vault_if_needed(&paths, &[])
            .expect("no secrets")
            .is_none());

        let _guard = ENV_LOCK.lock().expect("environment lock");
        let _passphrase_guard = PassphraseGuard;
        env::set_var("KAIRO_VAULT_PASSPHRASE", "test-passphrase");
        Vault::init(&paths.vault_file(), "test-passphrase").expect("init vault");

        let opened = open_vault_if_needed(&paths, &["MY_SECRET".to_string()])
            .expect("open vault with secrets")
            .expect("vault opened");
        assert!(opened.list_keys().is_empty());
    }

    fn spillover_files(dir: &Path) -> Vec<PathBuf> {
        fs::read_dir(dir)
            .map(|entries| {
                entries
                    .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                    .collect()
            })
            .unwrap_or_default()
    }

    #[test]
    fn short_output_is_returned_untouched_without_spillover() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spillover = dir.path().join(".kairo-output");
        let raw = "short output\nwith two lines";

        let (output, truncated) = truncate_tool_output(raw, 4096, &spillover, "stdout");

        assert_eq!(output, raw);
        assert!(!truncated);
        assert!(
            !spillover.exists(),
            "nothing should be written below the limit"
        );
    }

    #[test]
    fn long_output_keeps_head_and_tail_and_spills_the_full_text() {
        let dir = tempfile::tempdir().expect("tempdir");
        let spillover = dir.path().join(".kairo-output");
        let mut raw = String::from("OUTPUT-START\n");
        raw.push_str(&"m".repeat(10 * 1024));
        raw.push_str("\nOUTPUT-END");

        let (output, truncated) = truncate_tool_output(&raw, 4096, &spillover, "stdout");

        assert!(truncated);
        assert!(output.starts_with("OUTPUT-START"));
        assert!(output.ends_with("OUTPUT-END"));
        assert!(output.contains(&format!(
            "... [truncated {} bytes; full output saved to ",
            raw.len()
        )));
        assert!(output.len() < raw.len());

        let files = spillover_files(&spillover);
        assert_eq!(files.len(), 1, "one file per truncated output");
        let name = files[0]
            .file_name()
            .and_then(|name| name.to_str())
            .expect("spillover name");
        assert!(name.starts_with("stdout-"), "name: {name}");
        assert!(name.ends_with(".log"), "name: {name}");
        assert_eq!(fs::read_to_string(&files[0]).expect("read spillover"), raw);
        assert!(
            output.contains(&format!("full output saved to {}", files[0].display())),
            "the marker must point to the file: {output}"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let dir_mode = fs::metadata(&spillover)
                .expect("directory metadata")
                .permissions()
                .mode()
                & 0o777;
            let file_mode = fs::metadata(&files[0])
                .expect("file metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(dir_mode, 0o700);
            assert_eq!(file_mode, 0o600);
        }
    }

    #[test]
    fn truncation_respects_multibyte_utf8_boundaries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let raw = "€".repeat(4_000); // 12 KiB in UTF-8

        let (output, truncated) =
            truncate_tool_output(&raw, 4096, &dir.path().join(".kairo-output"), "stderr");

        assert!(truncated);
        assert!(output.starts_with('€'));
        assert!(output.ends_with('€'));
        assert!(!output.contains('\u{FFFD}'));
        assert!(std::str::from_utf8(output.as_bytes()).is_ok());
    }

    #[test]
    fn control_characters_stay_below_the_ipc_line_limit_after_json_escape() {
        use kairo_ipc::MAX_IPC_LINE_BYTES;

        let dir = tempfile::tempdir().expect("tempdir");
        let raw = "\u{0}".repeat(10 * 1024);

        let (output, truncated) =
            truncate_tool_output(&raw, 4096, &dir.path().join(".kairo-output"), "stdout");

        assert!(truncated);
        assert!(output.contains("truncated"));
        let escaped = serde_json::to_string(&output).expect("serialize truncated output");
        assert!(
            escaped.len() < MAX_IPC_LINE_BYTES,
            "escaped response has {} bytes",
            escaped.len()
        );
    }

    #[test]
    fn spillover_failure_still_truncates_without_panicking() {
        let dir = tempfile::tempdir().expect("tempdir");
        let blocked = dir.path().join("file-in-place-of-directory");
        fs::write(&blocked, "x").expect("create file");
        let raw = "z".repeat(8 * 1024);

        let (output, truncated) = truncate_tool_output(&raw, 4096, &blocked.join("sub"), "stdout");

        assert!(truncated);
        assert!(output.contains("truncated 8192 bytes"));
        assert!(output.contains("spillover failed"));
        assert!(output.len() < raw.len());
    }
}
