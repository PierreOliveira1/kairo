#![cfg(unix)]

use clap::Parser;
use kairo_cli::cli::Cli;
use kairo_cli::daemon::Daemon;
use kairo_cli::init::init_home;
use kairo_cli::run_cli;
use kairo_core::{
    compute_approval_hash, now_epoch_ms, ApprovalStatus, KairoPaths, NewEvent, RiskLevel, RunStatus,
};
use kairo_db::{DbHandle, NewApproval};
use kairo_vault::Vault;
use rusqlite::{params, Connection};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use tempfile::TempDir;

const PASSPHRASE: &str = "e2e-passphrase-f3";
const RESULT_LINE: &str = r#"{"type":"result","usage":{"input_tokens":1,"cache_read_input_tokens":0,"output_tokens":1},"total_cost_usd":0.0}"#;

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = ENV_LOCK.lock().await;
    env::remove_var("KAIRO_RUN_TOKEN");
    guard
}

struct EnvGuard {
    key: &'static str,
}

impl EnvGuard {
    fn set(key: &'static str, value: impl AsRef<std::ffi::OsStr>) -> Self {
        env::set_var(key, value);
        Self { key }
    }
}

impl Drop for EnvGuard {
    fn drop(&mut self) {
        env::remove_var(self.key);
    }
}

// Keep the home path short: macOS limits the Unix socket path length.
fn short_tempdir() -> TempDir {
    tempfile::Builder::new()
        .prefix("ks3")
        .tempdir_in("/tmp")
        .expect("short tempdir in /tmp")
}

fn kairo_paths(dir: &TempDir) -> KairoPaths {
    KairoPaths::from_home(dir.path().join("h"))
}

// Runner-written files stay in the agent workspace so Landlock allows them.
fn runner_artifacts_dir(paths: &KairoPaths) -> PathBuf {
    let dir = paths.workspaces_dir().join("example");
    fs::create_dir_all(&dir).expect("create runner artifacts workspace");
    dir
}

async fn init_home_for_test(dir: &TempDir) -> KairoPaths {
    let paths = kairo_paths(dir);
    init_home(&paths).await.expect("initialize home");
    paths
}

fn write_daemon_config(paths: &KairoPaths) {
    fs::write(
        paths.config_file(),
        "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 1\nmax_concurrent_runs = 2\nlog_format = \"pretty\"\n",
    )
    .expect("write config.toml");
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

fn write_runners_config(paths: &KairoPaths, script: &Path) {
    fs::write(
        paths.runners_file(),
        format!(
            "[runners.mock]\nkind = \"cli\"\ncommand = \"{}\"\nargs = []\nusage_parser = \"claude_stream_json\"\nenv_passthrough = []\n",
            script.display()
        ),
    )
    .expect("write runners.toml");
}

fn write_agent_config(paths: &KairoPaths, tool_script: &Path, hook: Option<&Path>) {
    let hooks = hook.map_or_else(String::new, |hook| {
        format!(
            "[hooks]\non_approval_needed = \"cat > '{}'\"\n",
            hook.display()
        )
    });

    fs::write(
        paths.agents_dir().join("example").join("agent.toml"),
        format!(
            r#"[agent]
id = "example"
mode = "supervised"
workspace = "workspaces/example"
skills = []

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 15

[runner]
default = "mock"
max_turns = 10

[tools.my-tool]
real_bin = "{}"
env_from_vault = ["MY_API_SECRET"]

[[policy]]
cmd = "my-tool read *"
effect = "allow"
read_only = true

[[policy]]
cmd = "my-tool send *"
effect = "ask"

[[policy]]
cmd = "my-tool ping *"
effect = "allow"
rate_limit = "2/hour"

[[policy]]
cmd = "my-tool *"
effect = "deny"

{hooks}"#,
            tool_script.display(),
        ),
    )
    .expect("write agent.toml");
}

fn tool_script_body(calls: &Path) -> String {
    format!(
        "#!/bin/sh\nprintf '%s\\n' \"$*\" >> '{}'\nprintf 'SECRET=%s ARGS=%s\\n' \"${{MY_API_SECRET:-}}\" \"$*\"\n",
        calls.display()
    )
}

fn runner_body(log: &Path) -> String {
    format!(
        r#"#!/bin/sh
LOG='{log}'
printf 'runner_secret=%s\n' "${{MY_API_SECRET:-empty}}" >> "$LOG"
OUT=$(my-tool read item1 2>&1); CODE=$?
printf 'read_code=%s\nread_out=%s\n' "$CODE" "$OUT" >> "$LOG"
OUT=$(my-tool delete item1 2>&1); CODE=$?
printf 'delete_code=%s\ndelete_out=%s\n' "$CODE" "$OUT" >> "$LOG"
printf '%s\n' '{result}'
"#,
        log = log.display(),
        result = RESULT_LINE,
    )
}

fn send_runner_body(log: &Path) -> String {
    format!(
        r#"#!/bin/sh
LOG='{log}'
OUT=$(my-tool send hi 2>&1); CODE=$?
printf 'send_code=%s\nsend_out=%s\n' "$CODE" "$OUT" >> "$LOG"
printf '%s\n' '{result}'
"#,
        log = log.display(),
        result = RESULT_LINE,
    )
}

fn rate_limit_runner_body(log: &Path) -> String {
    format!(
        r#"#!/bin/sh
LOG='{log}'
OUT=$(my-tool ping 1 2>&1); CODE=$?
printf 'ping1_code=%s\nping1_out=%s\n' "$CODE" "$OUT" >> "$LOG"
OUT=$(my-tool ping 2 2>&1); CODE=$?
printf 'ping2_code=%s\nping2_out=%s\n' "$CODE" "$OUT" >> "$LOG"
OUT=$(my-tool ping 3 2>&1); CODE=$?
printf 'ping3_code=%s\nping3_out=%s\n' "$CODE" "$OUT" >> "$LOG"
printf '%s\n' '{result}'
"#,
        log = log.display(),
        result = RESULT_LINE,
    )
}

fn admin_probe_runner_body(log: &Path) -> String {
    format!(
        r#"#!/bin/sh
LOG='{log}'
OUT=$(kairo approvals approve apr_test 2>&1); CODE=$?
printf 'approve_code=%s\napprove_out=%s\n' "$CODE" "$OUT" >> "$LOG"
OUT=$(kairo vault list 2>&1); CODE=$?
printf 'vault_code=%s\nvault_out=%s\n' "$CODE" "$OUT" >> "$LOG"
printf '%s\n' '{result}'
"#,
        log = log.display(),
        result = RESULT_LINE,
    )
}

fn create_vault(paths: &KairoPaths) {
    let mut vault = Vault::init(&paths.vault_file(), PASSPHRASE).expect("initialize vault");
    vault
        .set("MY_API_SECRET", "super-secret-42")
        .expect("store secret");
}

fn vault_key_guard(dir: &Path) -> EnvGuard {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("vault.key");
    fs::write(&path, format!("{PASSPHRASE}\n")).expect("write key file");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("chmod key file");
    EnvGuard::set("KAIRO_VAULT_KEY_FILE", &path)
}

async fn emit_event(db: &DbHandle, dedup: &str) {
    let result = db
        .emit_event(NewEvent {
            agent_id: "example".to_string(),
            event_type: "message".to_string(),
            entity_id: Some("lead:1".to_string()),
            dedup_key: Some(dedup.to_string()),
            payload_json: r#"{"text":"hi"}"#.to_string(),
            priority: 50,
            wakeup_depth: 0,
            available_at: now_epoch_ms(),
        })
        .await
        .expect("emit event");

    assert!(!matches!(result, kairo_db::EmitResult::Deduplicated));
}

async fn run_cli_args(paths: &KairoPaths, args: &[&str]) -> anyhow::Result<()> {
    let home = paths.home().to_str().expect("home is UTF-8");
    let mut argv = vec!["kairo", "--home", home];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("valid CLI");
    run_cli(cli).await.map(|_| ())
}

fn kairo_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_kairo"))
}

fn vault_set_with_stdin(paths: &KairoPaths, key: &str, secret: &str) -> std::process::Output {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let mut child = Command::new(kairo_bin())
        .arg("--home")
        .arg(paths.home())
        .arg("vault")
        .arg("set")
        .arg(key)
        .env_remove("KAIRO_RUN_TOKEN")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn kairo vault set");

    {
        let mut stdin = child.stdin.take().expect("vault set stdin");
        stdin
            .write_all(secret.as_bytes())
            .expect("write secret to stdin");
    }

    child.wait_with_output().expect("wait for kairo vault set")
}

fn read_text(path: &Path) -> String {
    fs::read_to_string(path).expect("read file")
}

fn read_text_or_default(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn approval_id_from(log: &str) -> String {
    let marker = "STATUS=APPROVAL_PENDING id=";
    let start = log.find(marker).expect("approval id in output") + marker.len();
    let rest = &log[start..];
    let end = rest.find(char::is_whitespace).unwrap_or(rest.len());
    rest[..end].to_string()
}

fn audit_decisions(paths: &KairoPaths, tool: &str) -> Vec<String> {
    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let mut statement = connection
        .prepare("SELECT decision FROM tool_audit WHERE tool_name = ?1 ORDER BY rowid")
        .expect("prepare audit query");
    let rows = statement
        .query_map(params![tool], |row| row.get::<_, String>(0))
        .expect("query audit");

    rows.map(|row| row.expect("audit decision")).collect()
}

#[tokio::test]
async fn allow_executes_with_vault_secret_while_agent_env_stays_clean_and_deny_blocks() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let calls = dir.path().join("tool-calls.log");
    let tool_script = write_script(dir.path(), "my-tool.sh", &tool_script_body(&calls));
    write_agent_config(&paths, &tool_script, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &runner_body(&log));
    write_runners_config(&paths, &runner);
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "allow-deny").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);

    let log_text = read_text(&log);
    assert!(
        log_text.contains("runner_secret=empty"),
        "the agent must not see the vault secret: {log_text}"
    );
    assert!(log_text.contains("read_code=0"), "log: {log_text}");
    assert!(
        log_text.contains("SECRET=super-secret-42 ARGS=read item1"),
        "log: {log_text}"
    );
    assert!(log_text.contains("delete_code=126"), "log: {log_text}");
    assert!(log_text.contains("STATUS=POLICY_DENIED"), "log: {log_text}");

    let calls_text = read_text_or_default(&calls);
    assert!(calls_text.contains("read item1"), "calls: {calls_text}");
    assert!(
        !calls_text.contains("delete item1"),
        "a denied command must not run: {calls_text}"
    );
    assert_eq!(
        audit_decisions(&paths, "my-tool"),
        vec!["allow".to_string(), "deny".to_string()]
    );

    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("list runs");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, RunStatus::Done);
    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("pending events"),
        0
    );
}

#[tokio::test]
async fn ask_creates_approval_dispatches_hook_and_approve_executes_once() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let hook_path = dir.path().join("hook.json");
    let calls = dir.path().join("tool-calls.log");
    let tool_script = write_script(dir.path(), "my-tool.sh", &tool_script_body(&calls));
    write_agent_config(&paths, &tool_script, Some(&hook_path));

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &send_runner_body(&log));
    write_runners_config(&paths, &runner);
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "ask-approve").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);

    let log_text = read_text(&log);
    assert!(log_text.contains("send_code=75"), "log: {log_text}");
    assert!(
        log_text.contains("STATUS=APPROVAL_PENDING id=apr_"),
        "log: {log_text}"
    );
    let approval_id = approval_id_from(&log_text);

    assert!(
        !read_text_or_default(&calls).contains("send hi"),
        "the tool must not run before approval"
    );

    let hook: serde_json::Value = serde_json::from_str(&read_text(&hook_path)).expect("hook JSON");
    assert_eq!(hook["event"], "on_approval_needed");
    assert_eq!(hook["payload"]["approval_id"], approval_id.as_str());
    assert_eq!(hook["payload"]["tool"], "my-tool");

    let pending = db
        .get_approval(approval_id.clone())
        .await
        .expect("fetch approval")
        .expect("approval exists");
    assert_eq!(pending.status, ApprovalStatus::Pending);
    assert_eq!(pending.payload_hash.len(), 64);

    run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect("approve and execute");

    let executed = db
        .get_approval(approval_id.clone())
        .await
        .expect("fetch executed approval")
        .expect("approval exists");
    assert_eq!(executed.status, ApprovalStatus::Executed);
    let result_json = executed.result_json.as_deref().expect("result_json");
    assert!(
        result_json.contains("SECRET=super-secret-42 ARGS=send hi"),
        "result_json: {result_json}"
    );
    assert!(read_text_or_default(&calls).contains("send hi"));

    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let (entity_id, dedup_key, payload_json): (Option<String>, String, String) = connection
        .query_row(
            "SELECT entity_id, dedup_key, payload_json FROM events WHERE event_type = 'approval_executed'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("approval_executed event");
    assert_eq!(entity_id.as_deref(), Some("lead:1"));
    assert_eq!(dedup_key, format!("apr_exec:{approval_id}"));
    assert!(payload_json.contains(&approval_id));
    assert!(payload_json.contains(r#""exit_code":0"#));
    drop(connection);

    run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect_err("second approval must fail");
    let still_executed = db
        .get_approval(approval_id)
        .await
        .expect("fetch approval after second attempt")
        .expect("approval exists");
    assert_eq!(still_executed.status, ApprovalStatus::Executed);
}

#[tokio::test]
async fn tampered_argv_json_fails_hash_validation_without_executing() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let calls = dir.path().join("tool-calls.log");
    let tool_script = write_script(dir.path(), "my-tool.sh", &tool_script_body(&calls));
    write_agent_config(&paths, &tool_script, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &send_runner_body(&log));
    write_runners_config(&paths, &runner);
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "tamper").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);

    let approval_id = approval_id_from(&read_text(&log));

    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let updated = connection
        .execute(
            "UPDATE approvals SET argv_json = ?2 WHERE id = ?1",
            params![approval_id, r#"["send","TAMPERED"]"#],
        )
        .expect("tamper with argv_json");
    assert_eq!(updated, 1);
    drop(connection);

    let error = run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect_err("tampered hash must refuse execution");
    let message = format!("{error:#}");
    assert!(message.contains("payload_hash"), "error: {message}");

    let approval = db
        .get_approval(approval_id)
        .await
        .expect("fetch approval")
        .expect("approval exists");
    assert_eq!(approval.status, ApprovalStatus::Rejected);
    assert!(approval
        .result_json
        .as_deref()
        .is_some_and(|json| json.contains("payload_hash")));

    let calls_text = read_text_or_default(&calls);
    assert!(
        !calls_text.contains("TAMPERED"),
        "the binary must not run: {calls_text}"
    );
    assert!(
        !calls_text.contains("send hi"),
        "the original execution must not happen either: {calls_text}"
    );
}

#[tokio::test]
async fn rate_limit_escalates_the_third_allow_to_ask_and_audits_rate_limited() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let calls = dir.path().join("tool-calls.log");
    let tool_script = write_script(dir.path(), "my-tool.sh", &tool_script_body(&calls));
    write_agent_config(&paths, &tool_script, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &rate_limit_runner_body(&log));
    write_runners_config(&paths, &runner);
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "rate-limit").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);

    let log_text = read_text(&log);
    assert!(log_text.contains("ping1_code=0"), "log: {log_text}");
    assert!(log_text.contains("ping2_code=0"), "log: {log_text}");
    assert!(log_text.contains("ping3_code=75"), "log: {log_text}");
    assert!(log_text.contains("rate limit"), "log: {log_text}");
    assert_eq!(
        audit_decisions(&paths, "my-tool"),
        vec![
            "allow".to_string(),
            "allow".to_string(),
            "rate_limited".to_string()
        ]
    );

    let calls_text = read_text_or_default(&calls);
    assert!(calls_text.contains("ping 1"));
    assert!(calls_text.contains("ping 2"));
    assert!(
        !calls_text.contains("ping 3"),
        "the third call stayed pending: {calls_text}"
    );

    let approvals = db
        .list_approvals(
            Some("example".to_string()),
            Some(ApprovalStatus::Pending),
            10,
        )
        .await
        .expect("list approvals");
    assert_eq!(approvals.len(), 1);
    assert_eq!(approvals[0].summary, "my-tool ping 3");
}

#[tokio::test]
async fn vault_cli_init_set_list_delete_round_trips() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = KairoPaths::from_home(dir.path().join("vault-home"));
    let _vault_env = vault_key_guard(dir.path());

    run_cli_args(&paths, &["vault", "init"])
        .await
        .expect("vault init");
    assert!(paths.vault_file().is_file());

    let output = vault_set_with_stdin(&paths, "MY_KEY", "secret-value");
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let home = paths.home().to_str().expect("home is UTF-8");
    let rejected = Cli::try_parse_from([
        "kairo", "--home", home, "vault", "set", "MY_KEY", "--value", "x",
    ]);
    assert!(rejected.is_err(), "--value must no longer exist");

    let vault = Vault::open(&paths.vault_file(), PASSPHRASE).expect("open vault");
    assert_eq!(vault.get("MY_KEY"), Some("secret-value"));
    drop(vault);

    run_cli_args(&paths, &["vault", "list"])
        .await
        .expect("vault list");
    run_cli_args(&paths, &["vault", "delete", "MY_KEY"])
        .await
        .expect("vault delete");

    let vault = Vault::open(&paths.vault_file(), PASSPHRASE).expect("reopen vault");
    assert!(vault.list_keys().is_empty());
}

#[tokio::test]
async fn approve_without_passphrase_keeps_approval_pending_then_executes() {
    let _lock = env_lock().await;
    env::remove_var("KAIRO_VAULT_PASSPHRASE");
    env::remove_var("KAIRO_VAULT_KEY_FILE");

    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let calls = dir.path().join("tool-calls.log");
    let tool_script = write_script(dir.path(), "my-tool.sh", &tool_script_body(&calls));
    write_agent_config(&paths, &tool_script, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &send_runner_body(&log));
    write_runners_config(&paths, &runner);
    create_vault(&paths);

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "pending-without-passphrase").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);
    let approval_id = approval_id_from(&read_text(&log));

    let error = run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect_err("approve without passphrase must fail");
    let message = format!("{error:#}");
    assert!(
        message.to_lowercase().contains("passphrase") || message.to_lowercase().contains("vault"),
        "error: {message}"
    );

    let pending = db
        .get_approval(approval_id.clone())
        .await
        .expect("fetch pending approval")
        .expect("approval exists");
    assert_eq!(pending.status, ApprovalStatus::Pending);
    assert_eq!(pending.result_json, None);
    assert!(!read_text_or_default(&calls).contains("send hi"));

    let _vault_env = vault_key_guard(dir.path());
    run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect("with passphrase it must approve");

    let executed = db
        .get_approval(approval_id)
        .await
        .expect("fetch executed approval")
        .expect("approval exists");
    assert_eq!(executed.status, ApprovalStatus::Executed);
    assert!(read_text_or_default(&calls).contains("send hi"));
}

#[tokio::test]
async fn admin_commands_are_blocked_inside_an_agent_run() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let tool_script = write_script(
        dir.path(),
        "my-tool.sh",
        &tool_script_body(&dir.path().join("unused-calls.log")),
    );
    write_agent_config(&paths, &tool_script, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(dir.path(), "runner.sh", &admin_probe_runner_body(&log));
    write_runners_config(&paths, &runner);

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    emit_event(&db, "admin-block").await;

    let daemon = Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin());
    assert_eq!(daemon.run_once().await.expect("pass"), 1);

    let log_text = read_text(&log);
    assert!(log_text.contains("approve_code=1"), "log: {log_text}");
    assert!(log_text.contains("vault_code=1"), "log: {log_text}");
}

#[tokio::test]
async fn approvals_cli_lists_shows_and_rejects() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");

    let approval_id = db
        .create_approval(NewApproval {
            agent_id: "example".to_string(),
            run_id: None,
            tool_name: "my-tool".to_string(),
            argv_json: r#"["send","hi"]"#.to_string(),
            payload_hash: "a".repeat(64),
            summary: "my-tool send hi".to_string(),
            risk_level: RiskLevel::Medium,
            expires_at: None,
        })
        .await
        .expect("create approval");

    run_cli_args(
        &paths,
        &[
            "approvals",
            "list",
            "--agent",
            "example",
            "--status",
            "pending",
        ],
    )
    .await
    .expect("approvals list");
    run_cli_args(&paths, &["approvals", "show", &approval_id])
        .await
        .expect("approvals show");
    run_cli_args(
        &paths,
        &[
            "approvals",
            "reject",
            &approval_id,
            "--reason",
            "out of scope",
        ],
    )
    .await
    .expect("approvals reject");

    let approval = db
        .get_approval(approval_id)
        .await
        .expect("fetch approval")
        .expect("approval exists");
    assert_eq!(approval.status, ApprovalStatus::Rejected);
    assert!(approval
        .result_json
        .as_deref()
        .is_some_and(|json| json.contains("out of scope")));
}

#[tokio::test]
async fn approve_truncates_ten_kib_and_spills_the_full_output_to_the_workspace() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;

    let tool_script = write_script(
        dir.path(),
        "big-tool.sh",
        "#!/bin/sh\ndd if=/dev/zero bs=1024 count=10 2>/dev/null | tr '\\000' 'A'\n",
    );
    fs::write(
        paths.agents_dir().join("example").join("agent.toml"),
        format!(
            r#"[agent]
id = "example"
mode = "autonomous"
workspace = "workspaces/example"
skills = []

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 15

[runner]
default = "mock"
max_turns = 10

[tools.my-tool]
real_bin = "{}"

[[policy]]
cmd = "my-tool big"
effect = "allow"
read_only = true
"#,
            tool_script.display()
        ),
    )
    .expect("write agent.toml");

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let argv_json = r#"["big"]"#;
    let approval_id = db
        .create_approval(NewApproval {
            agent_id: "example".to_string(),
            run_id: None,
            tool_name: "my-tool".to_string(),
            argv_json: argv_json.to_string(),
            payload_hash: compute_approval_hash("example", "my-tool", argv_json),
            summary: "my-tool big".to_string(),
            risk_level: RiskLevel::Low,
            expires_at: Some(now_epoch_ms() + 60_000),
        })
        .await
        .expect("create approval");

    run_cli_args(&paths, &["approvals", "approve", &approval_id])
        .await
        .expect("approve large output");

    let approval = db
        .get_approval(approval_id.clone())
        .await
        .expect("fetch executed approval")
        .expect("approval exists");
    assert_eq!(approval.status, ApprovalStatus::Executed);
    let result_json = approval.result_json.as_deref().expect("result_json");
    let result: serde_json::Value = serde_json::from_str(result_json).expect("result JSON");
    let stdout = result["stdout"].as_str().expect("truncated stdout");
    assert_eq!(result["exit_code"], 0);
    assert!(stdout.contains("... [truncated 10240 bytes; full output saved to "));
    assert!(stdout.len() < 10 * 1024);

    let spillover_marker = "... [truncated 10240 bytes; full output saved to ";
    let path_start = stdout.find(spillover_marker).expect("marker") + spillover_marker.len();
    let path_end = stdout[path_start..]
        .find(']')
        .map(|offset| path_start + offset)
        .expect("end of marker");
    let spillover_path = PathBuf::from(&stdout[path_start..path_end]);
    let workspace_output = paths.home().join("workspaces/example/.kairo-output");
    assert!(
        spillover_path.starts_with(&workspace_output),
        "spillover outside the workspace: {}",
        spillover_path.display()
    );
    let spilled = read_text(&spillover_path);
    assert_eq!(spilled.len(), 10 * 1024);
    assert!(spilled.bytes().all(|byte| byte == b'A'));

    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let payload_json: String = connection
        .query_row(
            "SELECT payload_json FROM events WHERE event_type = 'approval_executed' AND dedup_key = ?1",
            params![format!("apr_exec:{approval_id}")],
            |row| row.get(0),
        )
        .expect("approval_executed event");
    let payload: serde_json::Value = serde_json::from_str(&payload_json).expect("event payload");
    let event_stdout = payload["stdout"].as_str().expect("event stdout");
    assert!(event_stdout.contains(spillover_marker.trim_end()));
    assert!(event_stdout.contains(&spillover_path.display().to_string()));
}
