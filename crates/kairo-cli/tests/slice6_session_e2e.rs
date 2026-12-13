//! E2E for F6: session-first pull/wait/exec, wake delivery, and token safety.

#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

use kairo_core::{now_epoch_ms, KairoPaths};
use tempfile::TempDir;
use tokio::process::{Child, Command};

fn kairo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kairo")
}

async fn run_kairo(home: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut command = Command::new(kairo_bin());
    command
        .arg("--home")
        .arg(home)
        .args(args)
        .env_remove("KAIRO_RUN_TOKEN");
    for (key, value) in envs {
        command.env(key, value);
    }
    command.output().await.expect("run kairo")
}

fn assert_success(output: Output) -> String {
    assert!(
        output.status.success(),
        "command failed\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn assert_failure(output: Output) -> String {
    assert!(
        !output.status.success(),
        "command unexpectedly succeeded\nstdout: {}",
        String::from_utf8_lossy(&output.stdout)
    );
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

async fn init_home() -> (TempDir, KairoPaths) {
    let dir = tempfile::Builder::new()
        .prefix("ks6")
        .tempdir_in("/tmp")
        .expect("tempdir");
    let paths = KairoPaths::from_home(dir.path().join("home"));
    let output = run_kairo(paths.home(), &["init"], &[]).await;
    assert_success(output);
    write_daemon_config(&paths);
    (dir, paths)
}

fn write_daemon_config(paths: &KairoPaths) {
    fs::write(
        paths.config_file(),
        "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 1\nmax_concurrent_runs = 4\nlog_format = \"pretty\"\n",
    )
    .expect("write config.toml");
}

fn write_agent(paths: &KairoPaths, agent_id: &str, contents: &str) {
    let dir = paths.agents_dir().join(agent_id);
    fs::create_dir_all(&dir).expect("create agent dir");
    fs::write(dir.join("agent.toml"), contents).expect("write agent.toml");
}

async fn start_daemon(home: &Path, paths: &KairoPaths, envs: &[(&str, &str)]) -> Child {
    let mut command = Command::new(kairo_bin());
    command
        .arg("--home")
        .arg(home)
        .args(["daemon", "start"])
        .env_remove("KAIRO_RUN_TOKEN")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true);
    for (key, value) in envs {
        command.env(key, value);
    }
    let child = command.spawn().expect("start daemon");
    wait_for_socket(&paths.socket_file()).await;
    child
}

async fn stop_daemon(mut child: Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_for_socket(socket: &Path) {
    for _ in 0..200 {
        if socket.exists() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("daemon socket {} did not appear", socket.display());
}

async fn wait_for<F>(mut predicate: F, description: &str)
where
    F: FnMut() -> bool,
{
    for _ in 0..200 {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {description}");
}

fn pull_agent() -> &'static str {
    r#"[agent]
id = "example"
mode = "supervised"
workspace = "workspaces/example"
skills = []

[session]
delivery = "pull"
lease_secs = 300

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#
}

#[tokio::test]
async fn pull_session_round_trip_uses_private_token_and_blocks_parallel_claims() {
    let (_dir, paths) = init_home().await;
    write_agent(&paths, "example", pull_agent());
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    let emit = run_kairo(
        paths.home(),
        &[
            "emit",
            "--agent",
            "example",
            "--type",
            "message",
            "--entity",
            "lead:1",
            "--json",
            r#"{"text":"hello"}"#,
        ],
        &[],
    )
    .await;
    assert_success(emit);

    let next = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "example", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    let first_run = extract_value(&next, "run_id").expect("run_id in next output");
    assert!(first_run.starts_with("run_"));
    assert!(next.contains("lease_secs=300"));

    let token_path = paths.session_token_file("example");
    assert!(token_path.is_file());
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        fs::metadata(&token_path)
            .expect("token metadata")
            .permissions()
            .mode()
            & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(paths.sessions_dir())
            .expect("sessions metadata")
            .permissions()
            .mode()
            & 0o777,
        0o700
    );

    let second =
        assert_failure(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);
    assert!(second.contains("active_run_exists"), "output: {second}");

    let put = assert_success(
        run_kairo(
            paths.home(),
            &[
                "mem",
                "--agent",
                "example",
                "put",
                "--kind",
                "fact",
                "the customer prefers email",
            ],
            &[],
        )
        .await,
    );
    assert!(put.contains("status=saved"));

    let query = assert_success(
        run_kairo(
            paths.home(),
            &["mem", "--agent", "example", "query", "customer"],
            &[],
        )
        .await,
    );
    assert!(query.contains("the customer prefers email"));

    let schedule = assert_success(
        run_kairo(
            paths.home(),
            &[
                "schedule",
                "--agent",
                "example",
                "add",
                "--in",
                "60s",
                "--type",
                "timer",
                "--reason",
                "follow up",
            ],
            &[],
        )
        .await,
    );
    assert!(schedule.contains("next_run_at="));

    let heartbeat = assert_success(
        run_kairo(
            paths.home(),
            &["run", "--agent", "example", "heartbeat"],
            &[],
        )
        .await,
    );
    assert!(heartbeat.contains(&format!("run_id={first_run}")));
    assert!(heartbeat.contains("leased_until="));

    let finish = assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );
    assert!(finish.contains(&format!("run_id={first_run}")));
    assert!(finish.contains("status=done"));
    assert!(finish.contains("more_events=0"));
    assert!(!token_path.exists());

    let idle = assert_success(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);
    assert_eq!(idle.trim(), "NO_EVENTS");

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "example", "--type", "message"],
            &[],
        )
        .await,
    );
    let json = assert_success(
        run_kairo(paths.home(), &["next", "--agent", "example", "--json"], &[]).await,
    );
    assert!(json.contains("\"claimed\": true"), "json: {json}");
    assert!(!json.contains("run_token"), "run token leaked: {json}");
    assert!(
        !json.contains(&fs::read_to_string(paths.session_token_file("example")).expect("token")),
        "run token value leaked: {json}"
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn wait_wakes_up_as_soon_as_an_event_becomes_ready() {
    let (_dir, paths) = init_home().await;
    write_agent(&paths, "example", pull_agent());
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    let home = paths.home().to_path_buf();
    let wait_handle = tokio::spawn(async move {
        run_kairo(
            &home,
            &["wait", "--agent", "example", "--timeout", "5s"],
            &[],
        )
        .await
    });
    tokio::time::sleep(Duration::from_millis(300)).await;

    let started = Instant::now();
    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "example", "--type", "message"],
            &[],
        )
        .await,
    );

    let output = wait_handle.await.expect("wait task");
    let elapsed = started.elapsed();
    let stdout = assert_success(output);
    assert!(stdout.contains("run_id=run_"), "output: {stdout}");
    assert!(
        elapsed < Duration::from_secs(5),
        "wait took {elapsed:?}, which is not before the timeout"
    );

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn exec_supports_allow_deny_ask_and_approval_results() {
    let (dir, paths) = init_home().await;
    let secret_script = dir.path().join("secret-echo.sh");
    fs::write(
        &secret_script,
        "#!/bin/sh\nprintf 'secret=%s\\n' \"$TEST_TOKEN\"\n",
    )
    .expect("write secret script");
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(&secret_script, fs::Permissions::from_mode(0o755))
        .expect("chmod secret script");

    write_agent(
        &paths,
        "example",
        &format!(
            r#"[agent]
id = "example"
mode = "supervised"
workspace = "workspaces/example"
skills = []

[session]
delivery = "pull"
lease_secs = 300

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30

[tools.secret-echo]
real_bin = "{}"
env_from_vault = ["TEST_TOKEN"]

[tools.echo]
real_bin = "/bin/echo"

[[policy]]
cmd = "secret-echo *"
effect = "allow"

[[policy]]
cmd = "echo *"
effect = "ask"
"#,
            secret_script.display()
        ),
    );

    let passphrase = "test-passphrase";
    assert_success(
        run_kairo(
            paths.home(),
            &["vault", "init"],
            &[("KAIRO_VAULT_PASSPHRASE", passphrase)],
        )
        .await,
    );
    let mut set = Command::new(kairo_bin());
    set.arg("--home")
        .arg(paths.home())
        .args(["vault", "set", "TEST_TOKEN"])
        .env("KAIRO_VAULT_PASSPHRASE", passphrase)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = set.spawn().expect("spawn vault set");
    {
        use tokio::io::AsyncWriteExt;
        let mut stdin = child.stdin.take().expect("vault stdin");
        stdin.write_all(b"s3cr3t").await.expect("write secret");
    }
    assert_success(child.wait_with_output().await.expect("vault set"));

    let daemon = start_daemon(
        paths.home(),
        &paths,
        &[("KAIRO_VAULT_PASSPHRASE", passphrase)],
    )
    .await;

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "emit", "--agent", "example", "--type", "message", "--entity", "lead:7",
            ],
            &[],
        )
        .await,
    );
    assert_success(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);

    let allow = assert_success(
        run_kairo(
            paths.home(),
            &["exec", "--agent", "example", "--", "secret-echo", "now"],
            &[("KAIRO_VAULT_PASSPHRASE", passphrase)],
        )
        .await,
    );
    assert!(allow.contains("secret=s3cr3t"), "output: {allow}");

    let deny = run_kairo(
        paths.home(),
        &["exec", "--agent", "example", "--", "missing-tool", "x"],
        &[],
    )
    .await;
    assert_eq!(deny.status.code(), Some(126));
    let deny_output = format!(
        "{}{}",
        String::from_utf8_lossy(&deny.stdout),
        String::from_utf8_lossy(&deny.stderr)
    );
    assert!(
        deny_output.contains("STATUS=POLICY_DENIED"),
        "output: {deny_output}"
    );

    let ask = run_kairo(
        paths.home(),
        &["exec", "--agent", "example", "--", "echo", "hello"],
        &[],
    )
    .await;
    assert_eq!(ask.status.code(), Some(75));
    let ask_stdout = String::from_utf8_lossy(&ask.stdout).into_owned();
    assert!(ask_stdout.contains("STATUS=APPROVAL_PENDING"));
    let approval_id = extract_value(&ask_stdout, "id").expect("approval id");

    let approved =
        assert_success(run_kairo(paths.home(), &["approvals", "approve", &approval_id], &[]).await);
    assert!(approved.contains("status=executed"));
    assert!(approved.contains("exit_code=0"));

    let finish = assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "approval done",
            ],
            &[],
        )
        .await,
    );
    assert!(finish.contains("more_events=1"), "output: {finish}");

    let next = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "example", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    assert!(
        next.contains("event_type: approval_executed"),
        "output: {next}"
    );
    assert!(next.contains("entity_id: lead:7"), "output: {next}");

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn wake_delivery_respects_prefilter_cooldown_and_never_interpolates_event_data() {
    let (dir, paths) = init_home().await;
    let ignored_count = dir.path().join("ignored-wakes.log");
    let wake_count = dir.path().join("wakes.log");
    let wake_meta = dir.path().join("wake-meta.log");
    let pwned = dir.path().join("pwned");

    write_agent(
        &paths,
        "agent-ignore",
        &format!(
            r#"[agent]
id = "agent-ignore"
mode = "supervised"
workspace = "workspaces/agent-ignore"
skills = []

[session]
delivery = "wake"
wake_cmd = "printf 'wake\n' >> '{}'"
wake_cooldown_secs = 60
lease_secs = 300

[triage]
runner = "cheap"
prefilter_cmd = "exit 10"

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#,
            ignored_count.display()
        ),
    );
    write_agent(
        &paths,
        "agent-wake",
        &format!(
            r#"[agent]
id = "agent-wake"
mode = "supervised"
workspace = "workspaces/agent-wake"
skills = []

[session]
delivery = "wake"
wake_cmd = "printf 'wake\n' >> '{}'; printf '%s|%s|%s|%s|%s\n' \"$KAIRO_AGENT_ID\" \"$KAIRO_EVENT_ID\" \"$KAIRO_EVENT_TYPE\" \"$KAIRO_ENTITY_ID\" \"$KAIRO_PENDING_COUNT\" > '{}'; cat >> '{}'"
wake_cooldown_secs = 60
lease_secs = 300

[triage]
runner = "cheap"
prefilter_cmd = "exit 0"

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#,
            wake_count.display(),
            wake_meta.display(),
            wake_meta.display()
        ),
    );

    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-ignore", "--type", "message"],
            &[],
        )
        .await,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !ignored_count.exists(),
        "an ignored prefilter must not dispatch a wake"
    );

    let malicious_type = format!("$(touch {})", pwned.display());
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "emit",
                "--agent",
                "agent-wake",
                "--type",
                &malicious_type,
                "--entity",
                "lead:9",
            ],
            &[],
        )
        .await,
    );

    wait_for(
        || {
            fs::read_to_string(&wake_meta)
                .map(|contents| contents.contains("\"event\":\"wake\""))
                .unwrap_or(false)
        },
        "first wake",
    )
    .await;
    let meta = fs::read_to_string(&wake_meta).expect("read wake metadata");
    assert!(meta.contains("agent-wake|evt_"));
    assert!(meta.contains("|lead:9|1"), "metadata: {meta}");
    assert!(meta.contains("\"event\":\"wake\""), "metadata: {meta}");
    assert!(meta.contains("\"pending_count\":1"), "metadata: {meta}");
    assert!(
        meta.contains(&malicious_type),
        "event_type should travel literally through the environment: {meta}"
    );
    assert!(
        !pwned.exists(),
        "event_type must never be executed as shell"
    );

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "emit",
                "--agent",
                "agent-wake",
                "--type",
                "message",
                "--entity",
                "lead:10",
            ],
            &[],
        )
        .await,
    );
    tokio::time::sleep(Duration::from_millis(500)).await;
    let wakes = fs::read_to_string(&wake_count).expect("read wake count");
    assert_eq!(
        wakes.lines().count(),
        1,
        "wake_cooldown_secs must suppress a second wake"
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn expired_session_lease_requeues_the_event_and_revokes_the_old_token() {
    let (_dir, paths) = init_home().await;
    write_agent(&paths, "example", pull_agent());
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "example", "--type", "message"],
            &[],
        )
        .await,
    );
    let first = assert_success(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);
    let first_run = extract_value(&first, "run_id").expect("first run id");

    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite directly");
    connection
        .execute(
            "UPDATE entity_locks SET leased_until = ?1",
            rusqlite::params![now_epoch_ms().saturating_sub(1)],
        )
        .expect("expire lease");
    drop(connection);

    let db = kairo_db::DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    db.peek_ready_event_for_wake("example".to_string(), now_epoch_ms())
        .await
        .expect("recover the expired lease");
    drop(db);

    let expired = assert_failure(
        run_kairo(
            paths.home(),
            &["mem", "--agent", "example", "query", "x"],
            &[],
        )
        .await,
    );
    assert!(expired.contains("lease_expired"), "output: {expired}");

    let second =
        assert_success(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);
    let second_run = extract_value(&second, "run_id").expect("second run id");
    assert_ne!(first_run, second_run);

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "example",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn environment_run_token_blocks_next_and_wait() {
    let (_dir, paths) = init_home().await;

    for args in [
        vec!["next", "--agent", "example"],
        vec!["wait", "--agent", "example", "--timeout", "1s"],
    ] {
        let output = run_kairo(paths.home(), &args, &[("KAIRO_RUN_TOKEN", "rt_env")]).await;
        let text = assert_failure(output);
        assert!(
            text.contains("administrative command blocked"),
            "output: {text}"
        );
    }
}

fn extract_value(text: &str, key: &str) -> Option<String> {
    let prefix = format!("{key}=");
    text.split_whitespace()
        .find_map(|token| token.strip_prefix(&prefix))
        .map(|value| value.trim_matches('"').to_string())
}

async fn wait_for_with_timeout<F>(mut predicate: F, description: &str, timeout: Duration)
where
    F: FnMut() -> bool,
{
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {description}");
}

async fn expire_leases(paths: &KairoPaths, agent_id: &str) {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite directly");
    connection
        .execute(
            "UPDATE entity_locks SET leased_until = ?1",
            rusqlite::params![now_epoch_ms().saturating_sub(1)],
        )
        .expect("expire leases");
    drop(connection);

    let db = kairo_db::DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    db.peek_ready_event_for_wake(agent_id.to_string(), now_epoch_ms())
        .await
        .expect("recover expired leases");
}

fn leased_until_for(paths: &KairoPaths, run_id: &str) -> i64 {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite directly");
    let leased_until = connection
        .query_row(
            "SELECT leased_until FROM entity_locks WHERE holder_run_id = ?1",
            rusqlite::params![run_id],
            |row| row.get(0),
        )
        .expect("read leased_until");
    drop(connection);
    leased_until
}

fn wake_agent_config(agent_id: &str, wake_cmd: &str, lease_secs: u64) -> String {
    format!(
        r#"[agent]
id = "{agent_id}"
mode = "supervised"
workspace = "workspaces/{agent_id}"
skills = []

[session]
delivery = "wake"
wake_cmd = "{wake_cmd}"
wake_cooldown_secs = 1
lease_secs = {lease_secs}

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#
    )
}

#[tokio::test]
async fn slow_wake_command_does_not_block_other_agents_or_shutdown() {
    let (dir, paths) = init_home().await;
    let marker = dir.path().join("wake-started");
    let wake_cmd = format!("printf 'started' > '{}'; sleep 30", marker.display());
    write_agent(
        &paths,
        "agent-w",
        &wake_agent_config("agent-w", &wake_cmd, 300),
    );
    write_agent(
        &paths,
        "agent-p",
        &pull_agent().replace("id = \"example\"", "id = \"agent-p\""),
    );
    let mut daemon = start_daemon(paths.home(), &paths, &[]).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-w", "--type", "message"],
            &[],
        )
        .await,
    );
    wait_for_with_timeout(
        || marker.exists(),
        "wake command to start",
        Duration::from_secs(5),
    )
    .await;

    let db = kairo_db::DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let started = Instant::now();
    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-p", "--type", "message"],
            &[],
        )
        .await,
    );
    loop {
        let ready = db
            .count_ready_events("agent-p".to_string(), now_epoch_ms(), true)
            .await
            .expect("count ready events");
        if ready > 0 {
            break;
        }
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "a sleeping wake command delayed another agent's triage"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    drop(db);
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "agent-p was not triaged within 3s"
    );

    let pid = daemon.id().expect("daemon pid");
    nix::sys::signal::kill(
        nix::unistd::Pid::from_raw(pid as i32),
        nix::sys::signal::Signal::SIGTERM,
    )
    .expect("send SIGTERM");
    let shutdown = Instant::now();
    tokio::time::timeout(Duration::from_secs(3), daemon.wait())
        .await
        .expect("daemon shutdown exceeded 3s")
        .expect("wait for daemon");
    assert!(
        shutdown.elapsed() < Duration::from_secs(3),
        "daemon shutdown took {:?}",
        shutdown.elapsed()
    );
}

#[tokio::test]
async fn wake_fires_again_after_the_abandoned_session_lease_expires() {
    let (dir, paths) = init_home().await;
    let wake_count = dir.path().join("wake-count");
    let wake_cmd = format!(
        "printf 'wake\\n' >> '{}'; cat > /dev/null",
        wake_count.display()
    );
    write_agent(
        &paths,
        "agent-w",
        &wake_agent_config("agent-w", &wake_cmd, 10),
    );
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-w", "--type", "message"],
            &[],
        )
        .await,
    );
    wait_for_with_timeout(
        || {
            fs::read_to_string(&wake_count)
                .map(|contents| contents.lines().count() >= 1)
                .unwrap_or(false)
        },
        "first wake",
        Duration::from_secs(5),
    )
    .await;

    let first = assert_success(run_kairo(paths.home(), &["next", "--agent", "agent-w"], &[]).await);
    assert!(first.contains("run_id=run_"));

    wait_for_with_timeout(
        || {
            fs::read_to_string(&wake_count)
                .map(|contents| contents.lines().count() >= 2)
                .unwrap_or(false)
        },
        "second wake after session lease expiry",
        Duration::from_secs(20),
    )
    .await;

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn poison_event_fails_after_three_expired_session_leases() {
    let (_dir, paths) = init_home().await;
    write_agent(
        &paths,
        "agent-p",
        r#"[agent]
id = "agent-p"
mode = "supervised"
workspace = "workspaces/agent-p"
skills = []

[session]
delivery = "pull"
lease_secs = 300

[triage]
runner = "cheap"
prefilter_cmd = "exit 0"

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#,
    );
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    let emitted = assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-p", "--type", "message"],
            &[],
        )
        .await,
    );
    let event_id = extract_value(&emitted, "id").expect("event id");

    let db = kairo_db::DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let ready = db
            .count_ready_events("agent-p".to_string(), now_epoch_ms(), false)
            .await
            .expect("count ready events");
        if ready > 0 {
            break;
        }
        assert!(Instant::now() < deadline, "event was not triaged in time");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    for attempt in 0..3 {
        let next =
            assert_success(run_kairo(paths.home(), &["next", "--agent", "agent-p"], &[]).await);
        assert!(next.contains("run_id=run_"), "attempt {attempt}: {next}");
        expire_leases(&paths, "agent-p").await;
    }

    let idle = assert_success(run_kairo(paths.home(), &["next", "--agent", "agent-p"], &[]).await);
    assert_eq!(idle.trim(), "NO_EVENTS");

    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, kairo_core::EventStatus::Failed);

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn active_run_check_does_not_extend_the_lease_and_cli_delivery_is_rejected() {
    let (_dir, paths) = init_home().await;
    write_agent(
        &paths,
        "agent-p",
        &pull_agent().replace("id = \"example\"", "id = \"agent-p\""),
    );
    write_agent(
        &paths,
        "agent-cli",
        r#"[agent]
id = "agent-cli"
mode = "supervised"
workspace = "workspaces/agent-cli"
skills = []

[runner]
default = "echo-mock"
max_turns = 5

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30
"#,
    );
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "agent-p", "--type", "message"],
            &[],
        )
        .await,
    );
    let first = assert_success(run_kairo(paths.home(), &["next", "--agent", "agent-p"], &[]).await);
    let run_id = extract_value(&first, "run_id").expect("run id");
    let leased_before = leased_until_for(&paths, &run_id);

    tokio::time::sleep(Duration::from_millis(100)).await;
    let second =
        assert_failure(run_kairo(paths.home(), &["next", "--agent", "agent-p"], &[]).await);
    assert!(second.contains("active_run_exists"), "output: {second}");
    assert_eq!(
        leased_until_for(&paths, &run_id),
        leased_before,
        "checking an active run must not extend its lease"
    );

    let cli = assert_failure(run_kairo(paths.home(), &["next", "--agent", "agent-cli"], &[]).await);
    assert!(cli.contains("delivery_mismatch"), "output: {cli}");
    assert!(cli.contains("uses delivery = \"cli\""), "output: {cli}");

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "agent-p",
                "finish",
                "--status",
                "done",
                "--summary",
                "done",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn proactive_config_schedule_wakes_agent_without_manual_emit() {
    let (dir, paths) = init_home().await;
    let wake_count = dir.path().join("proactive-wakes");
    let wake_cmd = format!(
        "printf 'wake\\n' >> '{}'; cat > /dev/null",
        wake_count.display()
    );
    write_agent(
        &paths,
        "agent-proactive",
        &format!(
            r#"[agent]
id = "agent-proactive"
mode = "supervised"
workspace = "workspaces/agent-proactive"
skills = []

[session]
delivery = "wake"
wake_cmd = "{wake_cmd}"
wake_cooldown_secs = 0
lease_secs = 300

[budget]
max_usd_per_run = 1.0
max_usd_per_day = 5.0
max_wakeups_chain = 3
timeout_secs = 30

[[schedules]]
id = "pulse"
cron = "* * * * * *"
event_type = "proactive_check"
reason = "Periodic check"
"#
        ),
    );
    let daemon = start_daemon(paths.home(), &paths, &[]).await;

    wait_for_with_timeout(
        || {
            fs::read_to_string(&wake_count)
                .map(|contents| contents.lines().count() >= 1)
                .unwrap_or(false)
        },
        "proactive config schedule wake",
        Duration::from_secs(5),
    )
    .await;

    let next =
        assert_success(run_kairo(paths.home(), &["next", "--agent", "agent-proactive"], &[]).await);
    assert!(
        next.contains("event_type: proactive_check"),
        "output: {next}"
    );
    assert!(next.contains("wakeup_depth: 0"), "output: {next}");
    assert!(next.contains("Periodic check"), "output: {next}");

    let cancel = assert_failure(
        run_kairo(
            paths.home(),
            &[
                "schedule",
                "--agent",
                "agent-proactive",
                "cancel",
                "cfg:agent-proactive:pulse",
            ],
            &[],
        )
        .await,
    );
    assert!(cancel.contains("forbidden"), "output: {cancel}");

    stop_daemon(daemon).await;
}
