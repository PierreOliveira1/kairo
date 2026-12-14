#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use kairo_core::KairoPaths;
use tempfile::TempDir;
use tokio::process::{Child, Command};

fn kairo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kairo")
}

fn short_tempdir(prefix: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in("/tmp")
        .expect("short tempdir in /tmp")
}

async fn run_kairo(home: &Path, args: &[&str], envs: &[(&str, &str)]) -> Output {
    let mut command = Command::new(kairo_bin());
    command
        .arg("--home")
        .arg(home)
        .args(args)
        .env_remove("KAIRO_RUN_TOKEN")
        .env_remove("OPENCODE_SESSION_ID")
        .env_remove("TMUX_PANE");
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

fn daemon_config() -> &'static str {
    "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 5\n\
     max_concurrent_runs = 4\nlog_format = \"pretty\"\n"
}

async fn init_home(dir: &TempDir) -> KairoPaths {
    let paths = KairoPaths::from_home(dir.path().join("h"));
    assert_success(run_kairo(paths.home(), &["init"], &[]).await);
    fs::write(paths.config_file(), daemon_config()).expect("write config.toml");
    paths
}

async fn create_agent(paths: &KairoPaths, agent_id: &str) {
    assert_success(
        run_kairo(
            paths.home(),
            &["agent", "create", agent_id, "--always-on"],
            &[],
        )
        .await,
    );
}

async fn start_daemon(paths: &KairoPaths) -> Child {
    let child = Command::new(kairo_bin())
        .arg("--home")
        .arg(paths.home())
        .args(["daemon", "start"])
        .env_remove("KAIRO_RUN_TOKEN")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start daemon");
    wait_for_socket(&paths.socket_file()).await;
    child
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

async fn stop_daemon(mut child: Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_for<F>(mut predicate: F, description: &str)
where
    F: FnMut() -> bool,
{
    for _ in 0..400 {
        if predicate() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for {description}");
}

fn db_path(paths: &KairoPaths) -> PathBuf {
    paths.db_file()
}

fn source_cursor(paths: &KairoPaths, id: &str) -> Option<String> {
    let connection = rusqlite::Connection::open(db_path(paths)).expect("open sqlite");
    connection
        .query_row(
            "SELECT cursor FROM sources WHERE id = ?1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .ok()
        .flatten()
}

fn source_last_checked(paths: &KairoPaths, id: &str) -> Option<i64> {
    let connection = rusqlite::Connection::open(db_path(paths)).expect("open sqlite");
    connection
        .query_row(
            "SELECT last_checked_at FROM sources WHERE id = ?1",
            rusqlite::params![id],
            |row| row.get(0),
        )
        .ok()
        .flatten()
}

fn pending_count(paths: &KairoPaths, agent_id: &str) -> i64 {
    let connection = rusqlite::Connection::open(db_path(paths)).expect("open sqlite");
    connection
        .query_row(
            "SELECT COUNT(*) FROM events WHERE agent_id = ?1 AND status = 'pending'",
            rusqlite::params![agent_id],
            |row| row.get(0),
        )
        .expect("count pending events")
}

fn write_script(dir: &TempDir, name: &str, body: &str) -> PathBuf {
    let path = dir.path().join(name);
    fs::write(&path, body).expect("write script");
    path
}

#[tokio::test]
async fn cli_source_emits_events_and_persists_the_cursor_between_runs() {
    let dir = short_tempdir("kv31");
    let paths = init_home(&dir).await;
    create_agent(&paths, "agent-a").await;
    create_agent(&paths, "agent-b").await;
    let log = dir.path().join("source.log");
    let script = write_script(
        &dir,
        "feed.sh",
        &format!(
            "#!/bin/sh\n\
             input=$(cat)\n\
             printf '%s|%s\\n' \"$KAIRO_SOURCE_CURSOR\" \"$input\" >> '{}'\n\
             if [ \"$KAIRO_SOURCE_CURSOR\" = \"2\" ]; then\n\
               printf '%s\\n' '{{\"agent\":\"agent-a\",\"type\":\"follow\",\"dedup\":\"follow-a\",\"payload\":{{\"step\":2}}}}'\n\
             else\n\
               printf '%s\\n' '{{\"agent\":\"agent-a\",\"type\":\"first\",\"dedup\":\"first-a\",\"payload\":{{\"step\":1}}}}'\n\
               printf '%s\\n' '{{\"agent\":\"agent-b\",\"type\":\"first\",\"dedup\":\"first-b\",\"payload\":{{\"step\":1}}}}'\n\
               printf '%s\\n' '{{\"cursor\":\"2\"}}'\n\
             fi\n",
            log.display()
        ),
    );
    let daemon = start_daemon(&paths).await;

    let added = assert_success(
        run_kairo(
            paths.home(),
            &[
                "source",
                "add",
                "--id",
                "feed",
                "--cmd",
                &format!("sh '{}'", script.display()),
                "--every",
                "5s",
            ],
            &[],
        )
        .await,
    );
    assert!(added.contains("status=active"), "source add: {added}");

    let first_a = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "agent-a", "--timeout", "15s"],
            &[],
        )
        .await,
    );
    assert!(first_a.contains(r#""step":1"#), "agent-a event: {first_a}");
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "agent-a",
                "finish",
                "--status",
                "done",
                "--summary",
                "first",
            ],
            &[],
        )
        .await,
    );

    let first_b = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "agent-b", "--timeout", "15s"],
            &[],
        )
        .await,
    );
    assert!(first_b.contains(r#""step":1"#), "agent-b event: {first_b}");
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "agent-b",
                "finish",
                "--status",
                "done",
                "--summary",
                "first",
            ],
            &[],
        )
        .await,
    );

    wait_for(
        || {
            fs::read_to_string(&log)
                .ok()
                .is_some_and(|contents| contents.lines().count() >= 2)
        },
        "second source cycle",
    )
    .await;
    let lines: Vec<String> = fs::read_to_string(&log)
        .expect("read log")
        .lines()
        .map(ToString::to_string)
        .collect();
    assert!(lines[0].starts_with('|'), "first cursor line: {lines:?}");
    assert!(
        lines[0].contains(r#""source_id":"feed""#),
        "first stdin: {lines:?}"
    );
    assert!(
        lines[1].starts_with("2|"),
        "second run must receive cursor 2: {lines:?}"
    );

    let follow = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "agent-a", "--timeout", "15s"],
            &[],
        )
        .await,
    );
    assert!(follow.contains(r#""step":2"#), "follow event: {follow}");
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "agent-a",
                "finish",
                "--status",
                "done",
                "--summary",
                "follow",
            ],
            &[],
        )
        .await,
    );

    let listed = assert_success(run_kairo(paths.home(), &["source", "list"], &[]).await);
    assert!(listed.contains("feed"), "source list: {listed}");
    assert!(listed.contains(" 2 "), "source cursor: {listed}");

    let removed = assert_success(run_kairo(paths.home(), &["source", "remove", "feed"], &[]).await);
    assert!(removed.contains("status=removed"), "remove: {removed}");
    let empty = assert_success(run_kairo(paths.home(), &["source", "list"], &[]).await);
    assert_eq!(empty.trim(), "no sources");

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn config_sources_hot_reload_and_block_operator_commands() {
    let dir = short_tempdir("kv32");
    let paths = init_home(&dir).await;
    let script = write_script(&dir, "feed.sh", "#!/bin/sh\ncat >/dev/null\nexit 0\n");
    fs::write(
        paths.config_file(),
        format!(
            "{}[[sources]]\nid = \"global-feed\"\ncmd = \"sh '{}'\"\nevery = \"5s\"\n",
            daemon_config(),
            script.display()
        ),
    )
    .expect("write config with source");
    let daemon = start_daemon(&paths).await;

    wait_for(
        || source_last_checked(&paths, "cfg:global-feed").is_some(),
        "config source sync",
    )
    .await;
    let listed = assert_success(run_kairo(paths.home(), &["source", "list"], &[]).await);
    assert!(
        listed.contains("cfg:global-feed"),
        "config source: {listed}"
    );

    fs::write(
        paths.config_file(),
        format!(
            "{}[[sources]]\nid = \"global-feed\"\ncmd = \"printf updated\"\nevery = \"10s\"\n",
            daemon_config()
        ),
    )
    .expect("update config source");
    create_agent(&paths, "trigger").await;
    wait_for(
        || {
            let connection = rusqlite::Connection::open(db_path(&paths)).expect("open sqlite");
            connection
                .query_row(
                    "SELECT cmd FROM sources WHERE id = 'cfg:global-feed'",
                    [],
                    |row| row.get::<_, String>(0),
                )
                .ok()
                .as_deref()
                == Some("printf updated")
        },
        "config source hot reload",
    )
    .await;

    let forbidden = assert_failure(
        run_kairo(paths.home(), &["source", "remove", "cfg:global-feed"], &[]).await,
    );
    assert!(
        forbidden.contains("operator-configured"),
        "cfg source removal must fail: {forbidden}"
    );

    for token in ["rt_agent", ""] {
        let blocked = run_kairo(
            paths.home(),
            &["source", "add", "--cmd", "true", "--every", "5s"],
            &[("KAIRO_RUN_TOKEN", token)],
        )
        .await;
        assert!(
            assert_failure(blocked).contains("administrative command blocked"),
            "source add must be blocked for token '{token}'"
        );
    }

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn failed_sources_preserve_cursor_and_unknown_agents_are_ignored() {
    let dir = short_tempdir("kv33");
    let paths = init_home(&dir).await;
    create_agent(&paths, "agent-a").await;
    let script = write_script(
        &dir,
        "mixed.sh",
        "#!/bin/sh\ncat >/dev/null\n\
         printf '%s\\n' '{\"agent\":\"missing\",\"type\":\"ignored\"}' \
         '{\"agent\":\"agent-a\",\"type\":\"valid\",\"dedup\":\"valid-1\",\"payload\":{\"ok\":true}}'\n",
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "source", "add", "--id", "failing", "--cmd", "exit 1", "--every", "5s",
            ],
            &[],
        )
        .await,
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "source",
                "add",
                "--id",
                "mixed",
                "--cmd",
                &format!("sh '{}'", script.display()),
                "--every",
                "5s",
            ],
            &[],
        )
        .await,
    );

    let connection = rusqlite::Connection::open(db_path(&paths)).expect("open sqlite");
    connection
        .execute(
            "UPDATE sources SET cursor = 'keep' WHERE id = 'failing'",
            [],
        )
        .expect("seed failing cursor");
    drop(connection);
    let daemon = start_daemon(&paths).await;

    let claimed = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "agent-a", "--timeout", "15s"],
            &[],
        )
        .await,
    );
    assert!(
        claimed.contains(r#""ok":true"#),
        "valid source event: {claimed}"
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "agent-a",
                "finish",
                "--status",
                "done",
                "--summary",
                "source handled",
            ],
            &[],
        )
        .await,
    );

    wait_for(
        || source_last_checked(&paths, "failing").is_some(),
        "failing source check",
    )
    .await;
    assert_eq!(
        source_cursor(&paths, "failing").as_deref(),
        Some("keep"),
        "a failed source must preserve its cursor"
    );
    assert_eq!(
        pending_count(&paths, "missing"),
        0,
        "unknown agents must not receive events"
    );

    stop_daemon(daemon).await;
}
