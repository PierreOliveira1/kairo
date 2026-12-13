use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser;
use kairo_cli::cli::Cli;
use kairo_cli::daemon::Daemon;
use kairo_cli::init::init_home;
use kairo_cli::run_cli;
use kairo_core::{now_epoch_ms, AgentMode, EventStatus, KairoPaths, NewEvent, RunStatus};
use kairo_db::DbHandle;
use tempfile::TempDir;

const CLAUDE_RESULT: &str = r#"{"type":"result","usage":{"input_tokens":1000,"cache_read_input_tokens":200,"output_tokens":300},"total_cost_usd":0.045}"#;

fn kairo_paths(dir: &TempDir) -> KairoPaths {
    KairoPaths::from_home(dir.path().join("kairo-home"))
}

async fn init_home_for_test(dir: &TempDir) -> KairoPaths {
    let paths = kairo_paths(dir);
    init_home(&paths).await.expect("initialize home");
    paths
}

fn write_daemon_config(paths: &KairoPaths, max_concurrent_runs: usize) {
    fs::write(
        paths.config_file(),
        format!(
            "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 1\nmax_concurrent_runs = {max_concurrent_runs}\nlog_format = \"pretty\"\n"
        ),
    )
    .expect("write config.toml");
}

fn write_agent_config(paths: &KairoPaths, timeout_secs: u64) {
    let agent_file = paths.agents_dir().join("example").join("agent.toml");
    fs::write(
        agent_file,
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
timeout_secs = {timeout_secs}

[runner]
default = "mock"
max_turns = 10
"#
        ),
    )
    .expect("write agent.toml");
}

fn write_runners_config(paths: &KairoPaths, script: &Path) {
    fs::write(
        paths.runners_file(),
        format!(
            r#"[runners.mock]
kind = "cli"
command = "{}"
args = []
usage_parser = "claude_stream_json"
env_passthrough = []
"#,
            script.display()
        ),
    )
    .expect("write runners.toml");
}

#[cfg(unix)]
fn write_script(dir: &TempDir, name: &str, delay_secs: f64) -> PathBuf {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.path().join(name);
    fs::write(
        &path,
        format!("#!/bin/sh\nsleep {delay_secs}\nprintf '%s\\n' '{CLAUDE_RESULT}'\n"),
    )
    .expect("write mock script");

    let mut permissions = fs::metadata(&path).expect("script metadata").permissions();
    permissions.set_mode(0o755);
    fs::set_permissions(&path, permissions).expect("chmod script");
    path
}

#[cfg(unix)]
async fn setup(
    dir: &TempDir,
    delay_secs: f64,
    max_concurrent_runs: usize,
) -> (KairoPaths, DbHandle) {
    let paths = init_home_for_test(dir).await;
    write_daemon_config(&paths, max_concurrent_runs);
    write_agent_config(&paths, 10);

    let script = write_script(dir, "mock-runner.sh", delay_secs);
    write_runners_config(&paths, &script);

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open test database");
    (paths, db)
}

fn emit_cli(home: &Path, dedup: &str) -> Cli {
    Cli::try_parse_from([
        "kairo",
        "--home",
        home.to_str().expect("home is UTF-8"),
        "emit",
        "--agent",
        "example",
        "--type",
        "message",
        "--entity",
        "entity-1",
        "--dedup",
        dedup,
        "--json",
        r#"{"text":"hello"}"#,
    ])
    .expect("valid emit CLI")
}

async fn emit_event(db: &DbHandle, dedup: &str) {
    db.emit_event(NewEvent {
        agent_id: "example".to_string(),
        event_type: "message".to_string(),
        entity_id: Some("entity-1".to_string()),
        dedup_key: Some(dedup.to_string()),
        payload_json: r#"{"text":"hello"}"#.to_string(),
        priority: 50,
        wakeup_depth: 0,
        available_at: now_epoch_ms(),
    })
    .await
    .expect("emit event");
}

#[tokio::test]
async fn init_home_is_idempotent_and_creates_a_valid_database() {
    let dir = tempfile::tempdir().expect("tempdir");
    let paths = kairo_paths(&dir);

    init_home(&paths).await.expect("first init");
    let config_before = fs::read_to_string(paths.config_file()).expect("read config");
    init_home(&paths).await.expect("second init");

    assert_eq!(
        fs::read_to_string(paths.config_file()).expect("read config again"),
        config_before,
        "init must not overwrite existing files"
    );
    assert!(paths.home().is_dir());
    assert!(paths.agents_dir().join("example").is_dir());
    assert!(paths.skills_dir().is_dir());
    assert!(paths.workspaces_dir().join("example").is_dir());
    assert!(paths.config_file().is_file());
    assert!(paths.runners_file().is_file());
    assert!(paths
        .agents_dir()
        .join("example")
        .join("agent.toml")
        .is_file());
    assert!(paths.db_file().is_file());

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("initialized database is valid");
    assert_eq!(
        db.count_pending_events(None).await.expect("count events"),
        0
    );
}

#[cfg(unix)]
#[tokio::test]
async fn emit_dedups_and_daemon_persists_usage_and_releases_lock() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (paths, db) = setup(&dir, 0.0, 4).await;

    run_cli(emit_cli(paths.home(), "dedup-1"))
        .await
        .expect("first emit");
    run_cli(emit_cli(paths.home(), "dedup-1"))
        .await
        .expect("duplicate emit");

    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("count pending events"),
        1,
        "the same (agent_id, dedup_key) must not be duplicated"
    );

    let daemon = Daemon::load(paths.clone()).await.expect("load daemon");
    assert_eq!(daemon.run_once().await.expect("first pass"), 1);

    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("list runs");
    assert_eq!(runs.len(), 1);
    let run = &runs[0];
    assert_eq!(run.status, RunStatus::Done);
    assert_eq!(run.runner_name, "mock");
    assert_eq!(run.tokens_in, 1000);
    assert_eq!(run.tokens_cached, 200);
    assert_eq!(run.tokens_out, 300);
    assert_eq!(run.cost_usd, 0.045);

    let event_id = run.event_id.clone().expect("run has event_id");
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Done);

    // Lock released: a new event on the same entity runs on the next pass.
    emit_event(&db, "dedup-2").await;
    assert_eq!(daemon.run_once().await.expect("second pass"), 1);
    assert_eq!(
        db.list_runs(Some("example".to_string()), 10)
            .await
            .expect("list runs again")
            .len(),
        2
    );
}

#[cfg(unix)]
#[tokio::test]
async fn paused_agent_is_skipped_until_it_becomes_supervised() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (paths, db) = setup(&dir, 0.0, 2).await;

    db.set_agent_mode("example".to_string(), AgentMode::Paused, now_epoch_ms())
        .await
        .expect("pause agent");
    emit_event(&db, "paused-event").await;

    let daemon = Daemon::load(paths.clone()).await.expect("load daemon");
    assert_eq!(daemon.run_once().await.expect("paused pass"), 0);
    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("pending events"),
        1
    );
    assert!(db
        .list_runs(None, 10)
        .await
        .expect("paused runs")
        .is_empty());

    db.set_agent_mode("example".to_string(), AgentMode::Supervised, now_epoch_ms())
        .await
        .expect("unpause agent");

    assert_eq!(daemon.run_once().await.expect("supervised pass"), 1);
    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("pending events after pass"),
        0
    );
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("supervised runs");
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].status, RunStatus::Done);
}

#[cfg(unix)]
#[tokio::test]
async fn events_on_the_same_entity_are_claimed_one_at_a_time() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (paths, db) = setup(&dir, 0.5, 4).await;

    emit_event(&db, "shared-1").await;
    emit_event(&db, "shared-2").await;

    let daemon = Daemon::load(paths.clone()).await.expect("load daemon");

    assert_eq!(daemon.run_once().await.expect("first pass"), 1);
    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("pending events after first pass"),
        1,
        "the second event for the same entity must stay pending"
    );
    assert_eq!(
        db.list_runs(Some("example".to_string()), 10)
            .await
            .expect("runs after first pass")
            .len(),
        1
    );

    assert_eq!(daemon.run_once().await.expect("second pass"), 1);
    assert_eq!(
        db.count_pending_events(Some("example".to_string()))
            .await
            .expect("pending events after second pass"),
        0
    );
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("runs after second pass");
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.status == RunStatus::Done));
}

#[tokio::test]
async fn cli_rejects_commands_for_unknown_agents() {
    let dir = tempfile::tempdir().expect("tempdir");
    let paths = init_home_for_test(&dir).await;
    let home = paths.home().to_str().expect("home is UTF-8");

    let cases = vec![
        vec!["kairo", "--home", home, "agent", "pause", "missing-agent"],
        vec![
            "kairo",
            "--home",
            home,
            "agent",
            "mode",
            "missing-agent",
            "supervised",
        ],
        vec![
            "kairo",
            "--home",
            home,
            "emit",
            "--agent",
            "missing-agent",
            "--type",
            "message",
        ],
    ];

    for args in cases {
        let cli = Cli::try_parse_from(args).expect("valid CLI");
        let result = run_cli(cli).await;
        assert!(
            result.is_err(),
            "a command for an unknown agent should fail"
        );
    }
}
