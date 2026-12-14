#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::process::Output;
use std::time::Duration;

use kairo_cli::init::init_home;
use kairo_core::{load_agent, load_global_config, now_epoch_ms, KairoPaths};
use kairo_core::{RunStage, RunStatus};
use kairo_db::{DbHandle, NewStandaloneRun};
use tempfile::TempDir;
use tokio::process::Command;

fn kairo_bin() -> &'static str {
    env!("CARGO_BIN_EXE_kairo")
}

fn short_tempdir(prefix: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in("/tmp")
        .expect("short tempdir in /tmp")
}

async fn run_kairo(home: &Path, args: &[&str]) -> Output {
    Command::new(kairo_bin())
        .arg("--home")
        .arg(home)
        .args(args)
        .env_remove("KAIRO_RUN_TOKEN")
        .output()
        .await
        .expect("run kairo")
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

async fn init_home_for_test(dir: &TempDir) -> KairoPaths {
    let paths = KairoPaths::from_home(dir.path().join("h"));
    init_home(&paths).await.expect("initialize home");
    paths
}

fn write_daemon_config(paths: &KairoPaths) {
    fs::write(
        paths.config_file(),
        "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 5\n\
         max_concurrent_runs = 4\nlog_format = \"pretty\"\n",
    )
    .expect("write config.toml");
}

fn write_agent(paths: &KairoPaths, agent_id: &str, extra: &str) {
    let dir = paths.agents_dir().join(agent_id);
    fs::create_dir_all(&dir).expect("create agent dir");
    fs::write(
        dir.join("agent.toml"),
        format!(
            "[agent]\nid = \"{agent_id}\"\nmode = \"active\"\n\
             workspace = \"workspaces/{agent_id}\"\nskills = []\n\n\
             [session]\ndelivery = \"pull\"\nlease_secs = 300\n\n\
             [budget]\nmax_usd_per_day = 10.0\nmax_wakeups_chain = 3\ncooldown_secs = 0\n{extra}"
        ),
    )
    .expect("write agent.toml");
}

async fn start_daemon(home: &Path, socket: &Path) -> tokio::process::Child {
    let child = Command::new(kairo_bin())
        .arg("--home")
        .arg(home)
        .args(["daemon", "start"])
        .env_remove("KAIRO_RUN_TOKEN")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("start daemon");
    for _ in 0..200 {
        if socket.exists() {
            return child;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("daemon socket {} did not appear", socket.display());
}

async fn stop_daemon(mut child: tokio::process::Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}

async fn wait_for_triaged(paths: &KairoPaths, expected: i64) {
    for _ in 0..200 {
        let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
        let count: i64 = connection
            .query_row("SELECT COUNT(*) FROM events WHERE triaged = 1", [], |row| {
                row.get(0)
            })
            .expect("count triaged");
        drop(connection);
        if count >= expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("events did not become triaged");
}

#[tokio::test]
async fn init_is_idempotent_and_creates_the_session_first_layout() {
    let dir = short_tempdir("kq1");
    let paths = init_home_for_test(&dir).await;

    assert!(paths.config_file().is_file());
    assert!(paths.agents_dir().join("example/agent.toml").is_file());
    assert!(paths.skills_dir().join("core-always-on.md").is_file());
    assert!(paths.skills_dir().join("memory-hygiene.md").is_file());
    assert!(!paths.home().join("runners.toml").exists());
    assert!(!paths.skills_dir().join("approval-brief.md").exists());
    assert!(paths.workspaces_dir().join("example").is_dir());

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(paths.sessions_dir())
            .expect("sessions metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o700);
    }

    let config = fs::read_to_string(paths.config_file()).expect("read config");
    assert!(config.contains("[daemon]"));
    assert!(!config.contains("[runners"));

    fs::write(paths.config_file(), "# customized\n").expect("customize config");
    init_home(&paths).await.expect("second init");
    assert_eq!(
        fs::read_to_string(paths.config_file()).expect("read config"),
        "# customized\n"
    );
}

#[tokio::test]
async fn emit_dedup_and_agent_admin_round_trip() {
    let dir = short_tempdir("kq2");
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);

    let first = assert_success(
        run_kairo(
            paths.home(),
            &[
                "emit", "--agent", "example", "--type", "message", "--dedup", "same",
            ],
        )
        .await,
    );
    assert!(first.contains("status=queued"), "output: {first}");

    let second = assert_success(
        run_kairo(
            paths.home(),
            &[
                "emit", "--agent", "example", "--type", "message", "--dedup", "same",
            ],
        )
        .await,
    );
    assert!(second.contains("status=deduplicated"), "output: {second}");

    let list = assert_success(run_kairo(paths.home(), &["agent", "list"]).await);
    assert!(list.contains("ID  STATUS  PENDING  LAST_RUN  ROLE"));
    assert!(list.contains("example  active  1"), "output: {list}");

    let pause = assert_success(run_kairo(paths.home(), &["agent", "pause", "example"]).await);
    assert!(pause.contains("mode=paused"));
    let list = assert_success(run_kairo(paths.home(), &["agent", "list"]).await);
    assert!(list.contains("example  paused  1"), "output: {list}");

    let resume = assert_success(run_kairo(paths.home(), &["agent", "resume", "example"]).await);
    assert!(resume.contains("mode=active"));
    let list = assert_success(run_kairo(paths.home(), &["agent", "list"]).await);
    assert!(list.contains("example  active  1"), "output: {list}");

    let unknown = run_kairo(
        paths.home(),
        &["emit", "--agent", "missing", "--type", "message"],
    )
    .await;
    assert!(!unknown.status.success());
    assert!(format!(
        "{}{}",
        String::from_utf8_lossy(&unknown.stdout),
        String::from_utf8_lossy(&unknown.stderr)
    )
    .contains("does not exist"));
}

#[tokio::test]
async fn entity_lock_is_exclusive_and_other_entities_claim_in_parallel() {
    let dir = short_tempdir("kq3");
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths);
    write_agent(&paths, "example", "");
    let daemon = start_daemon(paths.home(), &paths.socket_file()).await;

    for (dedup, entity) in [
        ("same-1", "lead:1"),
        ("same-2", "lead:1"),
        ("other", "lead:2"),
    ] {
        assert_success(
            run_kairo(
                paths.home(),
                &[
                    "emit", "--agent", "example", "--type", "message", "--entity", entity,
                    "--dedup", dedup,
                ],
            )
            .await,
        );
    }

    wait_for_triaged(&paths, 3).await;

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let first = db
        .claim_session_event(
            "example".to_string(),
            now_epoch_ms(),
            60_000,
            true,
            "session".to_string(),
            1,
        )
        .await
        .expect("claim first")
        .expect("first event");
    let second = db
        .claim_session_event(
            "example".to_string(),
            now_epoch_ms(),
            60_000,
            true,
            "session".to_string(),
            1,
        )
        .await
        .expect("claim second")
        .expect("second event");

    assert_ne!(first.0.event.entity_id, second.0.event.entity_id);
    let mut entities = vec![
        first.0.event.entity_id.clone(),
        second.0.event.entity_id.clone(),
    ];
    entities.sort();
    assert_eq!(
        entities,
        vec![Some("lead:1".to_string()), Some("lead:2".to_string())]
    );

    let third = db
        .claim_session_event(
            "example".to_string(),
            now_epoch_ms(),
            60_000,
            true,
            "session".to_string(),
            1,
        )
        .await
        .expect("claim third");
    assert!(
        third.is_none(),
        "the remaining lead:1 event must wait for its entity lock"
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn cost_report_aggregates_recorded_runs() {
    let dir = short_tempdir("kq4");
    let paths = init_home_for_test(&dir).await;

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    db.record_standalone_run(NewStandaloneRun {
        agent_id: "example".to_string(),
        event_id: None,
        entity_id: None,
        runner_name: "llm".to_string(),
        stage: RunStage::Execute,
        status: RunStatus::Done,
        tokens_in: 10,
        tokens_cached: 0,
        tokens_out: 5,
        cost_usd: 0.5,
        summary: Some("cost seed".to_string()),
        error_text: None,
        started_at: now_epoch_ms(),
        finished_at: now_epoch_ms(),
    })
    .await
    .expect("record run");

    let report = assert_success(run_kairo(paths.home(), &["cost", "report", "--days", "1"]).await);
    assert!(report.contains("AGENT  STAGE  RUNS"), "output: {report}");
    assert!(report.contains("example  execute  1"), "output: {report}");
    assert!(report.contains("TOTAL  -  1"), "output: {report}");
    assert!(report.contains("0.500000"), "output: {report}");

    let invalid = run_kairo(paths.home(), &["cost", "report", "--days", "0"]).await;
    assert!(!invalid.status.success());
}

#[test]
fn example_agent_config_and_deploy_templates_are_session_first() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let example = root.join("examples/growth-ops");

    let global = load_global_config(&example.join("config.toml")).expect("valid config");
    assert_eq!(global.daemon.poll_interval_ms, 500);
    let llm = global.llm.expect("example llm config");
    assert_eq!(llm.api_key_env, "OPENROUTER_API_KEY");
    assert!(!llm.api_key_env.starts_with("KAIRO_"));

    let agent = load_agent(&example.join("agent.toml")).expect("valid agent");
    assert_eq!(agent.agent.id, "growth-ops");
    assert!(agent.triage.as_ref().is_some_and(|triage| triage.enabled));
    assert_eq!(agent.agent.timezone.as_deref(), Some("local"));
    assert_eq!(agent.session.lease_secs, 1_800);
    assert_eq!(agent.schedules.len(), 2);
    assert_eq!(agent.schedules[0].id, "pipeline-pulse");
    assert_eq!(agent.schedules[1].id, "morning-focus");
    assert_eq!(agent.watchers.len(), 1);
    assert_eq!(agent.watchers[0].id, "lead-flow-health");
    assert_eq!(
        agent.effective_delivery(),
        kairo_core::SessionDelivery::Pull
    );

    let service = fs::read_to_string(root.join("deploy/kairo.service")).expect("read service");
    for required in [
        "User=kairo",
        "Group=kairo",
        "StateDirectory=kairo",
        "EnvironmentFile=-/etc/kairo/kairo.env",
        "NoNewPrivileges=yes",
        "ProtectSystem=strict",
        "PrivateTmp=yes",
        "Restart=on-failure",
    ] {
        assert!(service.contains(required), "service missing {required}");
    }
    assert!(!service.contains("VAULT"));
    assert!(!service.to_ascii_lowercase().contains("landlock"));

    let plist = fs::read_to_string(root.join("deploy/com.kairo.daemon.plist")).expect("read plist");
    assert!(plist.contains("Library/Application Support/kairo"));
    assert!(plist.contains("/opt/homebrew/bin"));
    assert!(plist.contains("KAIRO_HOME"));
    assert!(!plist.contains("VAULT"));
}
