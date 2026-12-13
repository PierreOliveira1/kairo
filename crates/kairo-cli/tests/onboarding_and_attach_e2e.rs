//! E2E for conversational onboarding, roles, attach/detach, and hot reload.

#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::process::Output;
use std::time::{Duration, Instant};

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

fn write_daemon_config(paths: &KairoPaths) {
    fs::write(
        paths.config_file(),
        "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 5\n\
         max_concurrent_runs = 4\nlog_format = \"pretty\"\n",
    )
    .expect("write config.toml");
}

async fn init_home(dir: &TempDir) -> KairoPaths {
    let paths = KairoPaths::from_home(dir.path().join("h"));
    assert_success(run_kairo(paths.home(), &["init"], &[]).await);
    write_daemon_config(&paths);
    paths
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

async fn wait_for<F>(mut predicate: F, description: &str) -> Duration
where
    F: FnMut() -> bool,
{
    let started = Instant::now();
    for _ in 0..400 {
        if predicate() {
            return started.elapsed();
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for {description}");
}

fn pending_count(paths: &KairoPaths, agent_id: &str) -> i64 {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    connection
        .query_row(
            "SELECT COUNT(*) FROM events WHERE agent_id = ?1 AND status = 'pending'",
            rusqlite::params![agent_id],
            |row| row.get(0),
        )
        .expect("count pending events")
}

fn clear_pending_events(paths: &KairoPaths, agent_id: &str) {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    connection
        .execute(
            "DELETE FROM events WHERE agent_id = ?1 AND status = 'pending'",
            rusqlite::params![agent_id],
        )
        .expect("clear pending events");
}

fn attachment_count(paths: &KairoPaths, agent_id: &str) -> i64 {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    connection
        .query_row(
            "SELECT COUNT(*) FROM session_attachments WHERE agent_id = ?1",
            rusqlite::params![agent_id],
            |row| row.get(0),
        )
        .expect("count attachments")
}

fn enabled_config_schedules(paths: &KairoPaths, agent_id: &str) -> i64 {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    connection
        .query_row(
            "SELECT COUNT(*) FROM schedules WHERE agent_id = ?1 AND id LIKE 'cfg:%' AND enabled = 1",
            rusqlite::params![agent_id],
            |row| row.get(0),
        )
        .expect("count config schedules")
}

fn start_sleep() -> Child {
    Command::new("sleep")
        .arg("300")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn sleep")
}

async fn kill_sleep(mut child: Child) {
    let _ = child.kill().await;
    let _ = child.wait().await;
}

#[tokio::test]
async fn install_writes_skills_and_initializes_home_idempotently() {
    let dir = short_tempdir("ks9a");
    let home = KairoPaths::from_home(dir.path().join("h"));
    let target = dir.path().join("skills");

    let first = assert_success(
        run_kairo(
            home.home(),
            &[
                "install",
                "--client",
                "all",
                "--dir",
                target.to_str().expect("utf8"),
            ],
            &[],
        )
        .await,
    );
    let skill = target.join("kairo/SKILL.md");
    assert!(first.contains(&format!("installed {}", skill.display())));
    let content = fs::read_to_string(&skill).expect("read installed skill");
    assert!(content.contains("name: kairo"));
    assert!(content.contains("kairo attach <id>"));
    assert!(home.config_file().is_file());
    assert!(home.agents_dir().join("example/agent.toml").is_file());

    let second = assert_success(
        run_kairo(
            home.home(),
            &[
                "install",
                "--client",
                "claude",
                "--dir",
                target.to_str().expect("utf8"),
            ],
            &[],
        )
        .await,
    );
    assert!(second.contains("installed"));
    assert_eq!(
        fs::read_to_string(&skill).expect("read installed skill"),
        content
    );
}

struct BackgroundGuard {
    pid: Option<i64>,
}

impl Drop for BackgroundGuard {
    fn drop(&mut self) {
        if let Some(pid) = self.pid {
            if pid > 1 {
                let _ = nix::sys::signal::kill(
                    nix::unistd::Pid::from_raw(pid as i32),
                    nix::sys::signal::Signal::SIGKILL,
                );
            }
        }
    }
}

#[tokio::test]
async fn daemon_background_status_and_stop_lifecycle() {
    let dir = short_tempdir("ks9b");
    let paths = init_home(&dir).await;

    let started =
        assert_success(run_kairo(paths.home(), &["daemon", "start", "--background"], &[]).await);
    let pid = started
        .split_whitespace()
        .find_map(|part| part.strip_prefix("pid="))
        .and_then(|pid| pid.parse::<i64>().ok());
    let _guard = BackgroundGuard { pid };

    let status = assert_success(run_kairo(paths.home(), &["daemon", "status"], &[]).await);
    assert!(status.contains("daemon status=running"), "output: {status}");

    let stopped = assert_success(run_kairo(paths.home(), &["daemon", "stop"], &[]).await);
    assert!(stopped.contains("daemon stopped"), "output: {stopped}");
    assert!(!paths.socket_file().exists());

    let missing = run_kairo(paths.home(), &["daemon", "status"], &[]).await;
    assert!(!missing.status.success());
}

#[tokio::test]
async fn agent_create_hot_reloads_role_and_schedules_and_delete_cleans_up() {
    let dir = short_tempdir("ks9c");
    let paths = init_home(&dir).await;
    let daemon = start_daemon(&paths).await;

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "agent",
                "create",
                "reviewer",
                "--role",
                "You are a meticulous reviewer.",
                "--pulse",
                "* * * * * *",
                "--pulse-reason",
                "review pulse",
                "--always-on",
            ],
            &[],
        )
        .await,
    );

    let list = assert_success(run_kairo(paths.home(), &["agent", "list"], &[]).await);
    assert!(list.contains("reviewer  active"), "output: {list}");

    let first = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "reviewer", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    assert!(first.contains("# Role"), "output: {first}");
    assert!(
        first.contains("You are a meticulous reviewer."),
        "output: {first}"
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "reviewer",
                "finish",
                "--status",
                "done",
                "--summary",
                "reviewed",
            ],
            &[],
        )
        .await,
    );

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "agent",
                "role",
                "reviewer",
                "--set",
                "You review security-sensitive changes.",
            ],
            &[],
        )
        .await,
    );
    let second = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "reviewer", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    assert!(
        second.contains("You review security-sensitive changes."),
        "output: {second}"
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "reviewer",
                "finish",
                "--status",
                "done",
                "--summary",
                "reviewed again",
            ],
            &[],
        )
        .await,
    );

    wait_for(
        || enabled_config_schedules(&paths, "reviewer") == 1,
        "config pulse sync",
    )
    .await;
    assert_success(run_kairo(paths.home(), &["agent", "delete", "reviewer"], &[]).await);
    assert!(!paths.agent_config_file("reviewer").exists());
    wait_for(
        || enabled_config_schedules(&paths, "reviewer") == 0,
        "cfg schedule disable after delete",
    )
    .await;

    let list = assert_success(run_kairo(paths.home(), &["agent", "list"], &[]).await);
    assert!(!list.contains("reviewer"), "output: {list}");

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn attach_tracks_live_pid_stops_when_session_closes_and_resumes_with_context() {
    let dir = short_tempdir("ks9d");
    let paths = init_home(&dir).await;
    let daemon = start_daemon(&paths).await;

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "agent",
                "create",
                "worker",
                "--role",
                "You are the onboarding worker.",
                "--pulse",
                "* * * * * *",
                "--pulse-reason",
                "worker pulse",
            ],
            &[],
        )
        .await,
    );

    tokio::time::sleep(Duration::from_millis(1200)).await;
    let list = assert_success(run_kairo(paths.home(), &["agent", "list"], &[]).await);
    assert!(list.contains("worker  offline"), "output: {list}");
    assert_eq!(
        pending_count(&paths, "worker"),
        0,
        "an offline agent must not enqueue cron pulses"
    );

    let first_sleep = start_sleep();
    let first_pid = first_sleep.id().expect("sleep pid");
    let attached = assert_success(
        run_kairo(
            paths.home(),
            &["attach", "worker", "--pid", &first_pid.to_string()],
            &[],
        )
        .await,
    );
    assert!(
        attached.contains(&format!("attached agent=worker pid={first_pid}")),
        "output: {attached}"
    );
    assert!(attached.contains("# Role"), "output: {attached}");
    assert!(
        attached.contains("You are the onboarding worker."),
        "output: {attached}"
    );
    assert!(attached.contains("# Next Step"), "output: {attached}");
    let list = assert_success(run_kairo(paths.home(), &["agent", "list"], &[]).await);
    assert!(list.contains("worker  online"), "output: {list}");

    let claimed = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "worker", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    assert!(claimed.contains("run_id="), "output: {claimed}");

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "mem",
                "--agent",
                "worker",
                "put",
                "--kind",
                "fact",
                "worker learned the pipeline",
            ],
            &[],
        )
        .await,
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "worker",
                "finish",
                "--status",
                "done",
                "--summary",
                "processed the pulse",
            ],
            &[],
        )
        .await,
    );

    kill_sleep(first_sleep).await;
    wait_for(
        || attachment_count(&paths, "worker") == 0,
        "dead session pruning",
    )
    .await;
    let list = assert_success(run_kairo(paths.home(), &["agent", "list"], &[]).await);
    assert!(list.contains("worker  offline"), "output: {list}");

    clear_pending_events(&paths, "worker");
    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "worker", "--type", "message"],
            &[],
        )
        .await,
    );
    wait_for(
        || pending_count(&paths, "worker") == 1,
        "external pending event",
    )
    .await;
    tokio::time::sleep(Duration::from_millis(1200)).await;
    assert_eq!(
        pending_count(&paths, "worker"),
        1,
        "offline pulses must not add events"
    );

    let second_sleep = start_sleep();
    let second_pid = second_sleep.id().expect("sleep pid");
    let resumed = assert_success(
        run_kairo(
            paths.home(),
            &["attach", "worker", "--pid", &second_pid.to_string()],
            &[],
        )
        .await,
    );
    assert!(resumed.contains("pending=1"), "output: {resumed}");
    assert!(
        resumed.contains("You are the onboarding worker."),
        "output: {resumed}"
    );
    assert!(resumed.contains("processed the pulse"), "output: {resumed}");
    assert!(
        resumed.contains("worker learned the pipeline"),
        "output: {resumed}"
    );

    kill_sleep(second_sleep).await;
    stop_daemon(daemon).await;
}

#[tokio::test]
async fn admin_gate_blocks_onboarding_and_attach_with_run_token() {
    let dir = short_tempdir("ks9e");
    let paths = init_home(&dir).await;
    let target = dir.path().join("skills");
    let target = target.to_str().expect("utf8");

    for args in [
        vec!["install", "--dir", target],
        vec!["daemon", "status"],
        vec!["daemon", "stop"],
        vec!["agent", "create", "blocked"],
        vec!["agent", "role", "example", "--set", "blocked"],
        vec!["agent", "delete", "example"],
        vec!["agent", "pause", "example"],
        vec!["agent", "resume", "example"],
        vec!["attach", "example"],
        vec!["detach", "example"],
    ] {
        let output = run_kairo(paths.home(), &args, &[("KAIRO_RUN_TOKEN", "rt_agent")]).await;
        let message = assert_failure(output);
        assert!(
            message.contains("administrative command blocked"),
            "args {args:?}: {message}"
        );
    }

    assert_success(
        run_kairo(
            paths.home(),
            &["agent", "list"],
            &[("KAIRO_RUN_TOKEN", "rt_agent")],
        )
        .await,
    );
}
