#![cfg(unix)]

use std::fs;
use std::path::Path;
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
    let started = std::time::Instant::now();
    for _ in 0..400 {
        if predicate() {
            return started.elapsed();
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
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

fn watcher_last_checked(paths: &KairoPaths, watcher_id: &str) -> Option<i64> {
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    connection
        .query_row(
            "SELECT last_checked_at FROM watchers WHERE id = ?1",
            rusqlite::params![watcher_id],
            |row| row.get(0),
        )
        .ok()
        .flatten()
}

fn write_agent(paths: &KairoPaths, agent_id: &str, session: &str) {
    let dir = paths.agents_dir().join(agent_id);
    fs::create_dir_all(&dir).expect("create agent dir");
    fs::write(
        dir.join("agent.toml"),
        format!(
            "[agent]\nid = \"{agent_id}\"\nmode = \"active\"\n\
             workspace = \"workspaces/{agent_id}\"\ntimezone = \"local\"\nskills = []\n\n\
             [session]\n{session}\n\n\
             [budget]\nmax_usd_per_day = 10.0\nmax_wakeups_chain = 3\ncooldown_secs = 0\n"
        ),
    )
    .expect("write agent.toml");
}

#[tokio::test]
async fn install_writes_the_skill_to_all_five_client_directories() {
    let dir = short_tempdir("kp1");
    let home = dir.path().join("h");
    let user_home = dir.path().join("user-home");
    fs::create_dir_all(&user_home).expect("create user home");
    let user_home_text = user_home.to_str().expect("user home utf8");

    let output = assert_success(
        run_kairo(
            &home,
            &["install", "--client", "all"],
            &[("HOME", user_home_text)],
        )
        .await,
    );

    let targets = [
        user_home.join(".claude/skills/kairo/SKILL.md"),
        user_home.join(".codex/skills/kairo/SKILL.md"),
        user_home.join(".gemini/config/skills/kairo/SKILL.md"),
        user_home.join(".config/opencode/skills/kairo/SKILL.md"),
        user_home.join(".agents/skills/kairo/SKILL.md"),
    ];
    for target in &targets {
        assert!(
            output.contains(&format!("installed {}", target.display())),
            "output: {output}"
        );
        let content = fs::read_to_string(target).expect("read installed skill");
        assert!(content.contains("name: kairo"));
    }
    assert!(home.join("config.toml").is_file());
}

#[tokio::test]
async fn partner_flow_creates_threads_shows_context_and_closes_work() {
    let dir = short_tempdir("kp2");
    let paths = init_home(&dir).await;
    let daemon = start_daemon(&paths).await;

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "agent",
                "create",
                "partner",
                "--role",
                "You are the growth partner.",
                "--every",
                "45m..90m",
                "--active-hours",
                "08:30-20:00",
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
                "partner",
                "--set",
                "You are the growth partner.",
            ],
            &[],
        )
        .await,
    );

    let thread = assert_success(
        run_kairo(
            paths.home(),
            &[
                "thread",
                "--agent",
                "partner",
                "add",
                "--title",
                "Ship v0.2",
                "--priority",
                "high",
                "--next-step",
                "write partner tests",
            ],
            &[],
        )
        .await,
    );
    let thread_id = thread
        .split_whitespace()
        .find_map(|part| part.strip_prefix("id="))
        .expect("thread id");

    let listed_threads = assert_success(
        run_kairo(paths.home(), &["thread", "--agent", "partner", "list"], &[]).await,
    );
    assert!(
        listed_threads.contains("Ship v0.2"),
        "thread list: {listed_threads}"
    );

    let attached_json = assert_success(
        run_kairo(
            paths.home(),
            &[
                "attach",
                "partner",
                "--pid",
                &std::process::id().to_string(),
                "--json",
            ],
            &[],
        )
        .await,
    );
    let attached_value: serde_json::Value =
        serde_json::from_str(&attached_json).expect("attach json");
    assert!(attached_value.get("threads").is_some());
    assert!(attached_value.get("wake").is_some());

    let attached = assert_success(
        run_kairo(
            paths.home(),
            &[
                "attach",
                "partner",
                "--pid",
                &std::process::id().to_string(),
            ],
            &[],
        )
        .await,
    );
    for section in [
        "# Now",
        "# Role",
        "# Open Threads",
        "# Active Schedules",
        "# Next Step",
    ] {
        assert!(
            attached.contains(section),
            "attach missing {section}: {attached}"
        );
    }
    assert!(attached.contains("Ship v0.2"), "attach: {attached}");
    assert!(attached.contains("cfg:partner:pulse"), "attach: {attached}");
    assert!(attached.contains("wake="), "attach: {attached}");

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "partner", "--type", "message"],
            &[],
        )
        .await,
    );
    let claimed =
        assert_success(run_kairo(paths.home(), &["next", "--agent", "partner"], &[]).await);
    for section in ["# Now", "# Open Threads", "# Active Watchers & Rhythm"] {
        assert!(claimed.contains(section), "prompt missing {section}");
    }
    assert!(claimed.contains("Ship v0.2"), "prompt missing thread");

    let ipc_threads = assert_success(
        run_kairo(
            paths.home(),
            &["thread", "--agent", "partner", "list", "--all"],
            &[],
        )
        .await,
    );
    assert!(
        ipc_threads.contains("Ship v0.2"),
        "IPC thread list: {ipc_threads}"
    );

    let updated = assert_success(
        run_kairo(
            paths.home(),
            &[
                "thread",
                "--agent",
                "partner",
                "update",
                thread_id,
                "--status",
                "waiting",
                "--next-step",
                "review the draft",
            ],
            &[],
        )
        .await,
    );
    assert!(updated.contains("status=updated"), "update: {updated}");

    let closed = assert_success(
        run_kairo(
            paths.home(),
            &["thread", "--agent", "partner", "close", thread_id],
            &[],
        )
        .await,
    );
    assert!(closed.contains("status=closed"), "close: {closed}");

    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "partner",
                "finish",
                "--status",
                "done",
                "--summary",
                "partner cycle complete",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn watchers_emit_once_after_a_real_change_and_block_the_admin_gate() {
    let dir = short_tempdir("kp3");
    let paths = init_home(&dir).await;
    let sentinel = dir.path().join("sentinel.txt");
    fs::write(&sentinel, "one").expect("write sentinel");
    write_agent(
        &paths,
        "watcher",
        "delivery = \"pull\"\nlease_secs = 60\nrequire_attach = false\n",
    );
    let daemon = start_daemon(&paths).await;

    let added = assert_success(
        run_kairo(
            paths.home(),
            &[
                "watch",
                "add",
                "watcher",
                "--id",
                "lead-flow",
                "--cmd",
                &format!("cat '{}'", sentinel.display()),
                "--every",
                "10s",
                "--mode",
                "on_change",
                "--reason",
                "lead flow health",
            ],
            &[],
        )
        .await,
    );
    assert!(added.contains("status=watching"), "watch add: {added}");

    let baseline = wait_for(
        || watcher_last_checked(&paths, "lead-flow").is_some(),
        "watcher baseline",
    )
    .await;
    assert!(
        baseline <= Duration::from_secs(15),
        "baseline: {baseline:?}"
    );
    assert_eq!(
        pending_count(&paths, "watcher"),
        0,
        "baseline must stay quiet"
    );

    fs::write(&sentinel, "two").expect("change sentinel");
    wait_for(
        || pending_count(&paths, "watcher") > 0,
        "watcher change event",
    )
    .await;

    let claimed = assert_success(
        run_kairo(
            paths.home(),
            &["wait", "--agent", "watcher", "--timeout", "5s"],
            &[],
        )
        .await,
    );
    assert!(claimed.contains("two"), "watch event excerpt: {claimed}");

    let run_token = fs::read_to_string(paths.session_token_file("watcher"))
        .expect("read session token")
        .trim()
        .to_string();
    let ipc_watchers = assert_success(
        run_kairo(
            paths.home(),
            &[
                "--run-token",
                &run_token,
                "watch",
                "list",
                "--agent",
                "watcher",
            ],
            &[],
        )
        .await,
    );
    assert!(
        ipc_watchers.contains("lead-flow"),
        "IPC watch list: {ipc_watchers}"
    );
    assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "watcher",
                "finish",
                "--status",
                "done",
                "--summary",
                "handled watcher",
            ],
            &[],
        )
        .await,
    );

    let first_check = watcher_last_checked(&paths, "lead-flow").expect("first check");
    wait_for(
        || watcher_last_checked(&paths, "lead-flow").is_some_and(|last| last > first_check),
        "next watcher check",
    )
    .await;
    assert_eq!(
        pending_count(&paths, "watcher"),
        0,
        "unchanged output must not emit again"
    );

    let blocked = run_kairo(
        paths.home(),
        &[
            "watch", "add", "watcher", "--cmd", "true", "--every", "10s", "--reason", "blocked",
        ],
        &[("KAIRO_RUN_TOKEN", "rt_agent")],
    )
    .await;
    assert!(
        assert_failure(blocked).contains("administrative command blocked"),
        "watch add must be admin-only"
    );

    let db_watchers = assert_success(
        run_kairo(paths.home(), &["watch", "list", "--agent", "watcher"], &[]).await,
    );
    assert!(
        db_watchers.contains("lead-flow"),
        "watch list: {db_watchers}"
    );

    let removed =
        assert_success(run_kairo(paths.home(), &["watch", "remove", "lead-flow"], &[]).await);
    assert!(
        removed.contains("status=removed"),
        "watch remove: {removed}"
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn attach_prefers_the_configured_wake_command_over_detection() {
    let dir = short_tempdir("kp7");
    let paths = init_home(&dir).await;
    write_agent(
        &paths,
        "lease",
        "delivery = \"wake\"\nwake_cmd = \"echo configured\"\nlease_secs = 60\n\
         require_attach = true\n",
    );

    let attached = assert_success(
        run_kairo(
            paths.home(),
            &["attach", "lease", "--pid", &std::process::id().to_string()],
            &[("OPENCODE_SESSION_ID", "sess_1")],
        )
        .await,
    );
    assert!(attached.contains("wake=config"), "attach: {attached}");

    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    let wake_cmd: Option<String> = connection
        .query_row(
            "SELECT wake_cmd FROM session_attachments WHERE agent_id = 'lease'",
            [],
            |row| row.get(0),
        )
        .expect("attachment wake command");
    assert_eq!(wake_cmd, None);
}

#[tokio::test]
async fn attached_live_session_keeps_the_run_lease_alive() {
    let dir = short_tempdir("kp4");
    let paths = init_home(&dir).await;
    write_agent(
        &paths,
        "lease",
        "delivery = \"pull\"\nlease_secs = 10\nrequire_attach = true\n",
    );
    let daemon = start_daemon(&paths).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["attach", "lease", "--pid", &std::process::id().to_string()],
            &[],
        )
        .await,
    );
    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "lease", "--type", "message"],
            &[],
        )
        .await,
    );
    assert_success(run_kairo(paths.home(), &["next", "--agent", "lease"], &[]).await);

    tokio::time::sleep(Duration::from_secs(12)).await;

    let finished = assert_success(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "lease",
                "finish",
                "--status",
                "done",
                "--summary",
                "kept alive",
            ],
            &[],
        )
        .await,
    );
    assert!(finished.contains("status=done"), "finish: {finished}");

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn detached_session_lease_expires_and_run_finish_fails() {
    let dir = short_tempdir("kp6");
    let paths = init_home(&dir).await;
    write_agent(
        &paths,
        "lease",
        "delivery = \"pull\"\nlease_secs = 10\nrequire_attach = true\n",
    );
    let daemon = start_daemon(&paths).await;

    let mut sleep = Command::new("sleep")
        .arg("60")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .expect("spawn sleep");
    let pid = sleep.id().expect("sleep pid");
    assert_success(
        run_kairo(
            paths.home(),
            &["attach", "lease", "--pid", &pid.to_string()],
            &[],
        )
        .await,
    );
    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "lease", "--type", "message"],
            &[],
        )
        .await,
    );

    let _ = sleep.kill().await;
    let _ = sleep.wait().await;
    assert_success(run_kairo(paths.home(), &["next", "--agent", "lease"], &[]).await);

    tokio::time::sleep(Duration::from_secs(12)).await;

    let finished = assert_failure(
        run_kairo(
            paths.home(),
            &[
                "run",
                "--agent",
                "lease",
                "finish",
                "--status",
                "done",
                "--summary",
                "too late",
            ],
            &[],
        )
        .await,
    );
    assert!(
        finished.contains("lease_expired"),
        "finish should report lease_expired: {finished}"
    );

    stop_daemon(daemon).await;
}

#[tokio::test]
async fn human_time_schedules_accept_in_at_and_between_with_readable_listing() {
    let dir = short_tempdir("kp5");
    let paths = init_home(&dir).await;
    let daemon = start_daemon(&paths).await;

    assert_success(
        run_kairo(
            paths.home(),
            &["emit", "--agent", "example", "--type", "message"],
            &[],
        )
        .await,
    );
    assert_success(run_kairo(paths.home(), &["next", "--agent", "example"], &[]).await);

    for args in [
        vec![
            "schedule", "--agent", "example", "add", "--in", "1h30m", "--type", "timer",
            "--reason", "in",
        ],
        vec![
            "schedule",
            "--agent",
            "example",
            "add",
            "--at",
            "tomorrow 09:00",
            "--type",
            "timer",
            "--reason",
            "at",
        ],
        vec![
            "schedule",
            "--agent",
            "example",
            "add",
            "--between",
            "09:00..12:00",
            "--type",
            "timer",
            "--reason",
            "between",
        ],
        vec![
            "schedule",
            "--agent",
            "example",
            "add",
            "--cron",
            "0 9 * * *",
            "--type",
            "timer",
            "--reason",
            "cron",
        ],
    ] {
        let output = assert_success(run_kairo(paths.home(), &args, &[]).await);
        assert!(output.contains("next_run_at="), "schedule add: {output}");
    }

    let listed = assert_success(
        run_kairo(
            paths.home(),
            &["schedule", "--agent", "example", "list"],
            &[],
        )
        .await,
    );
    assert!(listed.contains("NEXT_RUN"), "list: {listed}");
    assert!(
        !listed.contains("next_run_at="),
        "list must be human readable"
    );
    assert!(
        listed.matches(" (in ").count() >= 4,
        "list should contain relative times: {listed}"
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
                "scheduled follow-ups",
            ],
            &[],
        )
        .await,
    );

    stop_daemon(daemon).await;
}
