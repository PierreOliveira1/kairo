#![cfg(unix)]

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use clap::Parser;
use kairo_cli::cli::Cli;
use kairo_cli::daemon::Daemon;
use kairo_cli::hygiene::run_memory_hygiene;
use kairo_cli::init::init_home;
use kairo_cli::run_cli;
use kairo_core::{
    load_all_agents, load_global_config, load_runners_config, now_epoch_ms, utc_start_of_day_ms,
    EventStatus, KairoPaths, MemoryKind, NewEvent, RunStage, RunStatus,
};
use kairo_db::{DbHandle, EmitResult, NewMemory, NewStandaloneRun};
use kairo_vault::Vault;
use rusqlite::{params, Connection};
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PASSPHRASE: &str = "e2e-passphrase-f4";
const CHEAP_SECRET: &str = "cheap-key-42";

static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn env_lock() -> tokio::sync::MutexGuard<'static, ()> {
    let guard = ENV_LOCK.lock().await;
    env::remove_var("KAIRO_RUN_TOKEN");
    env::remove_var("KAIRO_VAULT_PASSPHRASE");
    env::remove_var("KAIRO_VAULT_KEY_FILE");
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
        .prefix("ks4")
        .tempdir_in("/tmp")
        .expect("short tempdir in /tmp")
}

async fn init_home_for_test(dir: &TempDir) -> KairoPaths {
    let paths = KairoPaths::from_home(dir.path().join("h"));
    init_home(&paths).await.expect("initialize home");
    paths
}

// Runner-written files stay in the agent workspace so Landlock allows them.
fn runner_artifacts_dir(paths: &KairoPaths) -> PathBuf {
    let dir = paths.workspaces_dir().join("example");
    fs::create_dir_all(&dir).expect("create runner artifacts workspace");
    dir
}

fn write_daemon_config(paths: &KairoPaths, max_concurrent_runs: usize, hygiene_cron: Option<&str>) {
    let cron = hygiene_cron
        .map(|expr| format!("hygiene_cron = \"{expr}\"\n"))
        .unwrap_or_default();
    fs::write(
        paths.config_file(),
        format!(
            "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 5\n\
             max_concurrent_runs = {max_concurrent_runs}\nlog_format = \"pretty\"\n\
             max_tool_output_bytes = 4096\n{cron}"
        ),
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

fn write_runners_config(paths: &KairoPaths, cli_runner: &Path, cheap_url: Option<&str>) {
    let cheap = cheap_url
        .map(|url| {
            format!(
                "\n[runners.cheap]\nkind = \"openai_compat\"\nbase_url = \"{url}\"\n\
                 api_key_secret = \"CHEAP_KEY\"\nmodel = \"cheap\"\n\
                 price_in_per_mtok = 2.0\nprice_out_per_mtok = 8.0\n"
            )
        })
        .unwrap_or_default();

    fs::write(
        paths.runners_file(),
        format!(
            "[runners.mock]\nkind = \"cli\"\ncommand = \"{}\"\nargs = []\n\
             usage_parser = \"claude_stream_json\"\nenv_passthrough = []\n{cheap}",
            cli_runner.display()
        ),
    )
    .expect("write runners.toml");
}

struct AgentOptions {
    triage_runner: Option<String>,
    prefilter_cmd: Option<String>,
    max_usd_per_run: f64,
    max_usd_per_day: f64,
    cooldown_secs: u64,
    max_wakeups_chain: u32,
    hooks: String,
    tools: String,
}

impl Default for AgentOptions {
    fn default() -> Self {
        Self {
            triage_runner: None,
            prefilter_cmd: None,
            max_usd_per_run: 1.0,
            max_usd_per_day: 5.0,
            cooldown_secs: 0,
            max_wakeups_chain: 3,
            hooks: String::new(),
            tools: String::new(),
        }
    }
}

fn write_agent_config(paths: &KairoPaths, options: &AgentOptions) {
    let triage = match &options.triage_runner {
        Some(runner) => {
            let prefilter = options
                .prefilter_cmd
                .as_ref()
                .map(|cmd| format!("prefilter_cmd = \"{cmd}\"\n"))
                .unwrap_or_default();
            format!("[triage]\nrunner = \"{runner}\"\n{prefilter}\n")
        }
        None => String::new(),
    };

    fs::write(
        paths.agents_dir().join("example").join("agent.toml"),
        format!(
            r#"[agent]
id = "example"
mode = "supervised"
workspace = "workspaces/example"
skills = []

[budget]
max_usd_per_run = {}
max_usd_per_day = {}
max_wakeups_chain = {}
timeout_secs = 30
cooldown_secs = {}

{triage}[runner]
default = "mock"
max_turns = 10

{}{}"#,
            options.max_usd_per_run,
            options.max_usd_per_day,
            options.max_wakeups_chain,
            options.cooldown_secs,
            options.hooks,
            options.tools,
        ),
    )
    .expect("write agent.toml");
}

fn result_line(total_cost_usd: f64) -> String {
    format!(
        r#"{{"type":"result","usage":{{"input_tokens":1,"cache_read_input_tokens":0,"output_tokens":1}},"total_cost_usd":{total_cost_usd}}}"#
    )
}

fn sentinel_runner_body(sentinel: &Path, result: &str) -> String {
    format!(
        "#!/bin/sh\nprintf 'run\\n' >> '{}'\nprintf '%s\\n' '{}'\n",
        sentinel.display(),
        result
    )
}

fn slow_runner_body(sentinel: &Path, result: &str) -> String {
    format!(
        "#!/bin/sh\nsleep 0.3\nprintf 'run\\n' >> '{}'\nprintf '%s\\n' '{}'\n",
        sentinel.display(),
        result
    )
}

fn big_runner_body(log: &Path, result: &str) -> String {
    format!(
        r#"#!/bin/sh
OUT=$(my-tool big 2>&1); CODE=$?
printf 'big_code=%s\nbig_out=%s\n' "$CODE" "$OUT" >> '{}'
printf '%s\n' '{}'
"#,
        log.display(),
        result
    )
}

fn big_tool_body() -> &'static str {
    "#!/bin/sh\ndd if=/dev/zero bs=1024 count=10 2>/dev/null | tr '\\000' 'A'\n"
}

fn create_vault(paths: &KairoPaths) {
    let mut vault = Vault::init(&paths.vault_file(), PASSPHRASE).expect("initialize vault");
    vault
        .set("CHEAP_KEY", CHEAP_SECRET)
        .expect("store triage key");
}

fn vault_key_guard(dir: &Path) -> EnvGuard {
    use std::os::unix::fs::PermissionsExt;

    let path = dir.join("vault.key");
    fs::write(&path, format!("{PASSPHRASE}\n")).expect("write key file");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("chmod key file");
    EnvGuard::set("KAIRO_VAULT_KEY_FILE", &path)
}

async fn emit_event(db: &DbHandle, dedup: &str, entity_id: &str, wakeup_depth: i64) -> String {
    match db
        .emit_event(NewEvent {
            agent_id: "example".to_string(),
            event_type: "message".to_string(),
            entity_id: Some(entity_id.to_string()),
            dedup_key: Some(dedup.to_string()),
            payload_json: r#"{"text":"hi"}"#.to_string(),
            priority: 50,
            wakeup_depth,
            available_at: now_epoch_ms(),
        })
        .await
        .expect("emit event")
    {
        EmitResult::Inserted { id } => id,
        EmitResult::Deduplicated => panic!("event '{dedup}' should not deduplicate"),
    }
}

async fn run_once(paths: &KairoPaths) -> usize {
    Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .with_kairo_bin(kairo_bin())
        .run_once()
        .await
        .expect("daemon pass")
}

fn kairo_bin() -> PathBuf {
    PathBuf::from(env!("CARGO_BIN_EXE_kairo"))
}

fn read_text(path: &Path) -> String {
    fs::read_to_string(path).expect("read file")
}

fn read_json(path: &Path) -> serde_json::Value {
    serde_json::from_str(&read_text(path)).expect("hook JSON")
}

async fn sleep_until_ms(deadline: i64) {
    let now = now_epoch_ms();
    if deadline > now {
        let delta = u64::try_from(deadline - now).unwrap_or(0);
        tokio::time::sleep(std::time::Duration::from_millis(delta + 50)).await;
    }
}

fn enable_hygiene_runner(paths: &KairoPaths, runner: &str) {
    let mut config = fs::read_to_string(paths.config_file()).expect("read config");
    config.push_str(&format!("hygiene_runner = \"{runner}\"\n"));
    fs::write(paths.config_file(), config).expect("write hygiene_runner");
}

async fn run_cli_args(paths: &KairoPaths, args: &[&str]) -> anyhow::Result<()> {
    let home = paths.home().to_str().expect("home is UTF-8");
    let mut argv = vec!["kairo", "--home", home];
    argv.extend_from_slice(args);
    let cli = Cli::try_parse_from(argv).expect("valid CLI");
    run_cli(cli).await.map(|_| ())
}

struct MockHttp {
    base_url: String,
    hits: Arc<AtomicUsize>,
}

async fn start_mock_http(body: String) -> MockHttp {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let address = listener.local_addr().expect("local address");
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);

    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let body = body.clone();
            let counter = Arc::clone(&counter);
            tokio::spawn(async move {
                if read_http_request(&mut stream).await.is_err() {
                    return;
                }
                counter.fetch_add(1, Ordering::SeqCst);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });

    MockHttp {
        base_url: format!("http://{address}"),
        hits,
    }
}

async fn read_http_request(stream: &mut tokio::net::TcpStream) -> std::io::Result<()> {
    let mut buffer = Vec::new();
    let mut chunk = [0u8; 4096];

    let header_end = loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Ok(());
        }
        buffer.extend_from_slice(&chunk[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };

    let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let content_length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);

    while buffer.len() < header_end + content_length {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&chunk[..read]);
    }

    Ok(())
}

fn completion_body(content: &str) -> String {
    serde_json::json!({
        "choices": [{"message": {"role": "assistant", "content": content}}],
        "usage": {
            "prompt_tokens": 100,
            "prompt_tokens_details": {"cached_tokens": 0},
            "completion_tokens": 10,
        },
    })
    .to_string()
}

fn triage_body(json: &str) -> String {
    completion_body(json)
}

async fn runs_for_agent(db: &DbHandle) -> Vec<kairo_core::RunRecord> {
    db.list_runs(Some("example".to_string()), 50)
        .await
        .expect("list runs")
}

fn tool_config(tool_script: &Path) -> String {
    format!(
        r#"[tools.my-tool]
real_bin = "{}"

[[policy]]
cmd = "my-tool big"
effect = "allow"
read_only = true
"#,
        tool_script.display()
    )
}

#[tokio::test]
async fn triage_ignore_skips_the_cli_runner_and_records_the_triage_run() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let mock = start_mock_http(triage_body(
        r#"{"decision":"ignore","reason":"noise without action"}"#,
    ))
    .await;
    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    write_agent_config(
        &paths,
        &AgentOptions {
            triage_runner: Some("cheap".to_string()),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "triage-ignore", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(!sentinel.exists(), "the CLI runner must not run on ignore");
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Ignored);

    let runs = runs_for_agent(&db).await;
    let triage = runs
        .iter()
        .find(|run| run.stage == RunStage::Triage)
        .expect("triage run recorded");
    assert_eq!(triage.status, RunStatus::Done);
    assert_eq!(triage.tokens_in, 100);
    assert_eq!(triage.tokens_out, 10);
    assert!(
        (triage.cost_usd - 0.000_28).abs() < 1e-12,
        "cost: {}",
        triage.cost_usd
    );
    assert_eq!(mock.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn triage_defer_requeues_the_event_without_running_the_cli() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let mock = start_mock_http(triage_body(
        r#"{"decision":"defer","defer_minutes":5,"reason":"wait for the customer"}"#,
    ))
    .await;
    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    write_agent_config(
        &paths,
        &AgentOptions {
            triage_runner: Some("cheap".to_string()),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "triage-defer", "lead:1", 0).await;
    let before = now_epoch_ms();

    assert_eq!(run_once(&paths).await, 1);

    assert!(!sentinel.exists(), "the CLI runner must not run on defer");
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Pending);
    assert!(
        event.available_at >= before + 5 * 60_000,
        "available_at={} before={before}",
        event.available_at
    );

    let runs = runs_for_agent(&db).await;
    assert!(runs.iter().any(|run| run.stage == RunStage::Triage));
    assert!(
        !runs
            .iter()
            .any(|run| run.stage == RunStage::Execute && run.status == RunStatus::Done),
        "no execute runner may have run"
    );
    assert_eq!(mock.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn triage_escalate_ignores_an_unauthorized_runner_and_uses_the_default() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let mock = start_mock_http(triage_body(
        r#"{"decision":"escalate","runner":"evil-runner","reason":"needs tools"}"#,
    ))
    .await;
    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    write_agent_config(
        &paths,
        &AgentOptions {
            triage_runner: Some("cheap".to_string()),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "triage-escalate", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(
        sentinel.exists(),
        "the default runner must execute after escalation"
    );
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Done);

    let runs = runs_for_agent(&db).await;
    let execute = runs
        .iter()
        .find(|run| run.stage == RunStage::Execute && run.status == RunStatus::Done)
        .expect("execute run completed");
    assert_eq!(execute.runner_name, "mock");
    assert!(
        !runs.iter().any(|run| run.runner_name == "evil-runner"),
        "an unauthorized runner must not be used"
    );
}

#[tokio::test]
async fn prefilter_exit_10_ignores_the_event_without_touching_the_http_mock() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let mock = start_mock_http(triage_body(
        r#"{"decision":"execute_fast","response":"should not happen"}"#,
    ))
    .await;
    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));

    write_agent_config(
        &paths,
        &AgentOptions {
            triage_runner: Some("cheap".to_string()),
            prefilter_cmd: Some("exit 10".to_string()),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "prefilter-ignore", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(!sentinel.exists(), "the CLI runner must not run");
    assert_eq!(
        mock.hits.load(Ordering::SeqCst),
        0,
        "prefilter ignore must not call the LLM"
    );

    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Ignored);

    let runs = runs_for_agent(&db).await;
    assert!(
        runs.iter()
            .all(|run| run.stage != RunStage::Triage || run.tokens_in == 0),
        "no triage run with tokens may exist"
    );
    let execute = runs
        .iter()
        .find(|run| run.stage == RunStage::Execute)
        .expect("claimed run");
    assert_eq!(execute.status, RunStatus::Done);
    assert_eq!(execute.summary.as_deref(), Some("ignored by prefilter"));
    assert_eq!(execute.tokens_in, 0);
}

#[tokio::test]
async fn daily_budget_breaker_blocks_the_run_and_fires_the_hook() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);

    let budget_hook = dir.path().join("budget-hook.json");
    write_agent_config(
        &paths,
        &AgentOptions {
            max_usd_per_day: 0.01,
            hooks: format!(
                "[hooks]\non_budget_exceeded = \"cat > '{}'\"\n",
                budget_hook.display()
            ),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    db.record_standalone_run(NewStandaloneRun {
        agent_id: "example".to_string(),
        event_id: None,
        entity_id: None,
        runner_name: "seed".to_string(),
        stage: RunStage::Execute,
        status: RunStatus::Done,
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 0.02,
        summary: Some("seeded cost".to_string()),
        error_text: None,
        started_at: now_epoch_ms(),
        finished_at: now_epoch_ms(),
    })
    .await
    .expect("seed daily cost");

    let event_id = emit_event(&db, "budget-daily", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(
        !sentinel.exists(),
        "the runner must not run with the daily budget exceeded"
    );
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(
        event.status,
        EventStatus::Pending,
        "the event must be preserved until the next day"
    );
    let expected_available_at = utc_start_of_day_ms(now_epoch_ms()).saturating_add(86_400_000);
    assert_eq!(event.available_at, expected_available_at);
    assert!(event.available_at > now_epoch_ms());

    let runs = runs_for_agent(&db).await;
    let deferred = runs
        .iter()
        .find(|run| {
            run.status == RunStatus::Waiting
                && run.stage == RunStage::Triage
                && run
                    .summary
                    .as_deref()
                    .is_some_and(|summary| summary.to_lowercase().contains("budget"))
        })
        .expect("run deferred by the daily budget");
    assert_eq!(deferred.stage, RunStage::Triage);

    let hook = read_json(&budget_hook);
    assert_eq!(hook["event"], "on_budget_exceeded");
    assert_eq!(hook["payload"]["scope"], "daily");
    assert_eq!(hook["payload"]["agent_id"], "example");
    assert!(hook["payload"]["spent_usd"].as_f64().unwrap_or_default() >= 0.02);
}

#[tokio::test]
async fn per_run_budget_breaker_keeps_the_real_cost_and_fires_the_hook() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.5)),
    );
    write_runners_config(&paths, &runner, None);

    let budget_hook = dir.path().join("budget-hook.json");
    write_agent_config(
        &paths,
        &AgentOptions {
            max_usd_per_run: 0.0001,
            hooks: format!(
                "[hooks]\non_budget_exceeded = \"cat > '{}'\"\n",
                budget_hook.display()
            ),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "budget-per-run", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(
        sentinel.exists(),
        "the run executes and the cost is recorded"
    );
    let event = db
        .get_event(event_id.clone())
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Done);

    let runs = runs_for_agent(&db).await;
    let executed = runs
        .iter()
        .find(|run| run.event_id.as_deref() == Some(event_id.as_str()))
        .expect("event run");
    assert_eq!(executed.status, RunStatus::Done);
    assert_eq!(executed.cost_usd, 0.5);

    let hook = read_json(&budget_hook);
    assert_eq!(hook["event"], "on_budget_exceeded");
    assert_eq!(hook["payload"]["scope"], "per_run");
    assert_eq!(hook["payload"]["cost_usd"], 0.5);
    assert_eq!(hook["payload"]["limit_usd"], 0.0001);
}

#[tokio::test]
async fn cooldown_defers_then_releases_the_second_event_after_the_window() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &slow_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);
    write_agent_config(
        &paths,
        &AgentOptions {
            cooldown_secs: 1,
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let first_event = emit_event(&db, "cooldown-1", "lead:1", 0).await;
    let second_event = emit_event(&db, "cooldown-2", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 2);

    assert_eq!(
        read_text(&sentinel).lines().count(),
        1,
        "cooldown must block the second execution"
    );

    let first = db
        .get_event(first_event.clone())
        .await
        .expect("fetch first event")
        .expect("first event exists");
    let second = db
        .get_event(second_event.clone())
        .await
        .expect("fetch second event")
        .expect("second event exists");

    let (executed, deferred) = if first.status == EventStatus::Done {
        (first, second)
    } else {
        assert_eq!(second.status, EventStatus::Done);
        (second, first)
    };
    let _ = executed;
    assert_eq!(deferred.status, EventStatus::Pending);
    assert!(
        deferred.available_at > now_epoch_ms(),
        "available_at={} should be in the future",
        deferred.available_at
    );

    let runs = runs_for_agent(&db).await;
    assert!(
        runs.iter().any(|run| run.status == RunStatus::Waiting
            && run
                .summary
                .as_deref()
                .is_some_and(|summary| summary.to_lowercase().contains("cooldown"))),
        "the deferred run must stay waiting"
    );

    sleep_until_ms(deferred.available_at).await;

    assert_eq!(
        run_once(&paths).await,
        1,
        "the deferred event must be claimable again after the window"
    );
    assert_eq!(
        read_text(&sentinel).lines().count(),
        2,
        "the runner must execute twice, without a self-renewing cooldown"
    );

    let first = db
        .get_event(first_event)
        .await
        .expect("fetch first event again")
        .expect("first event exists");
    let second = db
        .get_event(second_event)
        .await
        .expect("fetch second event again")
        .expect("second event exists");
    assert_eq!(first.status, EventStatus::Done);
    assert_eq!(second.status, EventStatus::Done);
}

#[tokio::test]
async fn wakeup_depth_breaker_escalates_and_does_not_run_the_cli() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);

    let failed_hook = dir.path().join("failed-hook.json");
    let escalation_hook = dir.path().join("escalation-hook.json");
    write_agent_config(
        &paths,
        &AgentOptions {
            max_wakeups_chain: 1,
            hooks: format!(
                "[hooks]\non_run_failed = \"cat > '{}'\"\non_escalation = \"cat > '{}'\"\n",
                failed_hook.display(),
                escalation_hook.display()
            ),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "wakeup-depth", "lead:1", 5).await;

    assert_eq!(run_once(&paths).await, 1);

    assert!(
        !sentinel.exists(),
        "excessive wakeup depth must not run the runner"
    );
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Failed);

    let runs = runs_for_agent(&db).await;
    let failed = runs
        .iter()
        .find(|run| run.stage == RunStage::Execute)
        .expect("claimed run");
    assert_eq!(failed.status, RunStatus::Failed);
    assert!(failed
        .error_text
        .as_deref()
        .is_some_and(|text| text.contains("wakeup_depth")));

    assert_eq!(read_json(&failed_hook)["event"], "on_run_failed");
    assert_eq!(read_json(&escalation_hook)["event"], "on_escalation");
}

#[tokio::test]
async fn retry_limit_breaker_stops_an_event_after_three_failures() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let sentinel = runner_artifacts_dir(&paths).join("runner-executed");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&sentinel, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);

    let failed_hook = dir.path().join("failed-hook.json");
    write_agent_config(
        &paths,
        &AgentOptions {
            hooks: format!(
                "[hooks]\non_run_failed = \"cat > '{}'\"\n",
                failed_hook.display()
            ),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "retry-limit", "lead:1", 0).await;

    for attempt in 0..3 {
        db.record_standalone_run(NewStandaloneRun {
            agent_id: "example".to_string(),
            event_id: Some(event_id.clone()),
            entity_id: Some("lead:1".to_string()),
            runner_name: "mock".to_string(),
            stage: RunStage::Execute,
            status: if attempt == 2 {
                RunStatus::Timeout
            } else {
                RunStatus::Failed
            },
            tokens_in: 0,
            tokens_cached: 0,
            tokens_out: 0,
            cost_usd: 0.0,
            summary: None,
            error_text: Some("previous failure".to_string()),
            started_at: now_epoch_ms() - (3 - attempt) * 1_000,
            finished_at: now_epoch_ms() - (3 - attempt) * 1_000 + 10,
        })
        .await
        .expect("seed previous failure");
    }

    assert_eq!(run_once(&paths).await, 1);

    assert!(
        !sentinel.exists(),
        "the retry limit must not run the runner"
    );
    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Failed);

    let runs = runs_for_agent(&db).await;
    let blocked = runs
        .iter()
        .find(|run| {
            run.stage == RunStage::Execute
                && run
                    .error_text
                    .as_deref()
                    .is_some_and(|text| text.contains('3'))
        })
        .expect("run blocked by the retry limit");
    assert_eq!(blocked.status, RunStatus::Failed);
    assert_eq!(read_json(&failed_hook)["event"], "on_run_failed");
}

#[tokio::test]
async fn tool_output_is_truncated_and_the_full_text_is_spilled_to_the_workspace() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let log = runner_artifacts_dir(&paths).join("runner.log");
    let runner = write_script(
        dir.path(),
        "runner.sh",
        &big_runner_body(&log, &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);

    let tool_script = write_script(dir.path(), "my-tool.sh", big_tool_body());
    write_agent_config(
        &paths,
        &AgentOptions {
            tools: tool_config(&tool_script),
            ..AgentOptions::default()
        },
    );

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let event_id = emit_event(&db, "truncate", "lead:1", 0).await;

    assert_eq!(run_once(&paths).await, 1);

    let log_text = read_text(&log);
    assert!(log_text.contains("big_code=0"), "log: {log_text}");
    assert!(
        log_text.contains("truncated 10240 bytes; full output saved to"),
        "log: {log_text}"
    );
    assert!(
        log_text.len() < 8 * 1024,
        "the agent response must stay near 4 KiB, got {}",
        log_text.len()
    );
    assert!(
        !log_text.contains(&"A".repeat(5_000)),
        "the full text must not leak through the IPC response"
    );

    let output_dir = paths.home().join("workspaces/example/.kairo-output");
    let files: Vec<PathBuf> = fs::read_dir(&output_dir)
        .expect("spillover directory")
        .filter_map(|entry| entry.ok().map(|entry| entry.path()))
        .collect();
    assert_eq!(files.len(), 1, "one spillover file per truncated stream");
    let full = read_text(&files[0]);
    assert_eq!(full.len(), 10 * 1024);
    assert_eq!(full, "A".repeat(10 * 1024));
    assert!(
        log_text.contains(files[0].to_str().expect("UTF-8 path")),
        "the marker must point to the spillover"
    );

    let event = db
        .get_event(event_id)
        .await
        .expect("fetch event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Done);
}

#[tokio::test]
async fn memory_hygiene_archives_expired_and_consolidates_duplicates() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, Some("0 3 * * *"));
    enable_hygiene_runner(&paths, "cheap");

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");
    let now = now_epoch_ms();

    let first = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "Customer prefers email".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("first memory");
    let second = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "Customer prefers email contact".to_string(),
            confidence: 0.9,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("second memory");
    let expired = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: None,
            kind: MemoryKind::Fact,
            content: "Expired memory".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: Some(now - 1_000),
        })
        .await
        .expect("expired memory");

    let mock = start_mock_http(completion_body(
        &serde_json::json!({
            "archive_ids": [first, second, "mem_hallucinated"],
            "merged": [{
                "entity_id": "lead:1",
                "kind": "fact",
                "content": "Customer prefers email",
            }],
            "summary": "consolidated two duplicate memories",
        })
        .to_string(),
    ))
    .await;

    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&dir.path().join("unused"), &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());

    let digest_hook = dir.path().join("digest-hook.json");
    write_agent_config(
        &paths,
        &AgentOptions {
            hooks: format!(
                "[hooks]\non_digest_ready = \"cat > '{}'\"\n",
                digest_hook.display()
            ),
            max_usd_per_day: 5.0,
            ..AgentOptions::default()
        },
    );

    let global = load_global_config(&paths.config_file()).expect("global config");
    assert_eq!(global.daemon.hygiene_runner.as_deref(), Some("cheap"));
    let runners = load_runners_config(&paths.runners_file()).expect("runners");
    let agents = load_all_agents(&paths.agents_dir()).expect("agents");
    let agent = agents.first().expect("example agent");

    let report = run_memory_hygiene(&paths, &db, &global, &runners, agent, now_epoch_ms())
        .await
        .expect("hygiene");

    assert_eq!(report.agent_id, "example");
    assert_eq!(report.expired_archived, 1);
    assert_eq!(report.consolidated_archived, 2);
    assert_eq!(report.merged_created, 1);
    assert!((report.cost_usd - 0.000_28).abs() < 1e-12);
    assert_eq!(report.summary, "consolidated two duplicate memories");
    assert_eq!(mock.hits.load(Ordering::SeqCst), 1);

    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let archived: Vec<(String, i64)> = {
        let mut statement = connection
            .prepare("SELECT id, archived FROM memories WHERE id IN (?1, ?2, ?3)")
            .expect("prepare query");
        let rows = statement
            .query_map(params![first, second, expired], |row| {
                Ok((row.get(0)?, row.get(1)?))
            })
            .expect("query memories");
        rows.collect::<Result<Vec<_>, _>>().expect("rows")
    };
    assert_eq!(archived.len(), 3);
    assert!(archived.iter().all(|(_, flag)| *flag == 1));

    let (content, confidence, archived_flag): (String, f64, i64) = connection
        .query_row(
            "SELECT content, confidence, archived FROM memories
             WHERE content = ?1 AND archived = 0",
            params!["Customer prefers email"],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .expect("consolidated memory");
    drop(connection);
    assert_eq!(content, "Customer prefers email");
    assert_eq!(confidence, 0.85);
    assert_eq!(archived_flag, 0);

    let runs = runs_for_agent(&db).await;
    let hygiene = runs
        .iter()
        .find(|run| run.stage == RunStage::Hygiene)
        .expect("hygiene run");
    assert_eq!(hygiene.status, RunStatus::Done);
    assert_eq!(hygiene.tokens_in, 100);
    assert_eq!(hygiene.tokens_out, 10);
    assert!((hygiene.cost_usd - 0.000_28).abs() < 1e-12);

    let hook = read_json(&digest_hook);
    assert_eq!(hook["event"], "on_digest_ready");
    assert_eq!(hook["payload"]["agent_id"], "example");
    assert_eq!(hook["payload"]["expired_archived"], 1);
    assert_eq!(hook["payload"]["consolidated_archived"], 2);
    assert_eq!(hook["payload"]["merged_created"], 1);
    assert_eq!(
        hook["payload"]["summary"],
        "consolidated two duplicate memories"
    );
}

#[tokio::test]
async fn memory_hygiene_rejects_entity_escape_and_keeps_the_originals() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);
    enable_hygiene_runner(&paths, "cheap");

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open inspection database");

    let first = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "Fact for lead 1".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("first memory");
    let second = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "Another fact for lead 1".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("second memory");

    let mock = start_mock_http(completion_body(
        &serde_json::json!({
            "archive_ids": [first, second],
            "merged": [{
                "entity_id": null,
                "kind": "fact",
                "content": "fact leaked to global",
            }],
            "summary": "leak",
        })
        .to_string(),
    ))
    .await;

    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&dir.path().join("unused"), &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, Some(&mock.base_url));
    create_vault(&paths);
    let _vault_env = vault_key_guard(dir.path());
    write_agent_config(&paths, &AgentOptions::default());

    let global = load_global_config(&paths.config_file()).expect("global config");
    let runners = load_runners_config(&paths.runners_file()).expect("runners");
    let agents = load_all_agents(&paths.agents_dir()).expect("agents");
    let agent = agents.first().expect("example agent");

    let error = run_memory_hygiene(&paths, &db, &global, &runners, agent, now_epoch_ms())
        .await
        .expect_err("global entity_id must be rejected");
    assert!(
        format!("{error:#}").contains("entity_id"),
        "error: {error:#}"
    );

    let connection = Connection::open(paths.db_file()).expect("open sqlite");
    let archived: Vec<i64> = {
        let mut statement = connection
            .prepare("SELECT archived FROM memories WHERE id IN (?1, ?2)")
            .expect("prepare query");
        let rows = statement
            .query_map(params![first, second], |row| row.get(0))
            .expect("query memories");
        rows.collect::<Result<Vec<_>, _>>().expect("rows")
    };
    let leaked: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM memories WHERE content = 'fact leaked to global'",
            [],
            |row| row.get(0),
        )
        .expect("check for leak");
    drop(connection);

    assert_eq!(archived, vec![0, 0], "the originals must not be archived");
    assert_eq!(leaked, 0, "no memory may leak into global scope");

    let runs = runs_for_agent(&db).await;
    let failed = runs
        .iter()
        .find(|run| run.stage == RunStage::Hygiene)
        .expect("hygiene run");
    assert_eq!(failed.status, RunStatus::Failed);
    assert!(failed
        .error_text
        .as_deref()
        .is_some_and(|text| text.contains("entity_id")));
}

#[tokio::test]
async fn hygiene_cli_runs_for_all_agents_and_is_blocked_inside_a_run() {
    let _lock = env_lock().await;
    let dir = short_tempdir();
    let paths = init_home_for_test(&dir).await;
    write_daemon_config(&paths, 1, None);

    let runner = write_script(
        dir.path(),
        "runner.sh",
        &sentinel_runner_body(&dir.path().join("unused"), &result_line(0.0)),
    );
    write_runners_config(&paths, &runner, None);
    write_agent_config(&paths, &AgentOptions::default());

    run_cli_args(&paths, &["hygiene", "run", "--agent", "example"])
        .await
        .expect("hygiene run");

    let error = run_cli_args(&paths, &["hygiene", "run", "--agent", "missing-agent"])
        .await
        .expect_err("unknown agent must fail");
    assert!(format!("{error:#}").contains("missing-agent"));

    let _run_token = EnvGuard::set("KAIRO_RUN_TOKEN", "rt_test_f4");
    let blocked = run_cli_args(&paths, &["hygiene", "run"])
        .await
        .expect_err("manual hygiene must be blocked inside a run");
    assert!(format!("{blocked:#}").contains("blocked"));
}
