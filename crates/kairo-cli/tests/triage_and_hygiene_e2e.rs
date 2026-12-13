//! E2E for triage decisions, circuit breakers, and memory hygiene.

#![cfg(unix)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kairo_cli::daemon::Daemon;
use kairo_cli::hygiene::run_memory_hygiene;
use kairo_cli::init::init_home;
use kairo_core::{
    load_agent, load_global_config, now_epoch_ms, utc_start_of_day_ms, EventStatus, KairoPaths,
    MemoryKind, NewEvent, RunStage, RunStatus,
};
use kairo_db::{DbHandle, EmitResult, NewMemory, NewStandaloneRun};
use serde_json::json;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const LLM_KEY_ENV: &str = "OPENAI_TEST_KEY";
const LLM_KEY: &str = "test-key-42";

fn short_tempdir(prefix: &str) -> TempDir {
    tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in("/tmp")
        .expect("short tempdir in /tmp")
}

async fn init_home_for_test(dir: &TempDir) -> KairoPaths {
    let paths = KairoPaths::from_home(dir.path().join("h"));
    init_home(&paths).await.expect("initialize home");
    fs::create_dir_all(paths.agents_dir().join("example")).expect("agent dir");
    paths
}

fn write_global_config(paths: &KairoPaths, base_url: Option<&str>) {
    let llm = base_url
        .map(|url| {
            format!(
                "\n[llm]\nbase_url = \"{url}\"\napi_key_env = \"{LLM_KEY_ENV}\"\n\
                 model = \"base-model\"\nprice_in_per_mtok = 2.0\n\
                 price_out_per_mtok = 8.0\n"
            )
        })
        .unwrap_or_default();
    fs::write(
        paths.config_file(),
        format!(
            "[daemon]\npoll_interval_ms = 50\nlease_secs = 60\nheartbeat_secs = 5\n\
             max_concurrent_runs = 4\nlog_format = \"pretty\"\n{llm}"
        ),
    )
    .expect("write config.toml");
}

fn write_agent(paths: &KairoPaths, section: &str) {
    fs::write(
        paths.agents_dir().join("example/agent.toml"),
        format!(
            "[agent]\nid = \"example\"\nmode = \"active\"\n\
             workspace = \"workspaces/example\"\nskills = []\n\n\
             [session]\ndelivery = \"pull\"\nlease_secs = 300\n\n{section}"
        ),
    )
    .expect("write agent.toml");
}

fn budget(max_usd_per_day: f64, max_wakeups_chain: u32, cooldown_secs: u64) -> String {
    format!(
        "[budget]\nmax_usd_per_day = {max_usd_per_day}\n\
         max_wakeups_chain = {max_wakeups_chain}\ncooldown_secs = {cooldown_secs}\n"
    )
}

async fn emit_event(db: &DbHandle, payload: &str, entity: &str, wakeup_depth: i64) -> String {
    match db
        .emit_event(NewEvent {
            agent_id: "example".to_string(),
            event_type: "message".to_string(),
            entity_id: Some(entity.to_string()),
            dedup_key: None,
            payload_json: payload.to_string(),
            priority: 50,
            wakeup_depth,
            available_at: now_epoch_ms(),
        })
        .await
        .expect("emit event")
    {
        EmitResult::Inserted { id } => id,
        EmitResult::Deduplicated => panic!("event must not deduplicate"),
    }
}

async fn run_once(paths: &KairoPaths) -> usize {
    Daemon::load(paths.clone())
        .await
        .expect("load daemon")
        .run_once()
        .await
        .expect("daemon pass")
}

async fn start_mock_llm(
    content: String,
    captured: Arc<Mutex<Vec<String>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock LLM");
    let address = listener.local_addr().expect("mock address");
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];
            let header_end = loop {
                let read = stream.read(&mut chunk).await.unwrap_or(0);
                if read == 0 {
                    return;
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
                let read = stream.read(&mut chunk).await.unwrap_or(0);
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }
            captured
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push(String::from_utf8_lossy(&buffer).to_string());

            let body = json!({
                "choices": [{"message": {"role": "assistant", "content": content}}],
                "usage": {
                    "prompt_tokens": 100,
                    "prompt_tokens_details": {"cached_tokens": 20},
                    "completion_tokens": 10,
                },
            })
            .to_string();
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let _ = stream.write_all(response.as_bytes()).await;
        }
    });
    (format!("http://{address}"), handle)
}

fn set_llm_key() {
    std::env::set_var(LLM_KEY_ENV, LLM_KEY);
}

#[tokio::test]
async fn prefilter_ignore_never_calls_the_model() {
    let dir = short_tempdir("kt1");
    let paths = init_home_for_test(&dir).await;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = start_mock_llm(
        r#"{"decision":"escalate","reason":"should not run"}"#.to_string(),
        Arc::clone(&captured),
    )
    .await;
    write_global_config(&paths, Some(&url));
    write_agent(
        &paths,
        &format!(
            "[triage]\nenabled = true\nprefilter_cmd = \"exit 10\"\n\n{}",
            budget(10.0, 3, 0)
        ),
    );
    set_llm_key();

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let event_id = emit_event(&db, "{}", "lead:1", 0).await;
    assert_eq!(run_once(&paths).await, 1);

    let event = db
        .get_event(event_id)
        .await
        .expect("get event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Ignored);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        captured
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .is_empty(),
        "the prefilter ignore must not call the model"
    );
    server.abort();
}

async fn run_decision_case(
    decision: &str,
    expected: EventStatus,
    entity: &str,
) -> (TempDir, KairoPaths, DbHandle, String) {
    let dir = short_tempdir("kt2");
    let paths = init_home_for_test(&dir).await;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = start_mock_llm(decision.to_string(), Arc::clone(&captured)).await;
    write_global_config(&paths, Some(&url));
    write_agent(
        &paths,
        &format!(
            "[triage]\nenabled = true\nmodel = \"triage-model\"\n\n{}",
            budget(10.0, 3, 0)
        ),
    );
    set_llm_key();

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let event_id = emit_event(&db, r#"{"text":"hello"}"#, entity, 0).await;
    assert_eq!(run_once(&paths).await, 1);

    let event = db
        .get_event(event_id.clone())
        .await
        .expect("get event")
        .expect("event exists");
    assert_eq!(event.status, expected, "event {event:?}");

    let requests = captured
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    assert_eq!(requests.len(), 1);
    let upper = requests[0].to_ascii_lowercase();
    assert!(upper.contains("authorization: bearer test-key-42"));
    assert!(requests[0].contains(r#""model":"triage-model""#));
    assert!(requests[0].contains(r#""max_tokens":512"#));
    server.abort();
    (dir, paths, db, event_id)
}

#[tokio::test]
async fn triage_http_decisions_are_applied() {
    let (_dir, _paths, db, event_id) = run_decision_case(
        r#"{"decision":"ignore","reason":"noise"}"#,
        EventStatus::Ignored,
        "lead:1",
    )
    .await;
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("runs");
    let run = runs
        .iter()
        .find(|run| {
            run.event_id.as_deref() == Some(event_id.as_str())
                && run.stage == RunStage::Triage
                && run.tokens_in == 100
        })
        .expect("triage run");
    assert_eq!(run.stage, RunStage::Triage);
    assert_eq!(run.status, RunStatus::Done);
    assert_eq!(run.tokens_in, 100);
    assert_eq!(run.tokens_out, 10);
    assert!((run.cost_usd - 0.000_28).abs() < 1e-9);

    let (_dir, paths, _db, _event_id) = run_decision_case(
        r#"{"decision":"defer","defer_minutes":30,"reason":"later"}"#,
        EventStatus::Pending,
        "lead:2",
    )
    .await;
    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    let (available_at, triaged): (i64, i64) = connection
        .query_row(
            "SELECT available_at, triaged FROM events WHERE entity_id = 'lead:2'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("deferred event");
    assert!(available_at > now_epoch_ms());
    assert_eq!(triaged, 0);
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("runs");
    assert!(runs
        .iter()
        .any(|run| run.stage == RunStage::Triage && run.status == RunStatus::Waiting));

    let (_dir, paths, _db, _event_id) = run_decision_case(
        r#"{"decision":"execute_fast","response":"done by triage"}"#,
        EventStatus::Done,
        "lead:3",
    )
    .await;
    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("runs");
    assert!(runs.iter().any(|run| {
        run.summary.as_deref() == Some("done by triage")
            && run.stage == RunStage::Execute
            && run.status == RunStatus::Done
    }));

    let (_dir, paths, db, event_id) = run_decision_case(
        r#"{"decision":"escalate","reason":"needs the session"}"#,
        EventStatus::Pending,
        "lead:4",
    )
    .await;
    let event = db
        .get_event(event_id)
        .await
        .expect("get event")
        .expect("event exists");
    assert_eq!(event.status, EventStatus::Pending);
    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    let triaged: i64 = connection
        .query_row(
            "SELECT triaged FROM events WHERE entity_id = 'lead:4'",
            [],
            |row| row.get(0),
        )
        .expect("ready event");
    assert_eq!(triaged, 1);
    let claimed = db
        .claim_session_event(
            "example".to_string(),
            now_epoch_ms(),
            60_000,
            true,
            "session".to_string(),
        )
        .await
        .expect("claim ready event");
    assert!(claimed.is_some(), "escalate must leave the event claimable");
}

#[tokio::test]
async fn circuit_breakers_defer_and_escalate_with_hooks() {
    let dir = short_tempdir("kt3");
    let paths = init_home_for_test(&dir).await;
    let budget_hook = dir.path().join("budget.json");
    let escalation_hook = dir.path().join("escalation.json");
    write_global_config(&paths, None);
    write_agent(
        &paths,
        &format!(
            "{}\n[hooks]\non_budget_exceeded = \"cat > '{}'\"\n\
             on_escalation = \"cat > '{}'\"\n",
            budget(1.0, 2, 0),
            budget_hook.display(),
            escalation_hook.display()
        ),
    );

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
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 2.0,
        summary: Some("seed".to_string()),
        error_text: None,
        started_at: now_epoch_ms(),
        finished_at: now_epoch_ms(),
    })
    .await
    .expect("seed cost");

    let budget_id = emit_event(&db, "{}", "lead:1", 0).await;
    assert_eq!(run_once(&paths).await, 1);
    let budget_event = db
        .get_event(budget_id)
        .await
        .expect("get event")
        .expect("event");
    assert_eq!(budget_event.status, EventStatus::Pending);
    assert_eq!(
        budget_event.available_at,
        utc_start_of_day_ms(now_epoch_ms()).saturating_add(86_400_000)
    );
    let hook: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&budget_hook).expect("budget hook"))
            .expect("hook json");
    assert_eq!(hook["event"], "on_budget_exceeded");
    assert_eq!(hook["payload"]["scope"], "daily");

    let poison_id = emit_event(&db, "{}", "lead:2", 5).await;
    assert_eq!(run_once(&paths).await, 1);
    let poison = db
        .get_event(poison_id)
        .await
        .expect("get event")
        .expect("event");
    assert_eq!(poison.status, EventStatus::Failed);
    let hook: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&escalation_hook).expect("escalation hook"))
            .expect("hook json");
    assert_eq!(hook["event"], "on_escalation");

    let connection = rusqlite::Connection::open(paths.db_file()).expect("open sqlite");
    let failed: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM runs WHERE status = 'failed'",
            [],
            |row| row.get(0),
        )
        .expect("failed runs");
    assert!(failed >= 1);
}

#[tokio::test]
async fn cooldown_defers_the_next_entity_event() {
    let dir = short_tempdir("kt4");
    let paths = init_home_for_test(&dir).await;
    write_global_config(&paths, None);
    write_agent(&paths, &format!("{}\n", budget(10.0, 3, 60)));

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let started = now_epoch_ms();
    db.record_standalone_run(NewStandaloneRun {
        agent_id: "example".to_string(),
        event_id: None,
        entity_id: Some("lead:1".to_string()),
        runner_name: "session".to_string(),
        stage: RunStage::Execute,
        status: RunStatus::Done,
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 0.0,
        summary: None,
        error_text: None,
        started_at: started,
        finished_at: started,
    })
    .await
    .expect("seed run");

    let event_id = emit_event(&db, "{}", "lead:1", 0).await;
    assert_eq!(run_once(&paths).await, 1);
    let event = db
        .get_event(event_id)
        .await
        .expect("get event")
        .expect("event");
    assert_eq!(event.status, EventStatus::Pending);
    assert!(event.available_at >= started.saturating_add(60_000));
    let runs = db
        .list_runs(Some("example".to_string()), 10)
        .await
        .expect("runs");
    assert!(runs
        .iter()
        .any(|run| run.summary.as_deref() == Some("cooldown active")
            && run.status == RunStatus::Waiting));
}

#[tokio::test]
async fn hygiene_consolidates_archives_expired_memories_and_dispatches_digest() {
    let dir = short_tempdir("kt5");
    let paths = init_home_for_test(&dir).await;
    let digest_hook = dir.path().join("digest.json");
    let captured = Arc::new(Mutex::new(Vec::new()));
    write_agent(
        &paths,
        &format!(
            "{}\n[hooks]\non_digest_ready = \"cat > '{}'\"\n",
            budget(10.0, 3, 0),
            digest_hook.display()
        ),
    );
    set_llm_key();

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let now = now_epoch_ms();
    let _expired = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "expired fact".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: Some(now.saturating_sub(1_000)),
        })
        .await
        .expect("seed expired");
    let first = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "first fact".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("seed first");
    let second = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "second fact".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("seed second");

    let response = json!({
        "archive_ids": [first, second],
        "merged": [{"entity_id": "lead:1", "kind": "fact", "content": "merged fact"}],
        "summary": "digest",
    })
    .to_string();
    let (url, server) = start_mock_llm(response, Arc::clone(&captured)).await;
    write_global_config(&paths, Some(&url));

    let global = load_global_config(&paths.config_file()).expect("global config");
    let agent = load_agent(&paths.agents_dir().join("example/agent.toml")).expect("agent");
    let report = run_memory_hygiene(&paths, &db, &global, &agent, now_epoch_ms())
        .await
        .expect("run hygiene");
    assert_eq!(report.expired_archived, 1);
    assert_eq!(report.consolidated_archived, 2);
    assert_eq!(report.merged_created, 1);
    assert_eq!(report.summary, "digest");
    assert!((report.cost_usd - 0.000_28).abs() < 1e-9);

    let hook: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&digest_hook).expect("digest hook"))
            .expect("hook json");
    assert_eq!(hook["event"], "on_digest_ready");
    assert_eq!(hook["payload"]["merged_created"], 1);

    let memories = db
        .recent_memories(
            "example".to_string(),
            Some("lead:1".to_string()),
            10,
            now_epoch_ms(),
        )
        .await
        .expect("recent memories");
    assert_eq!(memories.len(), 1);
    assert_eq!(memories[0].content, "merged fact");
    server.abort();
}

#[tokio::test]
async fn hygiene_rejects_entity_to_global_leaks_before_writing() {
    let dir = short_tempdir("kt6");
    let paths = init_home_for_test(&dir).await;
    let captured = Arc::new(Mutex::new(Vec::new()));
    let (url, server) = start_mock_llm(
        r#"{"archive_ids":["a","b"],"merged":[{"entity_id":null,"kind":"fact","content":"leak"}]}"#
            .to_string(),
        Arc::clone(&captured),
    )
    .await;
    write_global_config(&paths, Some(&url));
    write_agent(&paths, &format!("{}\n", budget(10.0, 3, 0)));
    set_llm_key();

    let db = DbHandle::open(&paths.db_file())
        .await
        .expect("open database");
    let first = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "entity one".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("seed first");
    let second = db
        .put_memory(NewMemory {
            agent_id: "example".to_string(),
            entity_id: Some("lead:1".to_string()),
            kind: MemoryKind::Fact,
            content: "entity two".to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        })
        .await
        .expect("seed second");
    let _ = (first, second);

    let global = load_global_config(&paths.config_file()).expect("global config");
    let agent = load_agent(&paths.agents_dir().join("example/agent.toml")).expect("agent");
    let error = run_memory_hygiene(&paths, &db, &global, &agent, now_epoch_ms())
        .await
        .expect_err("entity to global merge must fail");
    assert!(
        format!("{error:#}").contains("global entity_id"),
        "error: {error:#}"
    );

    let memories = db
        .recent_memories(
            "example".to_string(),
            Some("lead:1".to_string()),
            10,
            now_epoch_ms(),
        )
        .await
        .expect("recent memories");
    assert_eq!(
        memories.len(),
        2,
        "a rejected plan must not archive anything"
    );
    server.abort();
}

#[test]
fn triage_and_hygiene_require_an_llm_key_env_name_outside_kairo() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let config =
        load_global_config(&root.join("examples/growth-ops/config.toml")).expect("example config");
    let llm = config.llm.expect("example llm");
    assert!(!llm.api_key_env.starts_with("KAIRO_"));
    assert_eq!(llm.api_key_env, "OPENROUTER_API_KEY");
    let _ = Path::new(&llm.api_key_env);
}
