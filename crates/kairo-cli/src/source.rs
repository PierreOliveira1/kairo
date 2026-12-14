use std::collections::HashSet;
use std::env;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use kairo_core::{now_epoch_ms, KairoPaths, NewEvent, SourceRecord};
use kairo_db::{DbHandle, SourceCheck};
use serde_json::{json, Value};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::Notify;

use crate::daemon::SharedAgents;
use crate::process::{
    configure_process_group, wait_child_killing_group_bounded, ChildProcessOutput,
    KillProcessGroupOnDrop,
};

pub const SOURCE_TIMEOUT_SECS: u64 = 30;

const MAX_SOURCE_OUTPUT_BYTES: usize = 256 * 1024;
const MAX_EVENTS_PER_RUN: usize = 100;
const MAX_EVENT_PAYLOAD_BYTES: usize = 16 * 1024;
const MAX_CURSOR_BYTES: usize = 4 * 1024;

#[derive(Debug, Default)]
struct ParsedSourceOutput {
    events: Vec<NewEvent>,
    cursor: Option<String>,
}

pub async fn execute_source_check(
    paths: &KairoPaths,
    db: &DbHandle,
    agents: &SharedAgents,
    source: &SourceRecord,
    ready_notify: &Notify,
) {
    let now_ms = now_epoch_ms();
    let next_check_at = now_ms.saturating_add(
        i64::try_from(source.interval_secs)
            .unwrap_or(i64::MAX)
            .saturating_mul(1_000),
    );
    let input = match serde_json::to_vec(&json!({
        "source_id": source.id,
        "cursor": source.cursor,
    })) {
        Ok(mut input) => {
            input.push(b'\n');
            input
        }
        Err(error) => {
            tracing::warn!(source_id = %source.id, %error, "failed to serialize source input");
            record_failure(db, source, now_ms, next_check_at).await;
            return;
        }
    };

    let output = match run_source_command(paths, source, &input).await {
        Ok(output) => output,
        Err(error) => {
            tracing::warn!(source_id = %source.id, %error, "source command failed");
            record_failure(db, source, now_ms, next_check_at).await;
            return;
        }
    };

    if output.timed_out || output.exit_code != Some(0) {
        tracing::warn!(
            source_id = %source.id,
            exit_code = ?output.exit_code,
            timed_out = output.timed_out,
            "source command did not complete successfully"
        );
        record_failure(db, source, now_ms, next_check_at).await;
        return;
    }
    if output.stdout_truncated {
        tracing::warn!(source_id = %source.id, "source stdout exceeds 256 KiB");
        record_failure(db, source, now_ms, next_check_at).await;
        return;
    }

    let known_agents: HashSet<String> = agents
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .keys()
        .cloned()
        .collect();
    let parsed = parse_source_output(&output.stdout, &known_agents, now_ms, &source.id);

    let check = SourceCheck {
        id: source.id.clone(),
        checked_at: now_ms,
        next_check_at,
        cursor: parsed.cursor,
    };

    match db.record_source_check(check, parsed.events).await {
        Ok(inserted) => {
            if inserted > 0 {
                ready_notify.notify_waiters();
            }
        }
        Err(error) => {
            tracing::warn!(source_id = %source.id, %error, "failed to record source check");
        }
    }
}

async fn run_source_command(
    paths: &KairoPaths,
    source: &SourceRecord,
    input: &[u8],
) -> anyhow::Result<ChildProcessOutput> {
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(&source.cmd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear();

    for key in ["PATH", "HOME", "LANG"] {
        if let Some(value) = env::var_os(key) {
            command.env(key, value);
        }
    }
    command
        .env("KAIRO_HOME", paths.home())
        .env("KAIRO_SOURCE_ID", &source.id)
        .env(
            "KAIRO_SOURCE_CURSOR",
            source.cursor.as_deref().unwrap_or(""),
        );

    configure_process_group(&mut command);

    let mut child = command.spawn().context("start source command")?;
    let mut outer_guard = KillProcessGroupOnDrop::new(child.id());

    if let Some(mut stdin) = child.stdin.take() {
        if let Err(error) = stdin.write_all(input).await {
            if error.kind() != std::io::ErrorKind::BrokenPipe {
                tracing::warn!(source_id = %source.id, %error, "failed to write source stdin");
            }
        }
        let _ = stdin.shutdown().await;
    }

    let wait = wait_child_killing_group_bounded(
        child,
        Duration::from_secs(SOURCE_TIMEOUT_SECS),
        Some(MAX_SOURCE_OUTPUT_BYTES),
    );
    match tokio::time::timeout(Duration::from_secs(SOURCE_TIMEOUT_SECS), wait).await {
        Ok(result) => {
            let output = result.context("wait for source command")?;
            outer_guard.disarm();
            Ok(output)
        }
        Err(_) => anyhow::bail!("source command timed out"),
    }
}

fn parse_source_output(
    stdout: &[u8],
    known_agents: &HashSet<String>,
    now_ms: i64,
    source_id: &str,
) -> ParsedSourceOutput {
    let mut parsed = ParsedSourceOutput::default();
    let mut overflowed = false;

    for line in String::from_utf8_lossy(stdout).lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let value: Value = match serde_json::from_str(line) {
            Ok(value) => value,
            Err(error) => {
                tracing::warn!(%error, "source emitted invalid JSON");
                continue;
            }
        };
        let serde_json::Value::Object(object) = value else {
            tracing::warn!("source emitted a non-object JSON line");
            continue;
        };

        if !object.contains_key("agent") {
            if overflowed {
                tracing::warn!(source_id, "source cursor ignored after dropped events");
                continue;
            }
            if let Some(cursor) = object.get("cursor").and_then(cursor_value) {
                if cursor.len() <= MAX_CURSOR_BYTES {
                    parsed.cursor = Some(cursor);
                } else {
                    tracing::warn!("source cursor exceeds the limit");
                }
            }
            continue;
        }

        if parsed.events.len() >= MAX_EVENTS_PER_RUN {
            if !overflowed {
                tracing::warn!("source event limit reached");
                overflowed = true;
            }
            continue;
        }

        let Some(agent) = object
            .get("agent")
            .and_then(Value::as_str)
            .filter(|agent| !agent.trim().is_empty())
        else {
            tracing::warn!("source event is missing a valid agent");
            continue;
        };
        if !known_agents.contains(agent) {
            tracing::warn!(agent, "source emitted event for unknown agent");
            continue;
        }
        let Some(event_type) = object
            .get("type")
            .and_then(Value::as_str)
            .filter(|event_type| !event_type.trim().is_empty())
        else {
            tracing::warn!(agent, "source event is missing a valid type");
            continue;
        };

        let entity_id = text_field(&object, "entity");
        let dedup_key = text_field(&object, "dedup");
        let priority = object.get("priority").and_then(Value::as_i64).unwrap_or(50);
        let payload = object.get("payload").cloned().unwrap_or_else(|| json!({}));
        let payload_json = match serde_json::to_string(&payload) {
            Ok(payload_json) => payload_json,
            Err(error) => {
                tracing::warn!(%error, "source event payload could not be serialized");
                continue;
            }
        };
        if payload_json.len() > MAX_EVENT_PAYLOAD_BYTES {
            tracing::warn!(agent, "source event payload exceeds the limit");
            continue;
        }

        parsed.events.push(NewEvent {
            agent_id: agent.to_string(),
            event_type: event_type.to_string(),
            entity_id,
            dedup_key,
            payload_json,
            priority,
            wakeup_depth: 0,
            available_at: now_ms,
        });
    }

    parsed
}

fn cursor_value(value: &Value) -> Option<String> {
    match value {
        Value::String(cursor) => Some(cursor.clone()),
        Value::Number(cursor) => Some(cursor.to_string()),
        _ => None,
    }
}

fn text_field(object: &serde_json::Map<String, Value>, key: &str) -> Option<String> {
    object
        .get(key)
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .map(ToString::to_string)
}

async fn record_failure(db: &DbHandle, source: &SourceRecord, checked_at: i64, next_check_at: i64) {
    let check = SourceCheck {
        id: source.id.clone(),
        checked_at,
        next_check_at,
        cursor: None,
    };
    if let Err(error) = db.record_source_check(check, Vec::new()).await {
        tracing::warn!(source_id = %source.id, %error, "failed to record source failure");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs;
    use std::sync::{Arc, RwLock};

    use kairo_db::{NewSource, SourceCheck};
    use tempfile::TempDir;

    fn known_agents() -> HashSet<String> {
        HashSet::from(["agent-a".to_string(), "agent-b".to_string()])
    }

    async fn open_source_db(dir: &TempDir) -> (DbHandle, KairoPaths) {
        let paths = KairoPaths::from_home(dir.path().join("home"));
        fs::create_dir_all(paths.home()).expect("create home");
        let db = DbHandle::open(&paths.db_file())
            .await
            .expect("open database");
        (db, paths)
    }

    async fn add_source(db: &DbHandle, cmd: String) -> SourceRecord {
        let id = db
            .add_source(NewSource {
                id: Some("feed".to_string()),
                cmd,
                interval_secs: 5,
                next_check_at: 0,
            })
            .await
            .expect("add source");
        db.list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|source| source.id == id)
            .expect("source record")
    }

    fn empty_agents() -> SharedAgents {
        Arc::new(RwLock::new(std::collections::HashMap::new()))
    }

    #[test]
    fn parses_mixed_ndjson_and_ignores_unknown_agents_and_invalid_lines() {
        let stdout = br#"{"cursor":"first"}
{"agent":"agent-a","type":"first","entity":"lead:1","dedup":"d1","priority":7,"payload":{"step":1}}
not json
{"agent":"missing","type":"ignored"}
{"agent":"agent-b","type":"second"}
{"cursor":2}
"#;

        let parsed = parse_source_output(stdout, &known_agents(), 1_000, "feed");

        assert_eq!(parsed.cursor.as_deref(), Some("2"));
        assert_eq!(parsed.events.len(), 2);
        assert_eq!(parsed.events[0].agent_id, "agent-a");
        assert_eq!(parsed.events[0].event_type, "first");
        assert_eq!(parsed.events[0].entity_id.as_deref(), Some("lead:1"));
        assert_eq!(parsed.events[0].dedup_key.as_deref(), Some("d1"));
        assert_eq!(parsed.events[0].priority, 7);
        assert_eq!(parsed.events[0].payload_json, r#"{"step":1}"#);
        assert_eq!(parsed.events[1].agent_id, "agent-b");
        assert_eq!(parsed.events[1].priority, 50);
    }

    #[test]
    fn cursor_after_event_overflow_is_ignored() {
        let mut stdout = String::new();
        for index in 0..150 {
            stdout.push_str(&format!(
                "{{\"agent\":\"agent-a\",\"type\":\"event\",\"dedup\":\"{index}\"}}\n"
            ));
        }
        stdout.push_str("{\"cursor\":\"150\"}\n");

        let parsed = parse_source_output(stdout.as_bytes(), &known_agents(), 1_000, "feed");

        assert_eq!(parsed.events.len(), MAX_EVENTS_PER_RUN);
        assert_eq!(parsed.cursor, None);
    }

    #[test]
    fn cursor_before_event_overflow_is_kept_and_later_cursor_is_ignored() {
        let mut stdout = String::new();
        for index in 0..100 {
            stdout.push_str(&format!(
                "{{\"agent\":\"agent-a\",\"type\":\"event\",\"dedup\":\"{index}\"}}\n"
            ));
        }
        stdout.push_str("{\"cursor\":\"a\"}\n");
        stdout.push_str("{\"agent\":\"agent-b\",\"type\":\"extra\"}\n");
        stdout.push_str("{\"cursor\":\"b\"}\n");

        let parsed = parse_source_output(stdout.as_bytes(), &known_agents(), 1_000, "feed");

        assert_eq!(parsed.events.len(), MAX_EVENTS_PER_RUN);
        assert_eq!(parsed.cursor.as_deref(), Some("a"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn truncated_stdout_discards_all_events_and_preserves_the_cursor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (db, paths) = open_source_db(&dir).await;
        let source = add_source(
            &db,
            "printf '{\"cursor\":\"999\"}\\n'; yes '{\"agent\":\"agent-a\",\"type\":\"event\"}' | head -c 300000".to_string(),
        )
        .await;
        db.record_source_check(
            SourceCheck {
                id: source.id.clone(),
                checked_at: 1,
                next_check_at: 2,
                cursor: Some("keep".to_string()),
            },
            Vec::new(),
        )
        .await
        .expect("seed cursor");
        let source = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");

        execute_source_check(&paths, &db, &empty_agents(), &source, &Notify::new()).await;

        let stored = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");
        assert_eq!(stored.cursor.as_deref(), Some("keep"));
        assert_eq!(
            db.count_pending_events(None).await.expect("pending events"),
            0
        );
    }

    #[tokio::test]
    async fn failed_command_emits_nothing_and_preserves_the_cursor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (db, paths) = open_source_db(&dir).await;
        let source = add_source(&db, "exit 1".to_string()).await;
        db.record_source_check(
            SourceCheck {
                id: source.id.clone(),
                checked_at: 1,
                next_check_at: 2,
                cursor: Some("keep".to_string()),
            },
            Vec::new(),
        )
        .await
        .expect("seed cursor");
        let source = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");

        execute_source_check(&paths, &db, &empty_agents(), &source, &Notify::new()).await;

        let stored = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");
        assert_eq!(stored.cursor.as_deref(), Some("keep"));
        assert_eq!(
            db.count_pending_events(None).await.expect("pending events"),
            0
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn bounded_source_stdout_does_not_grow_the_buffer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (db, paths) = open_source_db(&dir).await;
        let source = add_source(&db, "head -c 5000000 /dev/zero | tr '\\0' a".to_string()).await;
        let input = b"{}\n";

        let output = run_source_command(&paths, &source, input)
            .await
            .expect("run source");

        assert_eq!(output.exit_code, Some(0));
        assert_eq!(output.stdout.len(), MAX_SOURCE_OUTPUT_BYTES);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn cursor_environment_and_stdin_are_delivered_between_runs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (db, paths) = open_source_db(&dir).await;
        let log = dir.path().join("source.log");
        let command = format!(
            "printf '%s|%s\\n' \"$KAIRO_SOURCE_CURSOR\" \"$(cat)\" >> '{}'; printf '{{\"cursor\":\"next\"}}\\n'",
            log.display()
        );
        let source = add_source(&db, command).await;
        let notify = Notify::new();

        execute_source_check(&paths, &db, &empty_agents(), &source, &notify).await;
        let source = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");
        execute_source_check(&paths, &db, &empty_agents(), &source, &notify).await;

        let lines = fs::read_to_string(&log).expect("read log");
        let lines: Vec<&str> = lines.lines().collect();
        assert_eq!(lines.len(), 2);
        assert!(lines[0].starts_with('|'));
        assert!(lines[0].contains(&format!(r#""source_id":"{}""#, source.id)));
        assert!(lines[1].starts_with("next|"));
        assert!(lines[1].contains(r#""cursor":"next""#));

        let stored = db
            .list_sources(false)
            .await
            .expect("list sources")
            .into_iter()
            .find(|candidate| candidate.id == source.id)
            .expect("source");
        assert_eq!(stored.cursor.as_deref(), Some("next"));
    }
}
