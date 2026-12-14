use std::env;
use std::process::Stdio;
use std::time::Duration;

use anyhow::Context;
use kairo_core::{
    is_within_active_hours, now_epoch_ms, NewEvent, ScheduleTimezone, WatcherMode, WatcherRecord,
};
use kairo_db::{DbHandle, WatcherCheck};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::process::Command;
use tokio::sync::Notify;

use crate::process::{
    configure_process_group, wait_child_killing_group_bounded, KillProcessGroupOnDrop,
};

pub const WATCHER_TIMEOUT_SECS: u64 = 15;

const MAX_WATCHER_OUTPUT_BYTES: usize = 16 * 1024;
const MAX_EXCERPT_CHARS: usize = 512;
const MAX_ERROR_CHARS: usize = 512;

pub async fn execute_watcher_check(
    db: &DbHandle,
    watcher: &WatcherRecord,
    agent_tz: &ScheduleTimezone,
    ready_notify: &Notify,
) {
    let now_ms = now_epoch_ms();
    let next_check_at = now_ms.saturating_add((watcher.interval_secs as i64).saturating_mul(1_000));

    if let Some(active_hours) = watcher.active_hours.as_deref() {
        if !is_within_active_hours(now_ms, active_hours, agent_tz).unwrap_or(true) {
            record_check(
                db,
                watcher,
                now_ms,
                next_check_at,
                watcher.last_hash.clone(),
                watcher.last_excerpt.clone(),
            )
            .await;
            return;
        }
    }

    let output = match run_watcher_command(&watcher.cmd).await {
        Ok(output) => output,
        Err(error) => {
            tracing::warn!(
                watcher_id = %watcher.id,
                agent_id = %watcher.agent_id,
                %error,
                "watcher command failed"
            );
            record_check(
                db,
                watcher,
                now_ms,
                next_check_at,
                watcher.last_hash.clone(),
                watcher.last_excerpt.clone(),
            )
            .await;
            return;
        }
    };

    if output.timed_out {
        tracing::warn!(
            watcher_id = %watcher.id,
            agent_id = %watcher.agent_id,
            "watcher command timed out"
        );
        record_check(
            db,
            watcher,
            now_ms,
            next_check_at,
            watcher.last_hash.clone(),
            watcher.last_excerpt.clone(),
        )
        .await;
        return;
    }

    if output.exit_code != Some(0) {
        let stderr = String::from_utf8_lossy(&output.stderr);
        tracing::warn!(
            watcher_id = %watcher.id,
            agent_id = %watcher.agent_id,
            exit_code = ?output.exit_code,
            stderr = %truncate_chars(stderr.trim(), MAX_ERROR_CHARS),
            "watcher command exited with a non-zero status"
        );
        record_check(
            db,
            watcher,
            now_ms,
            next_check_at,
            watcher.last_hash.clone(),
            watcher.last_excerpt.clone(),
        )
        .await;
        return;
    }

    let limit = output.stdout.len().min(MAX_WATCHER_OUTPUT_BYTES);
    let trimmed = String::from_utf8_lossy(&output.stdout[..limit])
        .trim()
        .to_string();
    let hash = sha256_hex(trimmed.as_bytes());
    let excerpt = truncate_chars(&trimmed, MAX_EXCERPT_CHARS);

    let mut last_hash = watcher.last_hash.clone();
    let mut last_excerpt = watcher.last_excerpt.clone();
    let mut emit = false;

    match watcher.mode {
        WatcherMode::OnChange => {
            if watcher.last_hash.is_none() {
                last_hash = Some(hash);
                last_excerpt = Some(excerpt.clone());
                emit = watcher.emit_initial && !trimmed.is_empty();
            } else if watcher.last_hash.as_deref() != Some(hash.as_str()) {
                last_hash = Some(hash);
                last_excerpt = Some(excerpt.clone());
                emit = true;
            }
        }
        WatcherMode::NonEmpty => {
            if trimmed.is_empty() {
                last_hash = Some(hash);
                last_excerpt = None;
            } else if watcher.last_hash.as_deref() != Some(hash.as_str()) {
                last_hash = Some(hash);
                last_excerpt = Some(excerpt.clone());
                emit = true;
            }
        }
    }

    let mut emitted = false;
    if emit {
        let payload = json!({
            "watcher_id": &watcher.id,
            "reason": watcher.reason.as_deref(),
            "previous_excerpt": watcher.last_excerpt.as_deref(),
            "current_excerpt": &excerpt,
            "changed": watcher.last_hash.is_some(),
        })
        .to_string();

        let event = NewEvent {
            agent_id: watcher.agent_id.clone(),
            event_type: watcher.event_type.clone(),
            entity_id: watcher.entity_id.clone(),
            dedup_key: Some(format!("wat:{}:{now_ms}", watcher.id)),
            payload_json: payload,
            priority: 60,
            wakeup_depth: 0,
            available_at: now_ms,
        };

        match db.emit_event(event).await {
            Ok(_) => emitted = true,
            Err(error) => tracing::warn!(
                watcher_id = %watcher.id,
                agent_id = %watcher.agent_id,
                %error,
                "failed to emit watcher event"
            ),
        }
    }

    if emit && !emitted {
        record_check(
            db,
            watcher,
            now_ms,
            next_check_at,
            watcher.last_hash.clone(),
            watcher.last_excerpt.clone(),
        )
        .await;
    } else {
        record_check(db, watcher, now_ms, next_check_at, last_hash, last_excerpt).await;
    }

    if emitted {
        ready_notify.notify_waiters();
    }
}

async fn run_watcher_command(cmd: &str) -> anyhow::Result<crate::process::ChildProcessOutput> {
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(cmd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .env_clear();

    for key in ["PATH", "HOME", "LANG"] {
        if let Some(value) = env::var_os(key) {
            command.env(key, value);
        }
    }

    configure_process_group(&mut command);

    let child = command.spawn().context("start watcher command")?;
    let mut outer_guard = KillProcessGroupOnDrop::new(child.id());
    let wait = wait_child_killing_group_bounded(
        child,
        Duration::from_secs(WATCHER_TIMEOUT_SECS),
        Some(MAX_WATCHER_OUTPUT_BYTES),
    );
    match tokio::time::timeout(Duration::from_secs(WATCHER_TIMEOUT_SECS), wait).await {
        Ok(result) => {
            let output = result.context("wait for watcher command")?;
            outer_guard.disarm();
            Ok(output)
        }
        Err(_) => anyhow::bail!("watcher command timed out"),
    }
}

async fn record_check(
    db: &DbHandle,
    watcher: &WatcherRecord,
    checked_at: i64,
    next_check_at: i64,
    last_hash: Option<String>,
    last_excerpt: Option<String>,
) {
    let check = WatcherCheck {
        id: watcher.id.clone(),
        checked_at,
        next_check_at,
        last_hash,
        last_excerpt,
    };

    match db.record_watcher_check(check).await {
        Ok(true) => {}
        Ok(false) => tracing::warn!(
            watcher_id = %watcher.id,
            agent_id = %watcher.agent_id,
            "watcher check was not recorded"
        ),
        Err(error) => tracing::warn!(
            watcher_id = %watcher.id,
            agent_id = %watcher.agent_id,
            %error,
            "failed to record watcher check"
        ),
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

fn truncate_chars(value: &str, limit: usize) -> String {
    value.chars().take(limit).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::fs;
    use std::time::{Duration, Instant};

    use kairo_db::NewWatcher;

    async fn test_watcher(db: &DbHandle, mode: WatcherMode, cmd: String) -> WatcherRecord {
        let id = db
            .add_watcher(NewWatcher {
                id: None,
                agent_id: "agent-a".to_string(),
                cmd,
                interval_secs: 60,
                mode,
                event_type: "watcher_triggered".to_string(),
                entity_id: None,
                reason: Some("test watcher".to_string()),
                active_hours: None,
                emit_initial: false,
                next_check_at: 0,
            })
            .await
            .expect("add watcher");

        db.list_watchers(Some("agent-a".to_string()), true)
            .await
            .expect("list watchers")
            .into_iter()
            .find(|watcher| watcher.id == id)
            .expect("watcher record")
    }

    async fn fetch_watcher(db: &DbHandle, id: &str) -> WatcherRecord {
        db.list_watchers(Some("agent-a".to_string()), true)
            .await
            .expect("list watchers")
            .into_iter()
            .find(|watcher| watcher.id == id)
            .expect("watcher record")
    }

    async fn pending_events(db: &DbHandle) -> u64 {
        db.count_pending_events(Some("agent-a".to_string()))
            .await
            .expect("count pending events")
    }

    #[tokio::test]
    async fn on_change_records_baseline_and_emits_only_after_a_change() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("kairo.db"))
            .await
            .expect("open database");
        let output = dir.path().join("output.txt");
        fs::write(&output, "one").expect("write output");
        let cmd = format!("cat '{}'", output.display());
        let notify = Notify::new();
        let watcher = test_watcher(&db, WatcherMode::OnChange, cmd).await;

        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 0);
        let watcher = fetch_watcher(&db, &watcher.id).await;
        assert!(watcher.last_hash.is_some());
        assert_eq!(watcher.last_excerpt.as_deref(), Some("one"));

        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 0);

        fs::write(&output, "two").expect("change output");
        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 1);
        let watcher = fetch_watcher(&db, &watcher.id).await;
        assert_eq!(watcher.last_excerpt.as_deref(), Some("two"));
    }

    #[tokio::test]
    async fn non_empty_emits_once_per_distinct_output() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("kairo.db"))
            .await
            .expect("open database");
        let output = dir.path().join("output.txt");
        fs::write(&output, "").expect("empty output");
        let cmd = format!("cat '{}'", output.display());
        let notify = Notify::new();
        let watcher = test_watcher(&db, WatcherMode::NonEmpty, cmd).await;

        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 0);
        let watcher = fetch_watcher(&db, &watcher.id).await;
        assert!(watcher.last_hash.is_some());
        assert!(watcher.last_excerpt.is_none());

        fs::write(&output, "alert").expect("write alert");
        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 1);
        let watcher = fetch_watcher(&db, &watcher.id).await;

        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 1);

        fs::write(&output, "alert 2").expect("write alert 2");
        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert_eq!(pending_events(&db).await, 2);
    }

    #[tokio::test]
    async fn timeout_is_contained_and_records_no_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("kairo.db"))
            .await
            .expect("open database");
        let notify = Notify::new();
        let watcher = test_watcher(&db, WatcherMode::NonEmpty, "sleep 30".to_string()).await;

        let started = Instant::now();
        execute_watcher_check(&db, &watcher, &ScheduleTimezone::Utc, &notify).await;
        assert!(started.elapsed() < Duration::from_secs(20));
        assert_eq!(pending_events(&db).await, 0);
    }
}
