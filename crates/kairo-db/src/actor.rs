use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::thread;

use kairo_core::{
    new_event_id, new_memory_id, new_run_id, new_schedule_id, new_source_id, new_thread_id,
    new_watcher_id, next_schedule_epoch_ms_after_occurrence, now_epoch_ms, AgentMode, EventRecord,
    EventStatus, MemoryKind, MemoryRecord, NewEvent, RunCompletion, RunRecord, RunStage, RunStatus,
    ScheduleRecord, SourceRecord, ThreadPriority, ThreadRecord, ThreadStatus, WatcherMode,
    WatcherRecord, MAX_COALESCE_EVENTS,
};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, Value as SqlValue, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::error::DbError;
use crate::migrations::{configure_pragmas, run_migrations};

const DB_CHANNEL_CAPACITY: usize = 256;
const WRITER_THREAD_NAME: &str = "kairo-db-writer";
const LEASE_EXPIRED_ERROR: &str = "lease expired (crash recovery)";

const EVENT_COLUMNS: &str = "id, agent_id, event_type, entity_id, dedup_key, payload_json, \
                            priority, status, wakeup_depth, available_at, created_at";

const RUN_COLUMNS: &str = "id, agent_id, event_id, entity_id, runner_name, stage, status, \
                          tokens_in, tokens_cached, tokens_out, cost_usd, summary, error_text, \
                          started_at, finished_at";

const MEMORY_COLUMNS: &str = "id, agent_id, entity_id, kind, content, confidence, \
                             source_run_id, expires_at, archived, created_at, updated_at";

const MEMORY_COLUMNS_QUALIFIED: &str = "memories.id, memories.agent_id, memories.entity_id, \
                                        memories.kind, memories.content, memories.confidence, \
                                        memories.source_run_id, memories.expires_at, \
                                        memories.archived, memories.created_at, memories.updated_at";

const SCHEDULE_COLUMNS: &str = "id, agent_id, entity_id, cron_expr, spec_json, next_run_at, \
                                event_type, payload_json, wakeup_depth, enabled, created_by_run";

const THREAD_COLUMNS: &str = "id, agent_id, title, status, priority, entity_id, next_step, \
                              notes, created_at, updated_at";

const WATCHER_COLUMNS: &str = "id, agent_id, cmd, interval_secs, mode, event_type, entity_id, \
                               reason, active_hours, emit_initial, last_hash, last_excerpt, \
                               last_checked_at, next_check_at, enabled";

const SOURCE_COLUMNS: &str = "id, cmd, interval_secs, cursor, last_checked_at, next_check_at, \
                              enabled";

const UNLOCKED_EVENT_FILTER: &str = "NOT EXISTS (
    SELECT 1 FROM entity_locks
    WHERE lock_key = CASE
        WHEN events.entity_id IS NULL THEN events.agent_id
        ELSE events.agent_id || ':' || events.entity_id
    END
)";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EmitResult {
    Inserted { id: String },
    Deduplicated,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ClaimedEvent {
    pub event: EventRecord,
    pub run_id: String,
    pub lock_key: String,
    pub coalesced: Vec<EventRecord>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewMemory {
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub kind: MemoryKind,
    pub content: String,
    pub confidence: f64,
    pub source_run_id: Option<String>,
    pub expires_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewSchedule {
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub cron_expr: Option<String>,
    pub spec_json: Option<String>,
    pub next_run_at: i64,
    pub event_type: String,
    pub payload_json: String,
    pub wakeup_depth: i64,
    pub created_by_run: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigScheduleSync {
    pub id: String,
    pub entity_id: Option<String>,
    pub cron_expr: Option<String>,
    pub spec_json: Option<String>,
    pub next_run_at: i64,
    pub event_type: String,
    pub payload_json: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewThread {
    pub agent_id: String,
    pub title: String,
    pub priority: ThreadPriority,
    pub entity_id: Option<String>,
    pub next_step: Option<String>,
    pub notes: Option<String>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadUpdate {
    pub agent_id: String,
    pub id: String,
    pub title: Option<String>,
    pub status: Option<ThreadStatus>,
    pub priority: Option<ThreadPriority>,
    pub entity_id: Option<String>,
    pub next_step: Option<String>,
    pub notes: Option<String>,
    pub now_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewWatcher {
    pub id: Option<String>,
    pub agent_id: String,
    pub cmd: String,
    pub interval_secs: u64,
    pub mode: WatcherMode,
    pub event_type: String,
    pub entity_id: Option<String>,
    pub reason: Option<String>,
    pub active_hours: Option<String>,
    pub emit_initial: bool,
    pub next_check_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigWatcherSync {
    pub id: String,
    pub cmd: String,
    pub interval_secs: u64,
    pub mode: WatcherMode,
    pub event_type: String,
    pub entity_id: Option<String>,
    pub reason: Option<String>,
    pub active_hours: Option<String>,
    pub emit_initial: bool,
    pub next_check_at: i64,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WatcherCheck {
    pub id: String,
    pub checked_at: i64,
    pub next_check_at: i64,
    pub last_hash: Option<String>,
    pub last_excerpt: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewSource {
    pub id: Option<String>,
    pub cmd: String,
    pub interval_secs: u64,
    pub next_check_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigSourceSync {
    pub id: String,
    pub cmd: String,
    pub interval_secs: u64,
    pub next_check_at: i64,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceCheck {
    pub id: String,
    pub checked_at: i64,
    pub next_check_at: i64,
    pub cursor: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionAttachment {
    pub agent_id: String,
    pub session_pid: Option<i64>,
    pub wake_cmd: Option<String>,
    pub attached_at: i64,
    pub last_seen_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct NewStandaloneRun {
    pub agent_id: String,
    pub event_id: Option<String>,
    pub entity_id: Option<String>,
    pub runner_name: String,
    pub stage: RunStage,
    pub status: RunStatus,
    pub tokens_in: i64,
    pub tokens_cached: i64,
    pub tokens_out: i64,
    pub cost_usd: f64,
    pub summary: Option<String>,
    pub error_text: Option<String>,
    pub started_at: i64,
    pub finished_at: i64,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CostReportRow {
    pub agent_id: String,
    pub stage: RunStage,
    pub run_count: u64,
    pub tokens_in: i64,
    pub tokens_cached: i64,
    pub tokens_out: i64,
    pub cost_usd: f64,
}

#[derive(Debug, Clone)]
pub struct DbHandle {
    tx: mpsc::Sender<DbCommand>,
}

impl DbHandle {
    pub async fn open(path: &Path) -> Result<Self, DbError> {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent)?;
        }

        let (ready_tx, ready_rx) = oneshot::channel::<Result<(), DbError>>();
        let (command_tx, command_rx) = mpsc::channel::<DbCommand>(DB_CHANNEL_CAPACITY);
        let db_path = path.to_path_buf();

        thread::Builder::new()
            .name(WRITER_THREAD_NAME.to_string())
            .spawn(move || {
                let setup =
                    Connection::open(&db_path)
                        .map_err(DbError::from)
                        .and_then(|connection| {
                            configure_pragmas(&connection)?;
                            run_migrations(&connection)?;
                            Ok(connection)
                        });

                match setup {
                    Ok(connection) => {
                        if ready_tx.send(Ok(())).is_ok() {
                            writer_loop(connection, command_rx);
                        }
                    }
                    Err(error) => {
                        let _ = ready_tx.send(Err(error));
                    }
                }
            })
            .map_err(DbError::Io)?;

        match ready_rx.await {
            Ok(Ok(())) => Ok(Self { tx: command_tx }),
            Ok(Err(error)) => Err(error),
            Err(_) => Err(DbError::ChannelClosed),
        }
    }

    pub async fn emit_event(&self, event: NewEvent) -> Result<EmitResult, DbError> {
        self.request(|reply| DbCommand::EmitEvent { event, reply })
            .await
    }

    pub async fn claim_next_event(
        &self,
        now_ms: i64,
        lease_ms: i64,
        paused_agents: HashSet<String>,
        runner_by_agent: HashMap<String, String>,
    ) -> Result<Option<ClaimedEvent>, DbError> {
        self.request(|reply| DbCommand::ClaimNextEvent {
            now_ms,
            lease_ms,
            paused_agents,
            runner_by_agent,
            reply,
        })
        .await
    }

    pub async fn renew_lease(
        &self,
        lock_key: String,
        holder_run_id: String,
        new_leased_until: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::RenewLease {
            lock_key,
            holder_run_id,
            new_leased_until,
            reply,
        })
        .await
    }

    pub async fn lease_is_live(
        &self,
        lock_key: String,
        holder_run_id: String,
        now_ms: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::LeaseIsLive {
            lock_key,
            holder_run_id,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn claim_session_event(
        &self,
        agent_id: String,
        now_ms: i64,
        lease_ms: i64,
        require_triaged: bool,
        runner_name: String,
        coalesce_max_events: usize,
    ) -> Result<Option<(ClaimedEvent, bool)>, DbError> {
        self.request(|reply| DbCommand::ClaimSessionEvent {
            agent_id,
            now_ms,
            lease_ms,
            require_triaged,
            runner_name,
            coalesce_max_events,
            reply,
        })
        .await
    }

    pub async fn drain_inbox_events(
        &self,
        agent_id: String,
        run_id: String,
        active_entity_id: Option<String>,
        max_events: usize,
        now_ms: i64,
    ) -> Result<Vec<EventRecord>, DbError> {
        self.request(|reply| DbCommand::DrainInbox {
            agent_id,
            run_id,
            active_entity_id,
            max_events,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn claim_pending_steer_event(
        &self,
        agent_id: String,
        active_run_id: String,
        min_priority: i64,
        now_ms: i64,
    ) -> Result<Option<(EventRecord, u64)>, DbError> {
        self.request(|reply| DbCommand::ClaimPendingSteerEvent {
            agent_id,
            active_run_id,
            min_priority,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn peek_ready_event_for_wake(
        &self,
        agent_id: String,
        now_ms: i64,
    ) -> Result<Option<(EventRecord, u64)>, DbError> {
        self.request(|reply| DbCommand::PeekReadyEventForWake {
            agent_id,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn count_ready_events(
        &self,
        agent_id: String,
        now_ms: i64,
        include_untriaged: bool,
    ) -> Result<u64, DbError> {
        self.request(|reply| DbCommand::CountReadyEvents {
            agent_id,
            now_ms,
            include_untriaged,
            reply,
        })
        .await
    }

    pub async fn complete_run(
        &self,
        run_id: String,
        event_id: Option<String>,
        lock_key: String,
        completion: RunCompletion,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::CompleteRun {
            run_id,
            event_id,
            lock_key,
            completion,
            reply,
        })
        .await
    }

    pub async fn mark_event_ready_for_session(
        &self,
        run_id: String,
        event_id: String,
        lock_key: String,
        finished_at: i64,
        summary: String,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::MarkEventReadyForSession {
            run_id,
            event_id,
            lock_key,
            finished_at,
            summary,
            reply,
        })
        .await
    }

    pub async fn defer_event(
        &self,
        run_id: String,
        event_id: String,
        lock_key: String,
        new_available_at: i64,
        completion: RunCompletion,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::DeferEvent {
            run_id,
            event_id,
            lock_key,
            new_available_at,
            completion,
            reply,
        })
        .await
    }

    pub async fn set_agent_mode(
        &self,
        agent_id: String,
        mode: AgentMode,
        now_ms: i64,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::SetAgentMode {
            agent_id,
            mode,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn get_agent_modes(&self) -> Result<HashMap<String, AgentMode>, DbError> {
        self.request(|reply| DbCommand::GetAgentModes { reply })
            .await
    }

    pub async fn list_runs(
        &self,
        agent_id: Option<String>,
        limit: usize,
    ) -> Result<Vec<RunRecord>, DbError> {
        self.request(|reply| DbCommand::ListRuns {
            agent_id,
            limit,
            reply,
        })
        .await
    }

    pub async fn sum_agent_cost_since(
        &self,
        agent_id: String,
        since_ms: i64,
    ) -> Result<f64, DbError> {
        self.request(|reply| DbCommand::SumAgentCostSince {
            agent_id,
            since_ms,
            reply,
        })
        .await
    }

    pub async fn cost_report(
        &self,
        since_ms: i64,
        agent_id: Option<String>,
    ) -> Result<Vec<CostReportRow>, DbError> {
        self.request(|reply| DbCommand::CostReport {
            since_ms,
            agent_id,
            reply,
        })
        .await
    }

    pub async fn last_entity_run_started_at(
        &self,
        agent_id: String,
        entity_id: Option<String>,
        exclude_run_id: Option<String>,
    ) -> Result<Option<i64>, DbError> {
        self.request(|reply| DbCommand::LastEntityRunStartedAt {
            agent_id,
            entity_id,
            exclude_run_id,
            reply,
        })
        .await
    }

    pub async fn record_standalone_run(&self, run: NewStandaloneRun) -> Result<String, DbError> {
        self.request(|reply| DbCommand::RecordStandaloneRun { run, reply })
            .await
    }

    pub async fn count_event_failed_runs(&self, event_id: String) -> Result<u64, DbError> {
        self.request(|reply| DbCommand::CountEventFailedRuns { event_id, reply })
            .await
    }

    pub async fn get_event(&self, id: String) -> Result<Option<EventRecord>, DbError> {
        self.request(|reply| DbCommand::GetEvent { id, reply })
            .await
    }

    pub async fn count_pending_events(&self, agent_id: Option<String>) -> Result<u64, DbError> {
        self.request(|reply| DbCommand::CountPendingEvents { agent_id, reply })
            .await
    }

    pub async fn put_memory(&self, memory: NewMemory) -> Result<String, DbError> {
        self.request(|reply| DbCommand::PutMemory { memory, reply })
            .await
    }

    pub async fn query_memories(
        &self,
        agent_id: String,
        query: String,
        entity_id: Option<String>,
        limit: usize,
        now_ms: i64,
    ) -> Result<Vec<MemoryRecord>, DbError> {
        self.request(|reply| DbCommand::QueryMemories {
            agent_id,
            query,
            entity_id,
            limit,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn recent_memories(
        &self,
        agent_id: String,
        entity_id: Option<String>,
        limit: usize,
        now_ms: i64,
    ) -> Result<Vec<MemoryRecord>, DbError> {
        self.request(|reply| DbCommand::RecentMemories {
            agent_id,
            entity_id,
            limit,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn list_recent_memories_all_entities(
        &self,
        agent_id: String,
        since_ms: i64,
        limit: usize,
    ) -> Result<Vec<MemoryRecord>, DbError> {
        self.request(|reply| DbCommand::ListRecentMemoriesAllEntities {
            agent_id,
            since_ms,
            limit,
            reply,
        })
        .await
    }

    pub async fn list_recent_memories_for_agent(
        &self,
        agent_id: String,
        limit: usize,
        now_ms: i64,
    ) -> Result<Vec<MemoryRecord>, DbError> {
        self.request(|reply| DbCommand::ListRecentMemoriesForAgent {
            agent_id,
            limit,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn archive_expired_memories(&self, now_ms: i64) -> Result<u64, DbError> {
        self.request(|reply| DbCommand::ArchiveExpiredMemories { now_ms, reply })
            .await
    }

    pub async fn archive_memories_by_ids(
        &self,
        agent_id: String,
        ids: Vec<String>,
        now_ms: i64,
    ) -> Result<u64, DbError> {
        self.request(|reply| DbCommand::ArchiveMemoriesByIds {
            agent_id,
            ids,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn attach_session(&self, attachment: SessionAttachment) -> Result<(), DbError> {
        self.request(|reply| DbCommand::AttachSession { attachment, reply })
            .await
    }

    pub async fn detach_session(&self, agent_id: String) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::DetachSession { agent_id, reply })
            .await
    }

    pub async fn get_session_attachment(
        &self,
        agent_id: String,
    ) -> Result<Option<SessionAttachment>, DbError> {
        self.request(|reply| DbCommand::GetSessionAttachment { agent_id, reply })
            .await
    }

    pub async fn list_session_attachments(&self) -> Result<Vec<SessionAttachment>, DbError> {
        self.request(|reply| DbCommand::ListSessionAttachments { reply })
            .await
    }

    pub async fn touch_session_attachment(
        &self,
        agent_id: String,
        now_ms: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::TouchSessionAttachment {
            agent_id,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn add_schedule(&self, schedule: NewSchedule) -> Result<String, DbError> {
        self.request(|reply| DbCommand::AddSchedule { schedule, reply })
            .await
    }

    pub async fn sync_config_schedules(
        &self,
        agent_id: String,
        schedules: Vec<ConfigScheduleSync>,
        _now_ms: i64,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::SyncConfigSchedules {
            agent_id,
            schedules,
            reply,
        })
        .await
    }

    pub async fn disable_orphan_config_schedules(
        &self,
        active_agents: HashSet<String>,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::DisableOrphanConfigSchedules {
            active_agents,
            reply,
        })
        .await
    }

    pub async fn cancel_schedule(
        &self,
        agent_id: Option<String>,
        schedule_id: String,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::CancelSchedule {
            agent_id,
            schedule_id,
            reply,
        })
        .await
    }

    pub async fn list_schedules(
        &self,
        agent_id: Option<String>,
        only_enabled: bool,
    ) -> Result<Vec<ScheduleRecord>, DbError> {
        self.request(|reply| DbCommand::ListSchedules {
            agent_id,
            only_enabled,
            reply,
        })
        .await
    }

    pub async fn fire_due_schedules(&self, now_ms: i64) -> Result<usize, DbError> {
        self.fire_due_schedules_with_skip(now_ms, HashSet::new())
            .await
    }

    pub async fn fire_due_schedules_with_skip(
        &self,
        now_ms: i64,
        skip_agents: HashSet<String>,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::FireDueSchedules {
            now_ms,
            skip_agents,
            reply,
        })
        .await
    }

    pub async fn add_thread(&self, thread: NewThread) -> Result<String, DbError> {
        self.request(|reply| DbCommand::AddThread { thread, reply })
            .await
    }

    pub async fn update_thread(&self, update: ThreadUpdate) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::UpdateThread { update, reply })
            .await
    }

    pub async fn close_thread(
        &self,
        agent_id: String,
        thread_id: String,
        now_ms: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::CloseThread {
            agent_id,
            thread_id,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn get_thread(
        &self,
        agent_id: String,
        thread_id: String,
    ) -> Result<Option<ThreadRecord>, DbError> {
        self.request(|reply| DbCommand::GetThread {
            agent_id,
            thread_id,
            reply,
        })
        .await
    }

    pub async fn list_threads(
        &self,
        agent_id: Option<String>,
        status: Option<ThreadStatus>,
        limit: usize,
    ) -> Result<Vec<ThreadRecord>, DbError> {
        self.request(|reply| DbCommand::ListThreads {
            agent_id,
            status,
            limit,
            reply,
        })
        .await
    }

    pub async fn add_watcher(&self, watcher: NewWatcher) -> Result<String, DbError> {
        self.request(|reply| DbCommand::AddWatcher { watcher, reply })
            .await
    }

    pub async fn remove_watcher(
        &self,
        agent_id: String,
        watcher_id: String,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::RemoveWatcher {
            agent_id,
            watcher_id,
            reply,
        })
        .await
    }

    pub async fn list_watchers(
        &self,
        agent_id: Option<String>,
        only_enabled: bool,
    ) -> Result<Vec<WatcherRecord>, DbError> {
        self.request(|reply| DbCommand::ListWatchers {
            agent_id,
            only_enabled,
            reply,
        })
        .await
    }

    pub async fn claim_due_watchers(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> Result<Vec<WatcherRecord>, DbError> {
        self.request(|reply| DbCommand::ClaimDueWatchers {
            now_ms,
            limit,
            reply,
        })
        .await
    }

    pub async fn record_watcher_check(&self, check: WatcherCheck) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::RecordWatcherCheck { check, reply })
            .await
    }

    pub async fn sync_config_watchers(
        &self,
        agent_id: String,
        watchers: Vec<ConfigWatcherSync>,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::SyncConfigWatchers {
            agent_id,
            watchers,
            reply,
        })
        .await
    }

    pub async fn disable_orphan_config_watchers(
        &self,
        active_agents: HashSet<String>,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::DisableOrphanConfigWatchers {
            active_agents,
            reply,
        })
        .await
    }

    pub async fn add_source(&self, source: NewSource) -> Result<String, DbError> {
        self.request(|reply| DbCommand::AddSource { source, reply })
            .await
    }

    pub async fn remove_source(&self, id: String) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::RemoveSource { id, reply })
            .await
    }

    pub async fn list_sources(&self, only_enabled: bool) -> Result<Vec<SourceRecord>, DbError> {
        self.request(|reply| DbCommand::ListSources {
            only_enabled,
            reply,
        })
        .await
    }

    pub async fn sync_config_sources(&self, sources: Vec<ConfigSourceSync>) -> Result<(), DbError> {
        self.request(|reply| DbCommand::SyncConfigSources { sources, reply })
            .await
    }

    pub async fn claim_due_sources(&self, now_ms: i64) -> Result<Vec<SourceRecord>, DbError> {
        self.request(|reply| DbCommand::ClaimDueSources { now_ms, reply })
            .await
    }

    pub async fn record_source_check(
        &self,
        check: SourceCheck,
        events: Vec<NewEvent>,
    ) -> Result<usize, DbError> {
        self.request(|reply| DbCommand::RecordSourceCheck {
            check,
            events,
            reply,
        })
        .await
    }

    pub async fn get_run(&self, id: String) -> Result<Option<RunRecord>, DbError> {
        self.request(|reply| DbCommand::GetRun { id, reply }).await
    }

    async fn request<T>(
        &self,
        build: impl FnOnce(oneshot::Sender<Result<T, DbError>>) -> DbCommand,
    ) -> Result<T, DbError> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.tx
            .send(build(reply_tx))
            .await
            .map_err(|_| DbError::ChannelClosed)?;
        reply_rx.await.map_err(|_| DbError::ChannelClosed)?
    }
}

enum DbCommand {
    EmitEvent {
        event: NewEvent,
        reply: oneshot::Sender<Result<EmitResult, DbError>>,
    },
    ClaimNextEvent {
        now_ms: i64,
        lease_ms: i64,
        paused_agents: HashSet<String>,
        runner_by_agent: HashMap<String, String>,
        reply: oneshot::Sender<Result<Option<ClaimedEvent>, DbError>>,
    },
    RenewLease {
        lock_key: String,
        holder_run_id: String,
        new_leased_until: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    LeaseIsLive {
        lock_key: String,
        holder_run_id: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    ClaimSessionEvent {
        agent_id: String,
        now_ms: i64,
        lease_ms: i64,
        require_triaged: bool,
        runner_name: String,
        coalesce_max_events: usize,
        reply: oneshot::Sender<Result<Option<(ClaimedEvent, bool)>, DbError>>,
    },
    DrainInbox {
        agent_id: String,
        run_id: String,
        active_entity_id: Option<String>,
        max_events: usize,
        now_ms: i64,
        reply: oneshot::Sender<Result<Vec<EventRecord>, DbError>>,
    },
    ClaimPendingSteerEvent {
        agent_id: String,
        active_run_id: String,
        min_priority: i64,
        now_ms: i64,
        reply: oneshot::Sender<Result<Option<(EventRecord, u64)>, DbError>>,
    },
    PeekReadyEventForWake {
        agent_id: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<Option<(EventRecord, u64)>, DbError>>,
    },
    CountReadyEvents {
        agent_id: String,
        now_ms: i64,
        include_untriaged: bool,
        reply: oneshot::Sender<Result<u64, DbError>>,
    },
    CompleteRun {
        run_id: String,
        event_id: Option<String>,
        lock_key: String,
        completion: RunCompletion,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    MarkEventReadyForSession {
        run_id: String,
        event_id: String,
        lock_key: String,
        finished_at: i64,
        summary: String,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    DeferEvent {
        run_id: String,
        event_id: String,
        lock_key: String,
        new_available_at: i64,
        completion: RunCompletion,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    SetAgentMode {
        agent_id: String,
        mode: AgentMode,
        now_ms: i64,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    GetAgentModes {
        reply: oneshot::Sender<Result<HashMap<String, AgentMode>, DbError>>,
    },
    ListRuns {
        agent_id: Option<String>,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<RunRecord>, DbError>>,
    },
    SumAgentCostSince {
        agent_id: String,
        since_ms: i64,
        reply: oneshot::Sender<Result<f64, DbError>>,
    },
    CostReport {
        since_ms: i64,
        agent_id: Option<String>,
        reply: oneshot::Sender<Result<Vec<CostReportRow>, DbError>>,
    },
    LastEntityRunStartedAt {
        agent_id: String,
        entity_id: Option<String>,
        exclude_run_id: Option<String>,
        reply: oneshot::Sender<Result<Option<i64>, DbError>>,
    },
    RecordStandaloneRun {
        run: NewStandaloneRun,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    CountEventFailedRuns {
        event_id: String,
        reply: oneshot::Sender<Result<u64, DbError>>,
    },
    GetEvent {
        id: String,
        reply: oneshot::Sender<Result<Option<EventRecord>, DbError>>,
    },
    CountPendingEvents {
        agent_id: Option<String>,
        reply: oneshot::Sender<Result<u64, DbError>>,
    },
    PutMemory {
        memory: NewMemory,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    QueryMemories {
        agent_id: String,
        query: String,
        entity_id: Option<String>,
        limit: usize,
        now_ms: i64,
        reply: oneshot::Sender<Result<Vec<MemoryRecord>, DbError>>,
    },
    RecentMemories {
        agent_id: String,
        entity_id: Option<String>,
        limit: usize,
        now_ms: i64,
        reply: oneshot::Sender<Result<Vec<MemoryRecord>, DbError>>,
    },
    ListRecentMemoriesAllEntities {
        agent_id: String,
        since_ms: i64,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<MemoryRecord>, DbError>>,
    },
    ListRecentMemoriesForAgent {
        agent_id: String,
        limit: usize,
        now_ms: i64,
        reply: oneshot::Sender<Result<Vec<MemoryRecord>, DbError>>,
    },
    ArchiveExpiredMemories {
        now_ms: i64,
        reply: oneshot::Sender<Result<u64, DbError>>,
    },
    ArchiveMemoriesByIds {
        agent_id: String,
        ids: Vec<String>,
        now_ms: i64,
        reply: oneshot::Sender<Result<u64, DbError>>,
    },
    AttachSession {
        attachment: SessionAttachment,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    DetachSession {
        agent_id: String,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    GetSessionAttachment {
        agent_id: String,
        reply: oneshot::Sender<Result<Option<SessionAttachment>, DbError>>,
    },
    ListSessionAttachments {
        reply: oneshot::Sender<Result<Vec<SessionAttachment>, DbError>>,
    },
    TouchSessionAttachment {
        agent_id: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    AddSchedule {
        schedule: NewSchedule,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    SyncConfigSchedules {
        agent_id: String,
        schedules: Vec<ConfigScheduleSync>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    DisableOrphanConfigSchedules {
        active_agents: HashSet<String>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    CancelSchedule {
        agent_id: Option<String>,
        schedule_id: String,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    ListSchedules {
        agent_id: Option<String>,
        only_enabled: bool,
        reply: oneshot::Sender<Result<Vec<ScheduleRecord>, DbError>>,
    },
    FireDueSchedules {
        now_ms: i64,
        skip_agents: HashSet<String>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    AddThread {
        thread: NewThread,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    UpdateThread {
        update: ThreadUpdate,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    CloseThread {
        agent_id: String,
        thread_id: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    GetThread {
        agent_id: String,
        thread_id: String,
        reply: oneshot::Sender<Result<Option<ThreadRecord>, DbError>>,
    },
    ListThreads {
        agent_id: Option<String>,
        status: Option<ThreadStatus>,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<ThreadRecord>, DbError>>,
    },
    AddWatcher {
        watcher: NewWatcher,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    RemoveWatcher {
        agent_id: String,
        watcher_id: String,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    ListWatchers {
        agent_id: Option<String>,
        only_enabled: bool,
        reply: oneshot::Sender<Result<Vec<WatcherRecord>, DbError>>,
    },
    ClaimDueWatchers {
        now_ms: i64,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<WatcherRecord>, DbError>>,
    },
    RecordWatcherCheck {
        check: WatcherCheck,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    SyncConfigWatchers {
        agent_id: String,
        watchers: Vec<ConfigWatcherSync>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    DisableOrphanConfigWatchers {
        active_agents: HashSet<String>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    AddSource {
        source: NewSource,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    RemoveSource {
        id: String,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    ListSources {
        only_enabled: bool,
        reply: oneshot::Sender<Result<Vec<SourceRecord>, DbError>>,
    },
    SyncConfigSources {
        sources: Vec<ConfigSourceSync>,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    ClaimDueSources {
        now_ms: i64,
        reply: oneshot::Sender<Result<Vec<SourceRecord>, DbError>>,
    },
    RecordSourceCheck {
        check: SourceCheck,
        events: Vec<NewEvent>,
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    GetRun {
        id: String,
        reply: oneshot::Sender<Result<Option<RunRecord>, DbError>>,
    },
}

fn writer_loop(mut connection: Connection, mut rx: mpsc::Receiver<DbCommand>) {
    while let Some(command) = rx.blocking_recv() {
        match command {
            DbCommand::EmitEvent { event, reply } => {
                let _ = reply.send(emit_event_sync(&connection, &event));
            }
            DbCommand::ClaimNextEvent {
                now_ms,
                lease_ms,
                paused_agents,
                runner_by_agent,
                reply,
            } => {
                let result = claim_next_event_sync(
                    &mut connection,
                    now_ms,
                    lease_ms,
                    &paused_agents,
                    &runner_by_agent,
                );
                let _ = reply.send(result);
            }
            DbCommand::RenewLease {
                lock_key,
                holder_run_id,
                new_leased_until,
                reply,
            } => {
                let result =
                    renew_lease_sync(&connection, &lock_key, &holder_run_id, new_leased_until);
                let _ = reply.send(result);
            }
            DbCommand::LeaseIsLive {
                lock_key,
                holder_run_id,
                now_ms,
                reply,
            } => {
                let result = lease_is_live_sync(&connection, &lock_key, &holder_run_id, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::ClaimSessionEvent {
                agent_id,
                now_ms,
                lease_ms,
                require_triaged,
                runner_name,
                coalesce_max_events,
                reply,
            } => {
                let result = claim_session_event_sync(
                    &mut connection,
                    &agent_id,
                    now_ms,
                    lease_ms,
                    require_triaged,
                    &runner_name,
                    coalesce_max_events,
                );
                let _ = reply.send(result);
            }
            DbCommand::DrainInbox {
                agent_id,
                run_id,
                active_entity_id,
                max_events,
                now_ms,
                reply,
            } => {
                let result = drain_inbox_events_sync(
                    &mut connection,
                    &agent_id,
                    &run_id,
                    active_entity_id.as_deref(),
                    max_events,
                    now_ms,
                );
                let _ = reply.send(result);
            }
            DbCommand::ClaimPendingSteerEvent {
                agent_id,
                active_run_id,
                min_priority,
                now_ms,
                reply,
            } => {
                let result = claim_pending_steer_event_sync(
                    &mut connection,
                    &agent_id,
                    &active_run_id,
                    min_priority,
                    now_ms,
                );
                let _ = reply.send(result);
            }
            DbCommand::PeekReadyEventForWake {
                agent_id,
                now_ms,
                reply,
            } => {
                let result = peek_ready_event_for_wake_sync(&mut connection, &agent_id, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::CountReadyEvents {
                agent_id,
                now_ms,
                include_untriaged,
                reply,
            } => {
                let result =
                    count_ready_events_sync(&connection, &agent_id, now_ms, include_untriaged);
                let _ = reply.send(result);
            }
            DbCommand::CompleteRun {
                run_id,
                event_id,
                lock_key,
                completion,
                reply,
            } => {
                let result = complete_run_sync(
                    &mut connection,
                    &run_id,
                    event_id.as_deref(),
                    &lock_key,
                    &completion,
                );
                let _ = reply.send(result);
            }
            DbCommand::MarkEventReadyForSession {
                run_id,
                event_id,
                lock_key,
                finished_at,
                summary,
                reply,
            } => {
                let result = mark_event_ready_for_session_sync(
                    &mut connection,
                    &run_id,
                    &event_id,
                    &lock_key,
                    finished_at,
                    &summary,
                );
                let _ = reply.send(result);
            }
            DbCommand::DeferEvent {
                run_id,
                event_id,
                lock_key,
                new_available_at,
                completion,
                reply,
            } => {
                let result = defer_event_sync(
                    &mut connection,
                    &run_id,
                    &event_id,
                    &lock_key,
                    new_available_at,
                    &completion,
                );
                let _ = reply.send(result);
            }
            DbCommand::SetAgentMode {
                agent_id,
                mode,
                now_ms,
                reply,
            } => {
                let result = set_agent_mode_sync(&connection, &agent_id, mode, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::GetAgentModes { reply } => {
                let _ = reply.send(get_agent_modes_sync(&connection));
            }
            DbCommand::ListRuns {
                agent_id,
                limit,
                reply,
            } => {
                let result = list_runs_sync(&connection, agent_id.as_deref(), limit);
                let _ = reply.send(result);
            }
            DbCommand::SumAgentCostSince {
                agent_id,
                since_ms,
                reply,
            } => {
                let result = sum_agent_cost_since_sync(&connection, &agent_id, since_ms);
                let _ = reply.send(result);
            }
            DbCommand::CostReport {
                since_ms,
                agent_id,
                reply,
            } => {
                let result = cost_report_sync(&connection, since_ms, agent_id.as_deref());
                let _ = reply.send(result);
            }
            DbCommand::LastEntityRunStartedAt {
                agent_id,
                entity_id,
                exclude_run_id,
                reply,
            } => {
                let result = last_entity_run_started_at_sync(
                    &connection,
                    &agent_id,
                    entity_id.as_deref(),
                    exclude_run_id.as_deref(),
                );
                let _ = reply.send(result);
            }
            DbCommand::RecordStandaloneRun { run, reply } => {
                let _ = reply.send(record_standalone_run_sync(&connection, &run));
            }
            DbCommand::CountEventFailedRuns { event_id, reply } => {
                let result = count_event_failed_runs_sync(&connection, &event_id);
                let _ = reply.send(result);
            }
            DbCommand::GetEvent { id, reply } => {
                let result = get_event_sync(&connection, &id);
                let _ = reply.send(result);
            }
            DbCommand::CountPendingEvents { agent_id, reply } => {
                let result = count_pending_events_sync(&connection, agent_id.as_deref());
                let _ = reply.send(result);
            }
            DbCommand::PutMemory { memory, reply } => {
                let _ = reply.send(put_memory_sync(&connection, &memory));
            }
            DbCommand::QueryMemories {
                agent_id,
                query,
                entity_id,
                limit,
                now_ms,
                reply,
            } => {
                let result = query_memories_sync(
                    &connection,
                    &agent_id,
                    &query,
                    entity_id.as_deref(),
                    limit,
                    now_ms,
                );
                let _ = reply.send(result);
            }
            DbCommand::RecentMemories {
                agent_id,
                entity_id,
                limit,
                now_ms,
                reply,
            } => {
                let result = recent_memories_sync(
                    &connection,
                    &agent_id,
                    entity_id.as_deref(),
                    limit,
                    now_ms,
                );
                let _ = reply.send(result);
            }
            DbCommand::ListRecentMemoriesAllEntities {
                agent_id,
                since_ms,
                limit,
                reply,
            } => {
                let result =
                    list_recent_memories_all_entities_sync(&connection, &agent_id, since_ms, limit);
                let _ = reply.send(result);
            }
            DbCommand::ListRecentMemoriesForAgent {
                agent_id,
                limit,
                now_ms,
                reply,
            } => {
                let result =
                    list_recent_memories_for_agent_sync(&connection, &agent_id, limit, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::ArchiveExpiredMemories { now_ms, reply } => {
                let result = archive_expired_memories_sync(&connection, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::ArchiveMemoriesByIds {
                agent_id,
                ids,
                now_ms,
                reply,
            } => {
                let result = archive_memories_by_ids_sync(&connection, &agent_id, &ids, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::AttachSession { attachment, reply } => {
                let _ = reply.send(attach_session_sync(&connection, &attachment));
            }
            DbCommand::DetachSession { agent_id, reply } => {
                let _ = reply.send(detach_session_sync(&connection, &agent_id));
            }
            DbCommand::GetSessionAttachment { agent_id, reply } => {
                let _ = reply.send(get_session_attachment_sync(&connection, &agent_id));
            }
            DbCommand::ListSessionAttachments { reply } => {
                let _ = reply.send(list_session_attachments_sync(&connection));
            }
            DbCommand::TouchSessionAttachment {
                agent_id,
                now_ms,
                reply,
            } => {
                let _ = reply.send(touch_session_attachment_sync(
                    &connection,
                    &agent_id,
                    now_ms,
                ));
            }
            DbCommand::AddSchedule { schedule, reply } => {
                let _ = reply.send(add_schedule_sync(&connection, &schedule));
            }
            DbCommand::SyncConfigSchedules {
                agent_id,
                schedules,
                reply,
            } => {
                let result = sync_config_schedules_sync(&mut connection, &agent_id, &schedules);
                let _ = reply.send(result);
            }
            DbCommand::DisableOrphanConfigSchedules {
                active_agents,
                reply,
            } => {
                let result = disable_orphan_config_schedules_sync(&mut connection, &active_agents);
                let _ = reply.send(result);
            }
            DbCommand::CancelSchedule {
                agent_id,
                schedule_id,
                reply,
            } => {
                let result = cancel_schedule_sync(&connection, agent_id.as_deref(), &schedule_id);
                let _ = reply.send(result);
            }
            DbCommand::ListSchedules {
                agent_id,
                only_enabled,
                reply,
            } => {
                let result = list_schedules_sync(&connection, agent_id.as_deref(), only_enabled);
                let _ = reply.send(result);
            }
            DbCommand::FireDueSchedules {
                now_ms,
                skip_agents,
                reply,
            } => {
                let result = fire_due_schedules_sync(&mut connection, now_ms, &skip_agents);
                let _ = reply.send(result);
            }
            DbCommand::AddThread { thread, reply } => {
                let _ = reply.send(add_thread_sync(&connection, &thread));
            }
            DbCommand::UpdateThread { update, reply } => {
                let _ = reply.send(update_thread_sync(&connection, &update));
            }
            DbCommand::CloseThread {
                agent_id,
                thread_id,
                now_ms,
                reply,
            } => {
                let _ = reply.send(close_thread_sync(
                    &connection,
                    &agent_id,
                    &thread_id,
                    now_ms,
                ));
            }
            DbCommand::GetThread {
                agent_id,
                thread_id,
                reply,
            } => {
                let _ = reply.send(get_thread_sync(&connection, &agent_id, &thread_id));
            }
            DbCommand::ListThreads {
                agent_id,
                status,
                limit,
                reply,
            } => {
                let result = list_threads_sync(&connection, agent_id.as_deref(), status, limit);
                let _ = reply.send(result);
            }
            DbCommand::AddWatcher { watcher, reply } => {
                let _ = reply.send(add_watcher_sync(&connection, &watcher));
            }
            DbCommand::RemoveWatcher {
                agent_id,
                watcher_id,
                reply,
            } => {
                let result = remove_watcher_sync(&connection, &agent_id, &watcher_id);
                let _ = reply.send(result);
            }
            DbCommand::ListWatchers {
                agent_id,
                only_enabled,
                reply,
            } => {
                let result = list_watchers_sync(&connection, agent_id.as_deref(), only_enabled);
                let _ = reply.send(result);
            }
            DbCommand::ClaimDueWatchers {
                now_ms,
                limit,
                reply,
            } => {
                let result = claim_due_watchers_sync(&mut connection, now_ms, limit);
                let _ = reply.send(result);
            }
            DbCommand::RecordWatcherCheck { check, reply } => {
                let _ = reply.send(record_watcher_check_sync(&connection, &check));
            }
            DbCommand::SyncConfigWatchers {
                agent_id,
                watchers,
                reply,
            } => {
                let result = sync_config_watchers_sync(&mut connection, &agent_id, &watchers);
                let _ = reply.send(result);
            }
            DbCommand::DisableOrphanConfigWatchers {
                active_agents,
                reply,
            } => {
                let result = disable_orphan_config_watchers_sync(&mut connection, &active_agents);
                let _ = reply.send(result);
            }
            DbCommand::AddSource { source, reply } => {
                let _ = reply.send(add_source_sync(&connection, &source));
            }
            DbCommand::RemoveSource { id, reply } => {
                let _ = reply.send(remove_source_sync(&connection, &id));
            }
            DbCommand::ListSources {
                only_enabled,
                reply,
            } => {
                let _ = reply.send(list_sources_sync(&connection, only_enabled));
            }
            DbCommand::SyncConfigSources { sources, reply } => {
                let _ = reply.send(sync_config_sources_sync(&mut connection, &sources));
            }
            DbCommand::ClaimDueSources { now_ms, reply } => {
                let _ = reply.send(claim_due_sources_sync(&mut connection, now_ms));
            }
            DbCommand::RecordSourceCheck {
                check,
                events,
                reply,
            } => {
                let _ = reply.send(record_source_check_sync(&mut connection, &check, &events));
            }
            DbCommand::GetRun { id, reply } => {
                let result = get_run_sync(&connection, &id);
                let _ = reply.send(result);
            }
        }
    }
}

fn emit_event_sync(connection: &Connection, event: &NewEvent) -> Result<EmitResult, DbError> {
    let id = new_event_id();
    let created_at = now_epoch_ms();

    let result = connection.execute(
        "INSERT INTO events (
            id, agent_id, event_type, entity_id, dedup_key, payload_json, priority, status,
            wakeup_depth, available_at, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)",
        params![
            id,
            event.agent_id,
            event.event_type,
            event.entity_id,
            event.dedup_key,
            event.payload_json,
            event.priority,
            EventStatus::Pending.as_str(),
            event.wakeup_depth,
            event.available_at,
            created_at,
        ],
    );

    match result {
        Ok(_) => Ok(EmitResult::Inserted { id }),
        Err(error) if is_unique_violation(&error) => Ok(EmitResult::Deduplicated),
        Err(error) => Err(DbError::Sqlite(error)),
    }
}

fn is_unique_violation(error: &rusqlite::Error) -> bool {
    matches!(
        error,
        rusqlite::Error::SqliteFailure(inner, _)
            if inner.code == rusqlite::ErrorCode::ConstraintViolation
                && inner.extended_code == rusqlite::ffi::SQLITE_CONSTRAINT_UNIQUE
    )
}

fn claim_next_event_sync(
    connection: &mut Connection,
    now_ms: i64,
    lease_ms: i64,
    paused_agents: &HashSet<String>,
    runner_by_agent: &HashMap<String, String>,
) -> Result<Option<ClaimedEvent>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    recover_expired_leases(&tx, now_ms)?;

    let candidates = {
        let paused_ids: Vec<&str> = paused_agents.iter().map(String::as_str).collect();

        let mut sql = format!(
            "SELECT {EVENT_COLUMNS}
             FROM events
             WHERE status = ?1
               AND available_at <= ?2
               AND triaged = 0
               AND NOT EXISTS (
                   SELECT 1 FROM entity_locks
                   WHERE lock_key = CASE
                       WHEN events.entity_id IS NULL THEN events.agent_id
                       ELSE events.agent_id || ':' || events.entity_id
                   END
               )"
        );

        let mut values = Vec::with_capacity(2 + paused_ids.len());
        values.push(SqlValue::Text(EventStatus::Pending.as_str().to_string()));
        values.push(SqlValue::Integer(now_ms));

        if !paused_ids.is_empty() {
            let placeholders = (0..paused_ids.len())
                .map(|index| format!("?{}", index + 3))
                .collect::<Vec<_>>()
                .join(", ");
            sql.push_str(&format!(" AND agent_id NOT IN ({placeholders})"));
            for agent_id in paused_ids {
                values.push(SqlValue::Text(agent_id.to_string()));
            }
        }

        sql.push_str(" ORDER BY priority DESC, created_at ASC LIMIT 1");

        let mut statement = tx.prepare(&sql)?;
        let mut rows = statement.query(rusqlite::params_from_iter(values))?;
        match rows.next()? {
            Some(row) => Some(event_from_row(row)?),
            None => None,
        }
    };

    let Some(mut event) = candidates else {
        tx.commit()?;
        return Ok(None);
    };
    let lock_key = entity_lock_key(&event.agent_id, event.entity_id.as_deref());

    let run_id = new_run_id();
    let runner_name = runner_by_agent
        .get(&event.agent_id)
        .cloned()
        .unwrap_or_else(|| "session".to_string());

    tx.execute(
        "INSERT INTO entity_locks (lock_key, holder_run_id, leased_until)
         VALUES (?1, ?2, ?3)",
        params![lock_key, run_id, now_ms.saturating_add(lease_ms)],
    )?;
    tx.execute(
        "UPDATE events SET status = ?2 WHERE id = ?1",
        params![event.id, EventStatus::Processing.as_str()],
    )?;
    tx.execute(
        "INSERT INTO runs (
            id, agent_id, event_id, entity_id, runner_name, stage, status,
            tokens_in, tokens_cached, tokens_out, cost_usd, summary, error_text,
            started_at, finished_at
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 0, 0, 0, NULL, NULL, ?8, NULL
         )",
        params![
            run_id,
            event.agent_id,
            event.id,
            event.entity_id,
            runner_name,
            RunStage::Execute.as_str(),
            RunStatus::Running.as_str(),
            now_ms,
        ],
    )?;
    tx.commit()?;

    event.status = EventStatus::Processing;
    Ok(Some(ClaimedEvent {
        event,
        run_id,
        lock_key,
        coalesced: Vec::new(),
    }))
}

fn recover_expired_leases(tx: &Transaction<'_>, now_ms: i64) -> Result<(), DbError> {
    let expired = {
        let mut statement = tx
            .prepare("SELECT lock_key, holder_run_id FROM entity_locks WHERE leased_until <= ?1")?;
        let rows = statement.query_map(params![now_ms], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    for (lock_key, run_id) in expired {
        tx.execute(
            "UPDATE runs
             SET status = ?2, error_text = ?3, finished_at = ?4
             WHERE id = ?1 AND status = ?5",
            params![
                run_id,
                RunStatus::Failed.as_str(),
                LEASE_EXPIRED_ERROR,
                now_ms,
                RunStatus::Running.as_str(),
            ],
        )?;
        tx.execute(
            "UPDATE events
             SET status = ?2, claimed_by_run = NULL, steered_at = NULL
             WHERE (id = (SELECT event_id FROM runs WHERE id = ?1) OR claimed_by_run = ?1)
               AND status = ?3",
            params![
                run_id,
                EventStatus::Pending.as_str(),
                EventStatus::Processing.as_str(),
            ],
        )?;
        tx.execute(
            "DELETE FROM entity_locks WHERE lock_key = ?1",
            params![lock_key],
        )?;
    }

    Ok(())
}

fn renew_lease_sync(
    connection: &Connection,
    lock_key: &str,
    holder_run_id: &str,
    new_leased_until: i64,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE entity_locks
         SET leased_until = ?3
         WHERE lock_key = ?1 AND holder_run_id = ?2",
        params![lock_key, holder_run_id, new_leased_until],
    )?;
    Ok(updated > 0)
}

fn lease_is_live_sync(
    connection: &Connection,
    lock_key: &str,
    holder_run_id: &str,
    now_ms: i64,
) -> Result<bool, DbError> {
    let live: bool = connection.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM entity_locks
            WHERE lock_key = ?1 AND holder_run_id = ?2 AND leased_until > ?3
         )",
        params![lock_key, holder_run_id, now_ms],
        |row| row.get(0),
    )?;
    Ok(live)
}

fn claim_session_event_sync(
    connection: &mut Connection,
    agent_id: &str,
    now_ms: i64,
    lease_ms: i64,
    require_triaged: bool,
    runner_name: &str,
    coalesce_max_events: usize,
) -> Result<Option<(ClaimedEvent, bool)>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    recover_expired_leases(&tx, now_ms)?;

    let selected = {
        let triaged_clause = if require_triaged {
            "AND triaged = 1"
        } else {
            ""
        };
        let order = if require_triaged {
            "ORDER BY priority DESC, created_at ASC"
        } else {
            "ORDER BY triaged DESC, priority DESC, created_at ASC"
        };
        let sql = format!(
            "SELECT {EVENT_COLUMNS}, triaged
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND available_at <= ?3
               AND {UNLOCKED_EVENT_FILTER}
               {triaged_clause}
             {order}
             LIMIT 1"
        );
        let mut statement = tx.prepare(&sql)?;
        let mut rows = statement.query(params![agent_id, EventStatus::Pending.as_str(), now_ms])?;
        match rows.next()? {
            Some(row) => {
                let event = event_from_row(row)?;
                let was_triaged: bool = row.get("triaged")?;
                Some((event, was_triaged))
            }
            None => None,
        }
    };

    let Some((mut event, was_triaged)) = selected else {
        tx.commit()?;
        return Ok(None);
    };

    let lock_key = entity_lock_key(&event.agent_id, event.entity_id.as_deref());
    let run_id = new_run_id();

    tx.execute(
        "INSERT INTO entity_locks (lock_key, holder_run_id, leased_until)
         VALUES (?1, ?2, ?3)",
        params![lock_key, run_id, now_ms.saturating_add(lease_ms)],
    )?;
    tx.execute(
        "UPDATE events SET status = ?2, claimed_by_run = ?3 WHERE id = ?1",
        params![event.id, EventStatus::Processing.as_str(), run_id],
    )?;

    let coalesce_max_events = coalesce_max_events.clamp(1, MAX_COALESCE_EVENTS);
    let mut coalesced = Vec::new();
    if coalesce_max_events > 1 {
        if let Some(entity_id) = event.entity_id.as_deref() {
            let limit = i64::try_from(coalesce_max_events - 1).unwrap_or(i64::MAX);
            let extras = {
                let mut statement = tx.prepare(&format!(
                    "SELECT {EVENT_COLUMNS}
                     FROM events
                     WHERE agent_id = ?1
                       AND entity_id = ?2
                       AND status = ?3
                       AND available_at <= ?4
                       AND id != ?5
                     ORDER BY priority DESC, created_at ASC, id ASC
                     LIMIT ?6"
                ))?;
                let rows = statement.query_map(
                    params![
                        event.agent_id,
                        entity_id,
                        EventStatus::Pending.as_str(),
                        now_ms,
                        event.id,
                        limit
                    ],
                    event_from_row,
                )?;
                let mut extras = Vec::new();
                for row in rows {
                    extras.push(row?);
                }
                extras
            };

            for mut extra in extras {
                tx.execute(
                    "UPDATE events
                     SET status = ?2, claimed_by_run = ?3
                     WHERE id = ?1",
                    params![extra.id, EventStatus::Processing.as_str(), run_id],
                )?;
                extra.status = EventStatus::Processing;
                coalesced.push(extra);
            }
        }
    }

    tx.execute(
        "INSERT INTO runs (
            id, agent_id, event_id, entity_id, runner_name, stage, status,
            tokens_in, tokens_cached, tokens_out, cost_usd, summary, error_text,
            started_at, finished_at
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, 0, 0, 0, NULL, NULL, ?8, NULL
         )",
        params![
            run_id,
            event.agent_id,
            event.id,
            event.entity_id,
            runner_name,
            RunStage::Execute.as_str(),
            RunStatus::Running.as_str(),
            now_ms,
        ],
    )?;
    tx.commit()?;

    event.status = EventStatus::Processing;
    Ok(Some((
        ClaimedEvent {
            event,
            run_id,
            lock_key,
            coalesced,
        },
        was_triaged,
    )))
}

fn drain_inbox_events_sync(
    connection: &mut Connection,
    agent_id: &str,
    run_id: &str,
    active_entity_id: Option<&str>,
    max_events: usize,
    now_ms: i64,
) -> Result<Vec<EventRecord>, DbError> {
    let max_events = max_events.clamp(1, MAX_COALESCE_EVENTS);
    let limit = i64::try_from(max_events).unwrap_or(i64::MAX);
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    recover_expired_leases(&tx, now_ms)?;

    let selected = {
        let mut statement = tx.prepare(&format!(
            "SELECT {EVENT_COLUMNS}
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND available_at <= ?3
               AND (
                   entity_id IS ?4
                   OR NOT EXISTS (
                       SELECT 1 FROM entity_locks
                       WHERE lock_key = CASE
                           WHEN events.entity_id IS NULL THEN events.agent_id
                           ELSE events.agent_id || ':' || events.entity_id
                       END
                       AND holder_run_id != ?5
                   )
               )
             ORDER BY priority DESC, created_at ASC, id ASC
             LIMIT ?6"
        ))?;
        let rows = statement.query_map(
            params![
                agent_id,
                EventStatus::Pending.as_str(),
                now_ms,
                active_entity_id,
                run_id,
                limit
            ],
            event_from_row,
        )?;
        let mut events = Vec::new();
        for row in rows {
            events.push(row?);
        }
        events
    };

    let mut absorbed = Vec::with_capacity(selected.len());
    for mut event in selected {
        tx.execute(
            "UPDATE events
             SET status = ?2, claimed_by_run = ?3
             WHERE id = ?1",
            params![event.id, EventStatus::Processing.as_str(), run_id],
        )?;
        event.status = EventStatus::Processing;
        absorbed.push(event);
    }

    tx.commit()?;
    Ok(absorbed)
}

fn claim_pending_steer_event_sync(
    connection: &mut Connection,
    agent_id: &str,
    active_run_id: &str,
    min_priority: i64,
    now_ms: i64,
) -> Result<Option<(EventRecord, u64)>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let count: i64 = tx.query_row(
        "SELECT COUNT(*)
         FROM events
         WHERE agent_id = ?1
           AND status = ?2
           AND available_at <= ?3
           AND priority >= ?4
           AND steered_at IS NULL
           AND NOT EXISTS (
               SELECT 1 FROM entity_locks
               WHERE lock_key = CASE
                   WHEN events.entity_id IS NULL THEN events.agent_id
                   ELSE events.agent_id || ':' || events.entity_id
               END
               AND holder_run_id != ?5
           )",
        params![
            agent_id,
            EventStatus::Pending.as_str(),
            now_ms,
            min_priority,
            active_run_id
        ],
        |row| row.get(0),
    )?;
    if count == 0 {
        tx.commit()?;
        return Ok(None);
    }
    let count = u64::try_from(count)
        .map_err(|_| DbError::InvalidData("negative steer event count".to_string()))?;

    let top = {
        let mut statement = tx.prepare(&format!(
            "SELECT {EVENT_COLUMNS}
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND available_at <= ?3
               AND priority >= ?4
               AND steered_at IS NULL
               AND NOT EXISTS (
                   SELECT 1 FROM entity_locks
                   WHERE lock_key = CASE
                       WHEN events.entity_id IS NULL THEN events.agent_id
                       ELSE events.agent_id || ':' || events.entity_id
                   END
                   AND holder_run_id != ?5
               )
             ORDER BY priority DESC, created_at ASC, id ASC
             LIMIT 1"
        ))?;
        let mut rows = statement.query(params![
            agent_id,
            EventStatus::Pending.as_str(),
            now_ms,
            min_priority,
            active_run_id
        ])?;
        match rows.next()? {
            Some(row) => Some(event_from_row(row)?),
            None => None,
        }
    };

    tx.execute(
        "UPDATE events
         SET steered_at = ?2
         WHERE agent_id = ?1
           AND status = ?3
           AND available_at <= ?4
           AND priority >= ?5
           AND steered_at IS NULL
           AND NOT EXISTS (
               SELECT 1 FROM entity_locks
               WHERE lock_key = CASE
                   WHEN events.entity_id IS NULL THEN events.agent_id
                   ELSE events.agent_id || ':' || events.entity_id
               END
               AND holder_run_id != ?6
           )",
        params![
            agent_id,
            now_ms,
            EventStatus::Pending.as_str(),
            now_ms,
            min_priority,
            active_run_id
        ],
    )?;
    tx.commit()?;

    Ok(top.map(|event| (event, count)))
}

fn peek_ready_event_for_wake_sync(
    connection: &mut Connection,
    agent_id: &str,
    now_ms: i64,
) -> Result<Option<(EventRecord, u64)>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    recover_expired_leases(&tx, now_ms)?;

    let event = {
        let mut statement = tx.prepare(&format!(
            "SELECT {EVENT_COLUMNS}
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND triaged = 1
               AND available_at <= ?3
               AND {UNLOCKED_EVENT_FILTER}
             ORDER BY priority DESC, created_at ASC
             LIMIT 1"
        ))?;
        let mut rows = statement.query(params![agent_id, EventStatus::Pending.as_str(), now_ms])?;
        match rows.next()? {
            Some(row) => Some(event_from_row(row)?),
            None => None,
        }
    };

    let Some(event) = event else {
        tx.commit()?;
        return Ok(None);
    };

    let count: i64 = tx.query_row(
        &format!(
            "SELECT COUNT(*)
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND triaged = 1
               AND available_at <= ?3
               AND {UNLOCKED_EVENT_FILTER}"
        ),
        params![agent_id, EventStatus::Pending.as_str(), now_ms],
        |row| row.get(0),
    )?;
    let count = u64::try_from(count)
        .map_err(|_| DbError::InvalidData("negative ready event count".to_string()))?;

    tx.commit()?;
    Ok(Some((event, count)))
}

fn count_ready_events_sync(
    connection: &Connection,
    agent_id: &str,
    now_ms: i64,
    include_untriaged: bool,
) -> Result<u64, DbError> {
    let triaged_clause = if include_untriaged {
        ""
    } else {
        "AND triaged = 1"
    };

    let count: i64 = connection.query_row(
        &format!(
            "SELECT COUNT(*)
             FROM events
             WHERE agent_id = ?1
               AND status = ?2
               AND available_at <= ?3
               AND {UNLOCKED_EVENT_FILTER}
               {triaged_clause}"
        ),
        params![agent_id, EventStatus::Pending.as_str(), now_ms],
        |row| row.get(0),
    )?;
    u64::try_from(count).map_err(|_| DbError::InvalidData("negative ready event count".to_string()))
}

fn complete_run_sync(
    connection: &mut Connection,
    run_id: &str,
    event_id: Option<&str>,
    lock_key: &str,
    completion: &RunCompletion,
) -> Result<(), DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let deleted = tx.execute(
        "DELETE FROM entity_locks WHERE lock_key = ?1 AND holder_run_id = ?2",
        params![lock_key, run_id],
    )?;
    if deleted == 0 {
        tx.commit()?;
        return Err(DbError::LeaseLost {
            run_id: run_id.to_string(),
        });
    }

    tx.execute(
        "UPDATE runs
         SET status = ?2, tokens_in = ?3, tokens_cached = ?4, tokens_out = ?5,
             cost_usd = ?6, summary = ?7, error_text = ?8, finished_at = ?9
         WHERE id = ?1 AND status = ?10",
        params![
            run_id,
            completion.status.as_str(),
            completion.tokens_in,
            completion.tokens_cached,
            completion.tokens_out,
            completion.cost_usd,
            completion.summary,
            completion.error_text,
            completion.finished_at,
            RunStatus::Running.as_str(),
        ],
    )?;
    if let Some(event_id) = event_id {
        tx.execute(
            "UPDATE events SET status = ?2, claimed_by_run = NULL WHERE id = ?1",
            params![event_id, completion.event_status.as_str()],
        )?;
    }

    if completion.event_status == EventStatus::Failed {
        match event_id {
            Some(event_id) => {
                tx.execute(
                    "UPDATE events
                     SET status = ?1, claimed_by_run = NULL, steered_at = NULL
                     WHERE claimed_by_run = ?2 AND id != ?3",
                    params![EventStatus::Pending.as_str(), run_id, event_id],
                )?;
            }
            None => {
                tx.execute(
                    "UPDATE events
                     SET status = ?1, claimed_by_run = NULL, steered_at = NULL
                     WHERE claimed_by_run = ?2",
                    params![EventStatus::Pending.as_str(), run_id],
                )?;
            }
        }
    } else {
        match event_id {
            Some(event_id) => {
                tx.execute(
                    "UPDATE events
                     SET status = ?1, claimed_by_run = NULL
                     WHERE claimed_by_run = ?2 AND id != ?3",
                    params![completion.event_status.as_str(), run_id, event_id],
                )?;
            }
            None => {
                tx.execute(
                    "UPDATE events
                     SET status = ?1, claimed_by_run = NULL
                     WHERE claimed_by_run = ?2",
                    params![completion.event_status.as_str(), run_id],
                )?;
            }
        }
    }
    tx.commit()?;
    Ok(())
}

fn mark_event_ready_for_session_sync(
    connection: &mut Connection,
    run_id: &str,
    event_id: &str,
    lock_key: &str,
    finished_at: i64,
    summary: &str,
) -> Result<(), DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let deleted = tx.execute(
        "DELETE FROM entity_locks WHERE lock_key = ?1 AND holder_run_id = ?2",
        params![lock_key, run_id],
    )?;
    if deleted == 0 {
        tx.commit()?;
        return Err(DbError::LeaseLost {
            run_id: run_id.to_string(),
        });
    }

    tx.execute(
        "UPDATE runs
         SET stage = ?2, status = ?3, summary = ?4, finished_at = ?5
         WHERE id = ?1",
        params![
            run_id,
            RunStage::Triage.as_str(),
            RunStatus::Done.as_str(),
            summary,
            finished_at,
        ],
    )?;
    tx.execute(
        "UPDATE events SET status = ?2, triaged = 1 WHERE id = ?1",
        params![event_id, EventStatus::Pending.as_str()],
    )?;
    tx.commit()?;
    Ok(())
}

fn defer_event_sync(
    connection: &mut Connection,
    run_id: &str,
    event_id: &str,
    lock_key: &str,
    new_available_at: i64,
    completion: &RunCompletion,
) -> Result<(), DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let deleted = tx.execute(
        "DELETE FROM entity_locks WHERE lock_key = ?1 AND holder_run_id = ?2",
        params![lock_key, run_id],
    )?;
    if deleted == 0 {
        tx.commit()?;
        return Err(DbError::LeaseLost {
            run_id: run_id.to_string(),
        });
    }

    tx.execute(
        "UPDATE runs
         SET status = ?2, tokens_in = ?3, tokens_cached = ?4, tokens_out = ?5,
             cost_usd = ?6, summary = ?7, error_text = ?8, finished_at = ?9, stage = ?11
         WHERE id = ?1 AND status = ?10",
        params![
            run_id,
            completion.status.as_str(),
            completion.tokens_in,
            completion.tokens_cached,
            completion.tokens_out,
            completion.cost_usd,
            completion.summary,
            completion.error_text,
            completion.finished_at,
            RunStatus::Running.as_str(),
            RunStage::Triage.as_str(),
        ],
    )?;
    tx.execute(
        "UPDATE events
         SET status = ?2, available_at = ?3, claimed_by_run = NULL, steered_at = NULL
         WHERE id = ?1 AND status = ?4",
        params![
            event_id,
            EventStatus::Pending.as_str(),
            new_available_at,
            EventStatus::Processing.as_str(),
        ],
    )?;
    tx.execute(
        "UPDATE events
         SET status = ?1, available_at = ?2, claimed_by_run = NULL, steered_at = NULL
         WHERE claimed_by_run = ?3 AND status = ?4",
        params![
            EventStatus::Pending.as_str(),
            new_available_at,
            run_id,
            EventStatus::Processing.as_str(),
        ],
    )?;
    tx.commit()?;
    Ok(())
}

fn set_agent_mode_sync(
    connection: &Connection,
    agent_id: &str,
    mode: AgentMode,
    now_ms: i64,
) -> Result<(), DbError> {
    connection.execute(
        "INSERT INTO agent_overrides (agent_id, mode, updated_at)
         VALUES (?1, ?2, ?3)
         ON CONFLICT (agent_id) DO UPDATE
         SET mode = excluded.mode, updated_at = excluded.updated_at",
        params![agent_id, mode.as_str(), now_ms],
    )?;
    Ok(())
}

fn get_agent_modes_sync(connection: &Connection) -> Result<HashMap<String, AgentMode>, DbError> {
    let mut statement = connection.prepare("SELECT agent_id, mode FROM agent_overrides")?;
    let rows = statement.query_map([], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, DbEnum<AgentMode>>(1)?.0,
        ))
    })?;

    let mut modes = HashMap::new();
    for row in rows {
        let (agent_id, mode) = row?;
        modes.insert(agent_id, mode);
    }
    Ok(modes)
}

fn list_runs_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    limit: usize,
) -> Result<Vec<RunRecord>, DbError> {
    let limit = i64::try_from(limit)
        .map_err(|_| DbError::InvalidData("run limit exceeds i64::MAX".to_string()))?;

    let mut statement = connection.prepare(&format!(
        "SELECT {RUN_COLUMNS}
         FROM runs
         WHERE (?1 IS NULL OR agent_id = ?1)
         ORDER BY started_at DESC, id DESC
         LIMIT ?2"
    ))?;
    let rows = statement.query_map(params![agent_id, limit], run_from_row)?;

    let mut runs = Vec::new();
    for row in rows {
        runs.push(row?);
    }
    Ok(runs)
}

fn sum_agent_cost_since_sync(
    connection: &Connection,
    agent_id: &str,
    since_ms: i64,
) -> Result<f64, DbError> {
    let total: f64 = connection.query_row(
        "SELECT COALESCE(SUM(cost_usd), 0.0)
         FROM runs
         WHERE agent_id = ?1 AND started_at >= ?2",
        params![agent_id, since_ms],
        |row| row.get(0),
    )?;
    Ok(total)
}

fn cost_report_sync(
    connection: &Connection,
    since_ms: i64,
    agent_id: Option<&str>,
) -> Result<Vec<CostReportRow>, DbError> {
    let mut statement = connection.prepare(
        "SELECT agent_id, stage, COUNT(*), COALESCE(SUM(tokens_in), 0),
                COALESCE(SUM(tokens_cached), 0), COALESCE(SUM(tokens_out), 0),
                COALESCE(SUM(cost_usd), 0.0)
         FROM runs
         WHERE started_at >= ?1 AND (?2 IS NULL OR agent_id = ?2)
         GROUP BY agent_id, stage
         ORDER BY agent_id ASC, stage ASC",
    )?;

    let rows = statement.query_map(params![since_ms, agent_id], |row| {
        let count: i64 = row.get(2)?;
        let run_count =
            u64::try_from(count).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(2, count))?;
        Ok(CostReportRow {
            agent_id: row.get(0)?,
            stage: row.get::<_, DbEnum<RunStage>>(1)?.0,
            run_count,
            tokens_in: row.get(3)?,
            tokens_cached: row.get(4)?,
            tokens_out: row.get(5)?,
            cost_usd: row.get(6)?,
        })
    })?;

    let mut report = Vec::new();
    for row in rows {
        report.push(row?);
    }
    Ok(report)
}

fn last_entity_run_started_at_sync(
    connection: &Connection,
    agent_id: &str,
    entity_id: Option<&str>,
    exclude_run_id: Option<&str>,
) -> Result<Option<i64>, DbError> {
    let last: Option<i64> = connection.query_row(
        "SELECT MAX(started_at)
         FROM runs
         WHERE agent_id = ?1
           AND (CASE WHEN ?2 IS NULL THEN entity_id IS NULL ELSE entity_id = ?2 END)
           AND (?3 IS NULL OR id != ?3)
           AND stage = ?4",
        params![
            agent_id,
            entity_id,
            exclude_run_id,
            RunStage::Execute.as_str(),
        ],
        |row| row.get(0),
    )?;
    Ok(last)
}

fn record_standalone_run_sync(
    connection: &Connection,
    run: &NewStandaloneRun,
) -> Result<String, DbError> {
    let id = new_run_id();
    connection.execute(
        "INSERT INTO runs (
            id, agent_id, event_id, entity_id, runner_name, stage, status,
            tokens_in, tokens_cached, tokens_out, cost_usd, summary, error_text,
            started_at, finished_at
         ) VALUES (
            ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15
         )",
        params![
            id,
            run.agent_id,
            run.event_id,
            run.entity_id,
            run.runner_name,
            run.stage.as_str(),
            run.status.as_str(),
            run.tokens_in,
            run.tokens_cached,
            run.tokens_out,
            run.cost_usd,
            run.summary,
            run.error_text,
            run.started_at,
            run.finished_at,
        ],
    )?;
    Ok(id)
}

fn count_event_failed_runs_sync(connection: &Connection, event_id: &str) -> Result<u64, DbError> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*)
         FROM runs
         WHERE event_id = ?1 AND stage = ?2 AND status IN (?3, ?4)",
        params![
            event_id,
            RunStage::Execute.as_str(),
            RunStatus::Failed.as_str(),
            RunStatus::Timeout.as_str(),
        ],
        |row| row.get(0),
    )?;
    u64::try_from(count).map_err(|_| DbError::InvalidData("negative run count".to_string()))
}

fn get_event_sync(connection: &Connection, id: &str) -> Result<Option<EventRecord>, DbError> {
    let mut statement =
        connection.prepare(&format!("SELECT {EVENT_COLUMNS} FROM events WHERE id = ?1"))?;
    let mut rows = statement.query(params![id])?;

    match rows.next()? {
        Some(row) => Ok(Some(event_from_row(row)?)),
        None => Ok(None),
    }
}

fn count_pending_events_sync(
    connection: &Connection,
    agent_id: Option<&str>,
) -> Result<u64, DbError> {
    let count: i64 = connection.query_row(
        "SELECT COUNT(*)
         FROM events
         WHERE status = ?1 AND (?2 IS NULL OR agent_id = ?2)",
        params![EventStatus::Pending.as_str(), agent_id],
        |row| row.get(0),
    )?;
    u64::try_from(count).map_err(|_| DbError::InvalidData("negative event count".to_string()))
}

fn put_memory_sync(connection: &Connection, memory: &NewMemory) -> Result<String, DbError> {
    if !memory.confidence.is_finite() || !(0.0..=1.0).contains(&memory.confidence) {
        return Err(DbError::InvalidData(format!(
            "confidence must be finite and within [0, 1], got {}",
            memory.confidence
        )));
    }

    let id = new_memory_id();
    let now = now_epoch_ms();
    connection.execute(
        "INSERT INTO memories (
            id, agent_id, entity_id, kind, content, confidence, source_run_id,
            expires_at, archived, created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, ?9, ?9)",
        params![
            id,
            memory.agent_id,
            memory.entity_id,
            memory.kind.as_str(),
            memory.content,
            memory.confidence,
            memory.source_run_id,
            memory.expires_at,
            now,
        ],
    )?;
    Ok(id)
}

fn query_memories_sync(
    connection: &Connection,
    agent_id: &str,
    query: &str,
    entity_id: Option<&str>,
    limit: usize,
    now_ms: i64,
) -> Result<Vec<MemoryRecord>, DbError> {
    let sanitized = sanitize_fts_query(query);
    if sanitized.is_empty() {
        return recent_memories_for_query_sync(connection, agent_id, entity_id, limit, now_ms);
    }

    let limit = sql_limit(limit)?;
    let mut statement = connection.prepare(&format!(
        "SELECT {MEMORY_COLUMNS_QUALIFIED}
         FROM memories
         JOIN memories_fts ON memories.rowid = memories_fts.rowid
         WHERE memories_fts MATCH ?1
           AND memories.agent_id = ?2
           AND memories.archived = 0
           AND (memories.expires_at IS NULL OR memories.expires_at > ?3)
           AND (?4 IS NULL OR memories.entity_id = ?4)
         ORDER BY bm25(memories_fts), memories.updated_at DESC
         LIMIT ?5"
    ))?;
    let rows = statement.query_map(
        params![sanitized, agent_id, now_ms, entity_id, limit],
        memory_from_row,
    )?;

    let mut memories = Vec::new();
    for row in rows {
        memories.push(row?);
    }
    Ok(memories)
}

fn recent_memories_sync(
    connection: &Connection,
    agent_id: &str,
    entity_id: Option<&str>,
    limit: usize,
    now_ms: i64,
) -> Result<Vec<MemoryRecord>, DbError> {
    recent_memories_with_scope(connection, agent_id, entity_id, limit, now_ms, true)
}

fn recent_memories_for_query_sync(
    connection: &Connection,
    agent_id: &str,
    entity_id: Option<&str>,
    limit: usize,
    now_ms: i64,
) -> Result<Vec<MemoryRecord>, DbError> {
    recent_memories_with_scope(connection, agent_id, entity_id, limit, now_ms, false)
}

fn recent_memories_with_scope(
    connection: &Connection,
    agent_id: &str,
    entity_id: Option<&str>,
    limit: usize,
    now_ms: i64,
    global_only_when_none: bool,
) -> Result<Vec<MemoryRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let entity_clause = if global_only_when_none {
        "AND (CASE WHEN ?3 IS NULL THEN entity_id IS NULL ELSE entity_id = ?3 END)"
    } else {
        "AND (?3 IS NULL OR entity_id = ?3)"
    };

    let mut statement = connection.prepare(&format!(
        "SELECT {MEMORY_COLUMNS}
         FROM memories
         WHERE agent_id = ?1
           AND archived = 0
           AND (expires_at IS NULL OR expires_at > ?2)
           {entity_clause}
         ORDER BY updated_at DESC, id DESC
         LIMIT ?4"
    ))?;
    let rows = statement.query_map(params![agent_id, now_ms, entity_id, limit], memory_from_row)?;

    let mut memories = Vec::new();
    for row in rows {
        memories.push(row?);
    }
    Ok(memories)
}

fn list_recent_memories_all_entities_sync(
    connection: &Connection,
    agent_id: &str,
    since_ms: i64,
    limit: usize,
) -> Result<Vec<MemoryRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let mut statement = connection.prepare(&format!(
        "SELECT {MEMORY_COLUMNS}
         FROM memories
         WHERE agent_id = ?1
           AND archived = 0
           AND updated_at >= ?2
         ORDER BY updated_at DESC, id DESC
         LIMIT ?3"
    ))?;
    let rows = statement.query_map(params![agent_id, since_ms, limit], memory_from_row)?;

    let mut memories = Vec::new();
    for row in rows {
        memories.push(row?);
    }
    Ok(memories)
}

fn list_recent_memories_for_agent_sync(
    connection: &Connection,
    agent_id: &str,
    limit: usize,
    now_ms: i64,
) -> Result<Vec<MemoryRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let mut statement = connection.prepare(&format!(
        "SELECT {MEMORY_COLUMNS}
         FROM memories
         WHERE agent_id = ?1
           AND archived = 0
           AND (expires_at IS NULL OR expires_at > ?2)
         ORDER BY updated_at DESC, id DESC
         LIMIT ?3"
    ))?;
    let rows = statement.query_map(params![agent_id, now_ms, limit], memory_from_row)?;

    let mut memories = Vec::new();
    for row in rows {
        memories.push(row?);
    }
    Ok(memories)
}

fn archive_expired_memories_sync(connection: &Connection, now_ms: i64) -> Result<u64, DbError> {
    let archived = connection.execute(
        "UPDATE memories
         SET archived = 1, updated_at = ?1
         WHERE archived = 0 AND expires_at IS NOT NULL AND expires_at <= ?1",
        params![now_ms],
    )?;
    u64::try_from(archived).map_err(|_| DbError::InvalidData("negative memory count".to_string()))
}

fn archive_memories_by_ids_sync(
    connection: &Connection,
    agent_id: &str,
    ids: &[String],
    now_ms: i64,
) -> Result<u64, DbError> {
    if ids.is_empty() {
        return Ok(0);
    }

    let placeholders = (0..ids.len())
        .map(|index| format!("?{}", index + 3))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!(
        "UPDATE memories
         SET archived = 1, updated_at = ?2
         WHERE agent_id = ?1 AND archived = 0 AND id IN ({placeholders})"
    );

    let mut values = Vec::with_capacity(ids.len() + 2);
    values.push(SqlValue::Text(agent_id.to_string()));
    values.push(SqlValue::Integer(now_ms));
    for id in ids {
        values.push(SqlValue::Text(id.clone()));
    }

    let archived = connection.execute(&sql, rusqlite::params_from_iter(values))?;
    u64::try_from(archived).map_err(|_| DbError::InvalidData("negative memory count".to_string()))
}

fn sanitize_fts_query(query: &str) -> String {
    query
        .split_whitespace()
        .map(|term| term.replace('"', ""))
        .filter(|term| !term.is_empty())
        .map(|term| format!("\"{term}\""))
        .collect::<Vec<_>>()
        .join(" ")
}

fn attach_session_sync(
    connection: &Connection,
    attachment: &SessionAttachment,
) -> Result<(), DbError> {
    connection.execute(
        "INSERT OR REPLACE INTO session_attachments (
            agent_id, session_pid, wake_cmd, attached_at, last_seen_at
         ) VALUES (?1, ?2, ?3, ?4, ?5)",
        params![
            attachment.agent_id,
            attachment.session_pid,
            attachment.wake_cmd,
            attachment.attached_at,
            attachment.last_seen_at,
        ],
    )?;
    Ok(())
}

fn detach_session_sync(connection: &Connection, agent_id: &str) -> Result<bool, DbError> {
    let deleted = connection.execute(
        "DELETE FROM session_attachments WHERE agent_id = ?1",
        params![agent_id],
    )?;
    Ok(deleted > 0)
}

fn get_session_attachment_sync(
    connection: &Connection,
    agent_id: &str,
) -> Result<Option<SessionAttachment>, DbError> {
    connection
        .query_row(
            "SELECT agent_id, session_pid, wake_cmd, attached_at, last_seen_at
             FROM session_attachments
             WHERE agent_id = ?1",
            params![agent_id],
            session_attachment_from_row,
        )
        .optional()
        .map_err(DbError::from)
}

fn list_session_attachments_sync(
    connection: &Connection,
) -> Result<Vec<SessionAttachment>, DbError> {
    let mut statement = connection.prepare(
        "SELECT agent_id, session_pid, wake_cmd, attached_at, last_seen_at
         FROM session_attachments
         ORDER BY agent_id ASC",
    )?;
    let rows = statement.query_map([], session_attachment_from_row)?;

    let mut attachments = Vec::new();
    for row in rows {
        attachments.push(row?);
    }
    Ok(attachments)
}

fn touch_session_attachment_sync(
    connection: &Connection,
    agent_id: &str,
    now_ms: i64,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE session_attachments SET last_seen_at = ?2 WHERE agent_id = ?1",
        params![agent_id, now_ms],
    )?;
    Ok(updated > 0)
}

fn session_attachment_from_row(row: &Row<'_>) -> rusqlite::Result<SessionAttachment> {
    Ok(SessionAttachment {
        agent_id: row.get("agent_id")?,
        session_pid: row.get("session_pid")?,
        wake_cmd: row.get("wake_cmd")?,
        attached_at: row.get("attached_at")?,
        last_seen_at: row.get("last_seen_at")?,
    })
}

fn add_schedule_sync(connection: &Connection, schedule: &NewSchedule) -> Result<String, DbError> {
    let id = new_schedule_id();
    connection.execute(
        "INSERT INTO schedules (
            id, agent_id, entity_id, cron_expr, spec_json, next_run_at, event_type,
            payload_json, wakeup_depth, enabled, created_by_run
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, 1, ?10)",
        params![
            id,
            schedule.agent_id,
            schedule.entity_id,
            schedule.cron_expr,
            schedule.spec_json,
            schedule.next_run_at,
            schedule.event_type,
            schedule.payload_json,
            schedule.wakeup_depth,
            schedule.created_by_run,
        ],
    )?;
    Ok(id)
}

fn sync_config_schedules_sync(
    connection: &mut Connection,
    agent_id: &str,
    schedules: &[ConfigScheduleSync],
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut synced = 0;
    let mut current_ids = Vec::with_capacity(schedules.len());

    for schedule in schedules {
        current_ids.push(schedule.id.as_str());

        let existing: Option<(Option<String>, Option<String>, bool, i64)> = tx
            .query_row(
                "SELECT cron_expr, spec_json, enabled, next_run_at FROM schedules WHERE id = ?1",
                params![schedule.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;

        let next_run_at = match &existing {
            Some((existing_cron, existing_spec, existing_enabled, existing_next_run_at))
                if *existing_cron == schedule.cron_expr
                    && *existing_spec == schedule.spec_json
                    && *existing_enabled
                    && schedule.enabled =>
            {
                *existing_next_run_at
            }
            _ => schedule.next_run_at,
        };

        if existing.is_some() {
            tx.execute(
                "UPDATE schedules
                 SET entity_id = ?2, cron_expr = ?3, spec_json = ?4, next_run_at = ?5,
                     event_type = ?6, payload_json = ?7, wakeup_depth = 0, enabled = ?8
                 WHERE id = ?1",
                params![
                    schedule.id,
                    schedule.entity_id,
                    schedule.cron_expr,
                    schedule.spec_json,
                    next_run_at,
                    schedule.event_type,
                    schedule.payload_json,
                    schedule.enabled,
                ],
            )?;
        } else {
            tx.execute(
                "INSERT INTO schedules (
                    id, agent_id, entity_id, cron_expr, spec_json, next_run_at, event_type,
                    payload_json, wakeup_depth, enabled, created_by_run
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 0, ?9, NULL)",
                params![
                    schedule.id,
                    agent_id,
                    schedule.entity_id,
                    schedule.cron_expr,
                    schedule.spec_json,
                    next_run_at,
                    schedule.event_type,
                    schedule.payload_json,
                    schedule.enabled,
                ],
            )?;
        }
        synced += 1;
    }

    let prefix = format!("cfg:{agent_id}:%");
    let mut sql =
        String::from("UPDATE schedules SET enabled = 0 WHERE agent_id = ?1 AND id LIKE ?2");
    if !current_ids.is_empty() {
        let placeholders = (0..current_ids.len())
            .map(|index| format!("?{}", index + 3))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" AND id NOT IN ({placeholders})"));
    }

    let mut values = Vec::with_capacity(2 + current_ids.len());
    values.push(SqlValue::Text(agent_id.to_string()));
    values.push(SqlValue::Text(prefix));
    for id in &current_ids {
        values.push(SqlValue::Text((*id).to_string()));
    }
    tx.execute(&sql, rusqlite::params_from_iter(values))?;

    tx.commit()?;
    Ok(synced)
}

fn disable_orphan_config_schedules_sync(
    connection: &mut Connection,
    active_agents: &HashSet<String>,
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut sql = String::from("UPDATE schedules SET enabled = 0 WHERE enabled = 1 AND id LIKE ?1");
    let mut values = Vec::with_capacity(1 + active_agents.len());
    values.push(SqlValue::Text("cfg:%".to_string()));

    if !active_agents.is_empty() {
        let mut sorted: Vec<&str> = active_agents.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        let placeholders = (0..sorted.len())
            .map(|index| format!("?{}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" AND agent_id NOT IN ({placeholders})"));
        for agent_id in sorted {
            values.push(SqlValue::Text(agent_id.to_string()));
        }
    }

    let disabled = tx.execute(&sql, rusqlite::params_from_iter(values))?;
    tx.commit()?;
    Ok(disabled)
}

fn cancel_schedule_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    schedule_id: &str,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE schedules
         SET enabled = 0
         WHERE id = ?1 AND enabled = 1 AND (?2 IS NULL OR agent_id = ?2)",
        params![schedule_id, agent_id],
    )?;
    Ok(updated > 0)
}

fn list_schedules_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    only_enabled: bool,
) -> Result<Vec<ScheduleRecord>, DbError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {SCHEDULE_COLUMNS}
         FROM schedules
         WHERE (?1 IS NULL OR agent_id = ?1)
           AND (?2 = 0 OR enabled = 1)
         ORDER BY next_run_at ASC, id ASC"
    ))?;
    let rows = statement.query_map(params![agent_id, only_enabled], schedule_from_row)?;

    let mut schedules = Vec::new();
    for row in rows {
        schedules.push(row?);
    }
    Ok(schedules)
}

fn fire_due_schedules_sync(
    connection: &mut Connection,
    now_ms: i64,
    skip_agents: &HashSet<String>,
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let due = {
        let mut statement = tx.prepare(&format!(
            "SELECT {SCHEDULE_COLUMNS}
             FROM schedules
             WHERE enabled = 1 AND next_run_at <= ?1
             ORDER BY next_run_at ASC"
        ))?;
        let rows = statement.query_map(params![now_ms], schedule_from_row)?;

        let mut due = Vec::new();
        for row in rows {
            due.push(row?);
        }
        due
    };

    let mut fired = 0;
    for schedule in due {
        if skip_agents.contains(&schedule.agent_id) {
            if schedule.cron_expr.is_none() && schedule.spec_json.is_none() {
                continue;
            }
            match next_schedule_epoch_ms_after_occurrence(
                schedule.cron_expr.as_deref(),
                schedule.spec_json.as_deref(),
                now_ms,
                schedule.next_run_at,
            ) {
                Ok(next) => {
                    tx.execute(
                        "UPDATE schedules SET next_run_at = ?2 WHERE id = ?1",
                        params![schedule.id, next],
                    )?;
                }
                Err(_) => {
                    tx.execute(
                        "UPDATE schedules SET enabled = 0 WHERE id = ?1",
                        params![schedule.id],
                    )?;
                }
            }
            continue;
        }

        let next_run = next_schedule_epoch_ms_after_occurrence(
            schedule.cron_expr.as_deref(),
            schedule.spec_json.as_deref(),
            now_ms,
            schedule.next_run_at,
        );
        if next_run.is_err() && (schedule.cron_expr.is_some() || schedule.spec_json.is_some()) {
            tx.execute(
                "UPDATE schedules SET enabled = 0 WHERE id = ?1",
                params![schedule.id],
            )?;
            continue;
        }

        let dedup_key = format!("sch:{}:{}", schedule.id, schedule.next_run_at);
        let inserted = tx.execute(
            "INSERT OR IGNORE INTO events (
                id, agent_id, event_type, entity_id, dedup_key, payload_json, priority,
                status, wakeup_depth, available_at, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, 50, ?7, ?8, ?9, ?9)",
            params![
                new_event_id(),
                schedule.agent_id,
                schedule.event_type,
                schedule.entity_id,
                dedup_key,
                schedule.payload_json,
                EventStatus::Pending.as_str(),
                schedule.wakeup_depth,
                now_ms,
            ],
        )?;
        if inserted > 0 {
            fired += 1;
        }

        match next_run {
            Ok(next) => {
                tx.execute(
                    "UPDATE schedules SET next_run_at = ?2 WHERE id = ?1",
                    params![schedule.id, next],
                )?;
            }
            Err(_) => {
                tx.execute(
                    "UPDATE schedules SET enabled = 0 WHERE id = ?1",
                    params![schedule.id],
                )?;
            }
        }
    }

    tx.commit()?;
    Ok(fired)
}

fn normalize_text(value: Option<&str>) -> Option<&str> {
    value.map(str::trim).filter(|text| !text.is_empty())
}

fn optional_text_value(value: Option<&str>) -> SqlValue {
    match normalize_text(value) {
        Some(text) => SqlValue::Text(text.to_string()),
        None => SqlValue::Null,
    }
}

fn add_thread_sync(connection: &Connection, thread: &NewThread) -> Result<String, DbError> {
    let title = thread.title.trim();
    if title.is_empty() {
        return Err(DbError::InvalidData(
            "thread title must not be empty".to_string(),
        ));
    }

    let id = new_thread_id();
    connection.execute(
        "INSERT INTO threads (
            id, agent_id, title, status, priority, entity_id, next_step, notes,
            created_at, updated_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?9)",
        params![
            id,
            thread.agent_id,
            title,
            ThreadStatus::Open.as_str(),
            thread.priority.as_str(),
            normalize_text(thread.entity_id.as_deref()),
            normalize_text(thread.next_step.as_deref()),
            normalize_text(thread.notes.as_deref()),
            thread.now_ms,
        ],
    )?;
    Ok(id)
}

fn update_thread_sync(connection: &Connection, update: &ThreadUpdate) -> Result<bool, DbError> {
    let mut sets = Vec::new();
    let mut values: Vec<SqlValue> = Vec::new();

    if let Some(title) = update.title.as_deref() {
        let title = title.trim();
        if title.is_empty() {
            return Err(DbError::InvalidData(
                "thread title must not be empty".to_string(),
            ));
        }
        values.push(SqlValue::Text(title.to_string()));
        sets.push(format!("title = ?{}", values.len()));
    }

    if let Some(status) = update.status {
        values.push(SqlValue::Text(status.as_str().to_string()));
        sets.push(format!("status = ?{}", values.len()));
    }

    if let Some(priority) = update.priority {
        values.push(SqlValue::Text(priority.as_str().to_string()));
        sets.push(format!("priority = ?{}", values.len()));
    }

    if let Some(entity_id) = update.entity_id.as_deref() {
        values.push(optional_text_value(Some(entity_id)));
        sets.push(format!("entity_id = ?{}", values.len()));
    }

    if let Some(next_step) = update.next_step.as_deref() {
        values.push(optional_text_value(Some(next_step)));
        sets.push(format!("next_step = ?{}", values.len()));
    }

    if let Some(notes) = update.notes.as_deref() {
        values.push(optional_text_value(Some(notes)));
        sets.push(format!("notes = ?{}", values.len()));
    }

    values.push(SqlValue::Integer(update.now_ms));
    sets.push(format!("updated_at = ?{}", values.len()));

    values.push(SqlValue::Text(update.id.clone()));
    let id_index = values.len();
    values.push(SqlValue::Text(update.agent_id.clone()));
    let agent_index = values.len();

    let sql = format!(
        "UPDATE threads SET {} WHERE id = ?{} AND agent_id = ?{}",
        sets.join(", "),
        id_index,
        agent_index
    );
    let updated = connection.execute(&sql, rusqlite::params_from_iter(values))?;
    Ok(updated > 0)
}

fn close_thread_sync(
    connection: &Connection,
    agent_id: &str,
    thread_id: &str,
    now_ms: i64,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE threads SET status = ?3, updated_at = ?4
         WHERE id = ?1 AND agent_id = ?2 AND status <> ?3",
        params![thread_id, agent_id, ThreadStatus::Done.as_str(), now_ms],
    )?;
    Ok(updated > 0)
}

fn get_thread_sync(
    connection: &Connection,
    agent_id: &str,
    thread_id: &str,
) -> Result<Option<ThreadRecord>, DbError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {THREAD_COLUMNS} FROM threads WHERE id = ?1 AND agent_id = ?2"
    ))?;
    let mut rows = statement.query(params![thread_id, agent_id])?;

    match rows.next()? {
        Some(row) => Ok(Some(thread_from_row(row)?)),
        None => Ok(None),
    }
}

fn list_threads_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    status: Option<ThreadStatus>,
    limit: usize,
) -> Result<Vec<ThreadRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let status = status.map(|status| status.as_str().to_string());
    let mut statement = connection.prepare(&format!(
        "SELECT {THREAD_COLUMNS}
         FROM threads
         WHERE (?1 IS NULL OR agent_id = ?1)
           AND (?2 IS NULL OR status = ?2)
         ORDER BY CASE status
                    WHEN 'open' THEN 0
                    WHEN 'waiting' THEN 1
                    WHEN 'blocked' THEN 2
                    ELSE 3
                  END,
                  CASE priority
                    WHEN 'high' THEN 0
                    WHEN 'normal' THEN 1
                    ELSE 2
                  END,
                  updated_at DESC,
                  id ASC
         LIMIT ?3"
    ))?;
    let rows = statement.query_map(params![agent_id, status, limit], thread_from_row)?;

    let mut threads = Vec::new();
    for row in rows {
        threads.push(row?);
    }
    Ok(threads)
}

fn add_watcher_sync(connection: &Connection, watcher: &NewWatcher) -> Result<String, DbError> {
    let cmd = watcher.cmd.trim();
    if cmd.is_empty() {
        return Err(DbError::InvalidData(
            "watcher cmd must not be empty".to_string(),
        ));
    }
    if watcher.interval_secs == 0 {
        return Err(DbError::InvalidData(
            "watcher interval must be greater than zero".to_string(),
        ));
    }
    let interval_secs = i64::try_from(watcher.interval_secs)
        .map_err(|_| DbError::InvalidData("watcher interval exceeds i64::MAX".to_string()))?;

    let id = match watcher.id.as_deref() {
        Some(raw) => {
            let id = raw.trim();
            let valid = (1..=64).contains(&id.len())
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
            if !valid || id.starts_with("cfg:") {
                return Err(DbError::InvalidData(format!("invalid watcher id '{raw}'")));
            }
            id.to_string()
        }
        None => new_watcher_id(),
    };
    connection.execute(
        "INSERT INTO watchers (
            id, agent_id, cmd, interval_secs, mode, event_type, entity_id, reason,
            active_hours, emit_initial, next_check_at, enabled
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, 1)",
        params![
            id,
            watcher.agent_id,
            cmd,
            interval_secs,
            watcher.mode.as_str(),
            watcher.event_type,
            normalize_text(watcher.entity_id.as_deref()),
            normalize_text(watcher.reason.as_deref()),
            normalize_text(watcher.active_hours.as_deref()),
            watcher.emit_initial,
            watcher.next_check_at,
        ],
    )?;
    Ok(id)
}

fn remove_watcher_sync(
    connection: &Connection,
    agent_id: &str,
    watcher_id: &str,
) -> Result<bool, DbError> {
    let removed = connection.execute(
        "DELETE FROM watchers
         WHERE id = ?1 AND agent_id = ?2 AND substr(id, 1, 4) <> 'cfg:'",
        params![watcher_id, agent_id],
    )?;
    Ok(removed > 0)
}

fn list_watchers_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    only_enabled: bool,
) -> Result<Vec<WatcherRecord>, DbError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {WATCHER_COLUMNS}
         FROM watchers
         WHERE (?1 IS NULL OR agent_id = ?1)
           AND (?2 = 0 OR enabled = 1)
         ORDER BY next_check_at ASC, id ASC"
    ))?;
    let rows = statement.query_map(params![agent_id, only_enabled], watcher_from_row)?;

    let mut watchers = Vec::new();
    for row in rows {
        watchers.push(row?);
    }
    Ok(watchers)
}

fn claim_due_watchers_sync(
    connection: &mut Connection,
    now_ms: i64,
    limit: usize,
) -> Result<Vec<WatcherRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let due = {
        let mut statement = tx.prepare(&format!(
            "SELECT {WATCHER_COLUMNS}
             FROM watchers
             WHERE enabled = 1 AND next_check_at <= ?1
             ORDER BY next_check_at ASC, id ASC
             LIMIT ?2"
        ))?;
        let rows = statement.query_map(params![now_ms, limit], watcher_from_row)?;

        let mut due = Vec::new();
        for row in rows {
            due.push(row?);
        }
        due
    };

    let mut due = due;
    for watcher in &mut due {
        let interval_secs = i64::try_from(watcher.interval_secs).unwrap_or(i64::MAX);
        let interval_ms = interval_secs.max(1).saturating_mul(1_000);
        let next_check_at = now_ms.saturating_add(interval_ms);
        tx.execute(
            "UPDATE watchers SET next_check_at = ?2 WHERE id = ?1",
            params![watcher.id, next_check_at],
        )?;
        watcher.next_check_at = next_check_at;
    }

    tx.commit()?;
    Ok(due)
}

fn record_watcher_check_sync(
    connection: &Connection,
    check: &WatcherCheck,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE watchers
         SET last_hash = ?2, last_excerpt = ?3, last_checked_at = ?4, next_check_at = ?5
         WHERE id = ?1 AND enabled = 1",
        params![
            check.id,
            check.last_hash,
            check.last_excerpt,
            check.checked_at,
            check.next_check_at,
        ],
    )?;
    Ok(updated > 0)
}

fn sync_config_watchers_sync(
    connection: &mut Connection,
    agent_id: &str,
    watchers: &[ConfigWatcherSync],
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut synced = 0;
    let mut current_ids = Vec::with_capacity(watchers.len());

    for watcher in watchers {
        current_ids.push(watcher.id.as_str());
        let interval_secs = i64::try_from(watcher.interval_secs)
            .map_err(|_| DbError::InvalidData("watcher interval exceeds i64::MAX".to_string()))?;

        let existing: Option<(String, i64, String, bool, i64)> = tx
            .query_row(
                "SELECT cmd, interval_secs, mode, enabled, next_check_at
                 FROM watchers WHERE id = ?1",
                params![watcher.id],
                |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                    ))
                },
            )
            .optional()?;

        let signature_same = existing
            .as_ref()
            .is_some_and(|(cmd, interval, mode, _, _)| {
                cmd == &watcher.cmd && *interval == interval_secs && mode == watcher.mode.as_str()
            });
        let next_check_at = match &existing {
            Some((_, _, _, existing_enabled, existing_next_check_at))
                if signature_same && *existing_enabled && watcher.enabled =>
            {
                *existing_next_check_at
            }
            _ => watcher.next_check_at,
        };
        let reset_state = existing.is_some() && !signature_same;

        if existing.is_some() {
            tx.execute(
                "UPDATE watchers
                 SET cmd = ?2, interval_secs = ?3, mode = ?4, event_type = ?5,
                     entity_id = ?6, reason = ?7, active_hours = ?8, emit_initial = ?9,
                     next_check_at = ?10, enabled = ?11,
                     last_hash = CASE WHEN ?12 THEN NULL ELSE last_hash END,
                     last_excerpt = CASE WHEN ?12 THEN NULL ELSE last_excerpt END,
                     last_checked_at = CASE WHEN ?12 THEN NULL ELSE last_checked_at END
                 WHERE id = ?1",
                params![
                    watcher.id,
                    watcher.cmd,
                    interval_secs,
                    watcher.mode.as_str(),
                    watcher.event_type,
                    normalize_text(watcher.entity_id.as_deref()),
                    normalize_text(watcher.reason.as_deref()),
                    normalize_text(watcher.active_hours.as_deref()),
                    watcher.emit_initial,
                    next_check_at,
                    watcher.enabled,
                    reset_state,
                ],
            )?;
        } else {
            tx.execute(
                "INSERT INTO watchers (
                    id, agent_id, cmd, interval_secs, mode, event_type, entity_id, reason,
                    active_hours, emit_initial, next_check_at, enabled
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)",
                params![
                    watcher.id,
                    agent_id,
                    watcher.cmd,
                    interval_secs,
                    watcher.mode.as_str(),
                    watcher.event_type,
                    normalize_text(watcher.entity_id.as_deref()),
                    normalize_text(watcher.reason.as_deref()),
                    normalize_text(watcher.active_hours.as_deref()),
                    watcher.emit_initial,
                    next_check_at,
                    watcher.enabled,
                ],
            )?;
        }
        synced += 1;
    }

    let prefix = format!("cfg:{agent_id}:%");
    let mut sql =
        String::from("UPDATE watchers SET enabled = 0 WHERE agent_id = ?1 AND id LIKE ?2");
    if !current_ids.is_empty() {
        let placeholders = (0..current_ids.len())
            .map(|index| format!("?{}", index + 3))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" AND id NOT IN ({placeholders})"));
    }

    let mut values = Vec::with_capacity(2 + current_ids.len());
    values.push(SqlValue::Text(agent_id.to_string()));
    values.push(SqlValue::Text(prefix));
    for id in &current_ids {
        values.push(SqlValue::Text((*id).to_string()));
    }
    tx.execute(&sql, rusqlite::params_from_iter(values))?;

    tx.commit()?;
    Ok(synced)
}

fn disable_orphan_config_watchers_sync(
    connection: &mut Connection,
    active_agents: &HashSet<String>,
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut sql = String::from("UPDATE watchers SET enabled = 0 WHERE enabled = 1 AND id LIKE ?1");
    let mut values = Vec::with_capacity(1 + active_agents.len());
    values.push(SqlValue::Text("cfg:%".to_string()));

    if !active_agents.is_empty() {
        let mut sorted: Vec<&str> = active_agents.iter().map(String::as_str).collect();
        sorted.sort_unstable();
        let placeholders = (0..sorted.len())
            .map(|index| format!("?{}", index + 2))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" AND agent_id NOT IN ({placeholders})"));
        for agent_id in sorted {
            values.push(SqlValue::Text(agent_id.to_string()));
        }
    }

    let disabled = tx.execute(&sql, rusqlite::params_from_iter(values))?;
    tx.commit()?;
    Ok(disabled)
}

fn sql_limit(limit: usize) -> Result<i64, DbError> {
    i64::try_from(limit).map_err(|_| DbError::InvalidData("limit exceeds i64::MAX".to_string()))
}

fn get_run_sync(connection: &Connection, id: &str) -> Result<Option<RunRecord>, DbError> {
    let mut statement =
        connection.prepare(&format!("SELECT {RUN_COLUMNS} FROM runs WHERE id = ?1"))?;
    let mut rows = statement.query(params![id])?;

    match rows.next()? {
        Some(row) => Ok(Some(run_from_row(row)?)),
        None => Ok(None),
    }
}

fn entity_lock_key(agent_id: &str, entity_id: Option<&str>) -> String {
    match entity_id {
        Some(entity_id) => format!("{agent_id}:{entity_id}"),
        None => agent_id.to_string(),
    }
}

fn event_from_row(row: &Row<'_>) -> rusqlite::Result<EventRecord> {
    Ok(EventRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        event_type: row.get("event_type")?,
        entity_id: row.get("entity_id")?,
        dedup_key: row.get("dedup_key")?,
        payload_json: row.get("payload_json")?,
        priority: row.get("priority")?,
        status: row.get::<_, DbEnum<EventStatus>>("status")?.0,
        wakeup_depth: row.get("wakeup_depth")?,
        available_at: row.get("available_at")?,
        created_at: row.get("created_at")?,
    })
}

fn add_source_sync(connection: &Connection, source: &NewSource) -> Result<String, DbError> {
    let cmd = source.cmd.trim();
    if cmd.is_empty() {
        return Err(DbError::InvalidData(
            "source cmd must not be empty".to_string(),
        ));
    }
    if source.interval_secs < 5 {
        return Err(DbError::InvalidData(
            "source interval must be at least 5s".to_string(),
        ));
    }
    let interval_secs = i64::try_from(source.interval_secs)
        .map_err(|_| DbError::InvalidData("source interval exceeds i64::MAX".to_string()))?;

    let id = match source.id.as_deref() {
        Some(raw) => {
            let id = raw.trim();
            let valid = (1..=64).contains(&id.len())
                && id
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'));
            if !valid || id.starts_with("cfg:") {
                return Err(DbError::InvalidData(format!("invalid source id '{raw}'")));
            }
            id.to_string()
        }
        None => new_source_id(),
    };

    connection.execute(
        "INSERT INTO sources (
            id, cmd, interval_secs, next_check_at, enabled
         ) VALUES (?1, ?2, ?3, ?4, 1)",
        params![id, cmd, interval_secs, source.next_check_at],
    )?;
    Ok(id)
}

fn remove_source_sync(connection: &Connection, id: &str) -> Result<bool, DbError> {
    if id.starts_with("cfg:") {
        return Err(DbError::InvalidData(
            "operator-configured sources cannot be removed".to_string(),
        ));
    }
    let removed = connection.execute("DELETE FROM sources WHERE id = ?1", params![id])?;
    Ok(removed > 0)
}

fn list_sources_sync(
    connection: &Connection,
    only_enabled: bool,
) -> Result<Vec<SourceRecord>, DbError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {SOURCE_COLUMNS}
         FROM sources
         WHERE (?1 = 0 OR enabled = 1)
         ORDER BY id ASC"
    ))?;
    let rows = statement.query_map(params![only_enabled], source_from_row)?;

    let mut sources = Vec::new();
    for row in rows {
        sources.push(row?);
    }
    Ok(sources)
}

fn sync_config_sources_sync(
    connection: &mut Connection,
    sources: &[ConfigSourceSync],
) -> Result<(), DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let mut current_ids = Vec::with_capacity(sources.len());

    for source in sources {
        let id = format!("cfg:{}", source.id);
        current_ids.push(id.clone());
        let interval_secs = i64::try_from(source.interval_secs)
            .map_err(|_| DbError::InvalidData("source interval exceeds i64::MAX".to_string()))?;

        let existing: Option<(String, i64, bool, i64)> = tx
            .query_row(
                "SELECT cmd, interval_secs, enabled, next_check_at
                 FROM sources WHERE id = ?1",
                params![id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;

        let signature_same = existing
            .as_ref()
            .is_some_and(|(cmd, interval, _, _)| cmd == &source.cmd && *interval == interval_secs);
        let next_check_at = match &existing {
            Some((_, _, existing_enabled, existing_next_check_at))
                if signature_same && *existing_enabled && source.enabled =>
            {
                *existing_next_check_at
            }
            _ => source.next_check_at,
        };

        if existing.is_some() {
            tx.execute(
                "UPDATE sources
                 SET cmd = ?2, interval_secs = ?3, next_check_at = ?4, enabled = ?5
                 WHERE id = ?1",
                params![id, source.cmd, interval_secs, next_check_at, source.enabled],
            )?;
        } else {
            tx.execute(
                "INSERT INTO sources (
                    id, cmd, interval_secs, next_check_at, enabled
                 ) VALUES (?1, ?2, ?3, ?4, ?5)",
                params![id, source.cmd, interval_secs, next_check_at, source.enabled],
            )?;
        }
    }

    let mut sql = String::from("UPDATE sources SET enabled = 0 WHERE id LIKE 'cfg:%'");
    if !current_ids.is_empty() {
        let placeholders = (0..current_ids.len())
            .map(|index| format!("?{}", index + 1))
            .collect::<Vec<_>>()
            .join(", ");
        sql.push_str(&format!(" AND id NOT IN ({placeholders})"));
    }

    let values = current_ids
        .iter()
        .map(|id| SqlValue::Text(id.clone()))
        .collect::<Vec<_>>();
    tx.execute(&sql, rusqlite::params_from_iter(values))?;

    tx.commit()?;
    Ok(())
}

fn claim_due_sources_sync(
    connection: &mut Connection,
    now_ms: i64,
) -> Result<Vec<SourceRecord>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let due = {
        let mut statement = tx.prepare(&format!(
            "SELECT {SOURCE_COLUMNS}
             FROM sources
             WHERE enabled = 1 AND next_check_at <= ?1
             ORDER BY next_check_at ASC, id ASC"
        ))?;
        let rows = statement.query_map(params![now_ms], source_from_row)?;

        let mut due = Vec::new();
        for row in rows {
            due.push(row?);
        }
        due
    };

    let mut due = due;
    for source in &mut due {
        let interval_secs = i64::try_from(source.interval_secs).unwrap_or(i64::MAX);
        let interval_ms = interval_secs.max(1).saturating_mul(1_000);
        let next_check_at = now_ms.saturating_add(interval_ms);
        tx.execute(
            "UPDATE sources SET next_check_at = ?2 WHERE id = ?1",
            params![source.id, next_check_at],
        )?;
        source.next_check_at = next_check_at;
    }

    tx.commit()?;
    Ok(due)
}

fn record_source_check_sync(
    connection: &mut Connection,
    check: &SourceCheck,
    events: &[NewEvent],
) -> Result<usize, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let exists: bool = tx.query_row(
        "SELECT EXISTS (SELECT 1 FROM sources WHERE id = ?1)",
        params![check.id],
        |row| row.get(0),
    )?;
    if !exists {
        return Err(DbError::InvalidData(format!(
            "source '{}' not found",
            check.id
        )));
    }

    let mut inserted = 0usize;
    for event in events {
        if let EmitResult::Inserted { .. } = emit_event_sync(&tx, event)? {
            inserted += 1;
        }
    }

    tx.execute(
        "UPDATE sources
         SET cursor = COALESCE(?1, cursor), last_checked_at = ?2, next_check_at = ?3
         WHERE id = ?4",
        params![
            check.cursor,
            check.checked_at,
            check.next_check_at,
            check.id
        ],
    )?;

    tx.commit()?;
    Ok(inserted)
}

fn source_from_row(row: &Row<'_>) -> rusqlite::Result<SourceRecord> {
    let interval_secs: i64 = row.get("interval_secs")?;
    Ok(SourceRecord {
        id: row.get("id")?,
        cmd: row.get("cmd")?,
        interval_secs: u64::try_from(interval_secs).unwrap_or(0),
        cursor: row.get("cursor")?,
        last_checked_at: row.get("last_checked_at")?,
        next_check_at: row.get("next_check_at")?,
        enabled: row.get("enabled")?,
    })
}

fn run_from_row(row: &Row<'_>) -> rusqlite::Result<RunRecord> {
    Ok(RunRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        event_id: row.get("event_id")?,
        entity_id: row.get("entity_id")?,
        runner_name: row.get("runner_name")?,
        stage: row.get::<_, DbEnum<RunStage>>("stage")?.0,
        status: row.get::<_, DbEnum<RunStatus>>("status")?.0,
        tokens_in: row.get("tokens_in")?,
        tokens_cached: row.get("tokens_cached")?,
        tokens_out: row.get("tokens_out")?,
        cost_usd: row.get("cost_usd")?,
        summary: row.get("summary")?,
        error_text: row.get("error_text")?,
        started_at: row.get("started_at")?,
        finished_at: row.get("finished_at")?,
    })
}

fn memory_from_row(row: &Row<'_>) -> rusqlite::Result<MemoryRecord> {
    Ok(MemoryRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        entity_id: row.get("entity_id")?,
        kind: row.get::<_, DbEnum<MemoryKind>>("kind")?.0,
        content: row.get("content")?,
        confidence: row.get("confidence")?,
        source_run_id: row.get("source_run_id")?,
        expires_at: row.get("expires_at")?,
        archived: row.get("archived")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn schedule_from_row(row: &Row<'_>) -> rusqlite::Result<ScheduleRecord> {
    Ok(ScheduleRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        entity_id: row.get("entity_id")?,
        cron_expr: row.get("cron_expr")?,
        spec_json: row.get("spec_json")?,
        next_run_at: row.get("next_run_at")?,
        event_type: row.get("event_type")?,
        payload_json: row.get("payload_json")?,
        wakeup_depth: row.get("wakeup_depth")?,
        enabled: row.get("enabled")?,
        created_by_run: row.get("created_by_run")?,
    })
}

fn thread_from_row(row: &Row<'_>) -> rusqlite::Result<ThreadRecord> {
    Ok(ThreadRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        title: row.get("title")?,
        status: row.get::<_, DbEnum<ThreadStatus>>("status")?.0,
        priority: row.get::<_, DbEnum<ThreadPriority>>("priority")?.0,
        entity_id: row.get("entity_id")?,
        next_step: row.get("next_step")?,
        notes: row.get("notes")?,
        created_at: row.get("created_at")?,
        updated_at: row.get("updated_at")?,
    })
}

fn watcher_from_row(row: &Row<'_>) -> rusqlite::Result<WatcherRecord> {
    let interval_secs: i64 = row.get("interval_secs")?;
    Ok(WatcherRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        cmd: row.get("cmd")?,
        interval_secs: u64::try_from(interval_secs).unwrap_or(0),
        mode: row.get::<_, DbEnum<WatcherMode>>("mode")?.0,
        event_type: row.get("event_type")?,
        entity_id: row.get("entity_id")?,
        reason: row.get("reason")?,
        active_hours: row.get("active_hours")?,
        emit_initial: row.get("emit_initial")?,
        last_hash: row.get("last_hash")?,
        last_excerpt: row.get("last_excerpt")?,
        last_checked_at: row.get("last_checked_at")?,
        next_check_at: row.get("next_check_at")?,
        enabled: row.get("enabled")?,
    })
}

struct DbEnum<T>(T);

impl<T> FromSql for DbEnum<T>
where
    T: FromStr,
    T::Err: fmt::Display,
{
    fn column_result(value: ValueRef<'_>) -> FromSqlResult<Self> {
        let raw = value.as_str()?;
        raw.parse::<T>()
            .map(DbEnum)
            .map_err(|error| FromSqlError::Other(Box::new(InvalidEnumText(error.to_string()))))
    }
}

#[derive(Debug)]
struct InvalidEnumText(String);

impl fmt::Display for InvalidEnumText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid enum value: {}", self.0)
    }
}

impl std::error::Error for InvalidEnumText {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;
    use tempfile::TempDir;

    fn new_event(agent_id: &str, dedup_key: Option<&str>) -> NewEvent {
        NewEvent {
            agent_id: agent_id.to_string(),
            event_type: "message".to_string(),
            entity_id: Some("entity-1".to_string()),
            dedup_key: dedup_key.map(ToString::to_string),
            payload_json: "{}".to_string(),
            priority: 0,
            wakeup_depth: 0,
            available_at: 0,
        }
    }

    fn event_for(
        agent_id: &str,
        entity_id: Option<&str>,
        dedup_key: &str,
        priority: i64,
    ) -> NewEvent {
        NewEvent {
            agent_id: agent_id.to_string(),
            event_type: "message".to_string(),
            entity_id: entity_id.map(ToString::to_string),
            dedup_key: Some(dedup_key.to_string()),
            payload_json: "{}".to_string(),
            priority,
            wakeup_depth: 0,
            available_at: 0,
        }
    }

    async fn open_db(dir: &TempDir) -> (DbHandle, PathBuf) {
        let path = dir.path().join("kairo.db");
        let handle = DbHandle::open(&path).await.expect("open database");
        (handle, path)
    }

    async fn claim_at(handle: &DbHandle, now_ms: i64, paused: &[&str]) -> Option<ClaimedEvent> {
        handle
            .claim_next_event(
                now_ms,
                60_000,
                paused.iter().map(|agent| agent.to_string()).collect(),
                HashMap::new(),
            )
            .await
            .expect("claim")
    }

    #[tokio::test]
    async fn migrations_are_idempotent_and_create_all_tables_and_fts() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("nested").join("dir").join("kairo.db");

        let handle = DbHandle::open(&path).await.expect("first open");
        drop(handle);
        let handle = DbHandle::open(&path).await.expect("second open");

        let connection = Connection::open(&path).expect("direct connection");
        let journal_mode: String = connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("active journal_mode");
        assert!(journal_mode.eq_ignore_ascii_case("wal"));

        let applied: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM schema_migrations WHERE version = 1",
                [],
                |row| row.get(0),
            )
            .expect("recorded migration");
        assert_eq!(applied, 1);

        let migrations: i64 = connection
            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("recorded migrations");
        assert_eq!(migrations, 5);

        let triaged_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = 'triaged'",
                [],
                |row| row.get(0),
            )
            .expect("triaged column");
        assert_eq!(triaged_column, 1);

        let claimed_by_run_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = 'claimed_by_run'",
                [],
                |row| row.get(0),
            )
            .expect("claimed_by_run column");
        assert_eq!(claimed_by_run_column, 1);

        let steered_at_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = 'steered_at'",
                [],
                |row| row.get(0),
            )
            .expect("steered_at column");
        assert_eq!(steered_at_column, 1);

        let spec_json_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('schedules') WHERE name = 'spec_json'",
                [],
                |row| row.get(0),
            )
            .expect("spec_json column");
        assert_eq!(spec_json_column, 1);

        let event_indexes: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name IN ('idx_events_poll', 'idx_events_ready')",
                [],
                |row| row.get(0),
            )
            .expect("event indexes");
        assert_eq!(event_indexes, 2);

        let schedule_index: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'idx_schedules_due'",
                [],
                |row| row.get(0),
            )
            .expect("schedule index");
        assert_eq!(schedule_index, 1);

        let tables: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'table' AND name IN (
                    'events', 'entity_locks', 'runs', 'memories', 'memories_fts',
                    'schedules', 'agent_overrides', 'session_attachments', 'threads',
                    'watchers', 'sources', 'schema_migrations'
                 )",
                [],
                |row| row.get(0),
            )
            .expect("created tables");
        assert_eq!(tables, 12);

        let removed_tables: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'table' AND name IN ('approvals', 'tool_audit')",
                [],
                |row| row.get(0),
            )
            .expect("removed tables");
        assert_eq!(removed_tables, 0);

        let triggers: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'trigger' AND name IN ('memories_ai', 'memories_ad', 'memories_au')",
                [],
                |row| row.get(0),
            )
            .expect("created triggers");
        assert_eq!(triggers, 3);

        connection
            .execute(
                "INSERT INTO memories (
                    id, agent_id, entity_id, kind, content, confidence, source_run_id,
                    expires_at, archived, created_at, updated_at
                 ) VALUES (?1, 'agent-1', 'entity-1', 'fact', ?2, 1.0, NULL, NULL, 0, 1, 1)",
                params![
                    kairo_core::new_memory_id(),
                    "The deployment uses SQLite with FTS5 for durable memory.",
                ],
            )
            .expect("insert memory");
        let found: String = connection
            .query_row(
                "SELECT content FROM memories_fts WHERE memories_fts MATCH 'sqlite'",
                [],
                |row| row.get(0),
            )
            .expect("FTS5 search finds the memory");
        assert!(found.contains("SQLite"));

        drop(handle);
    }

    #[test]
    fn configure_pragmas_applies_wal_and_required_settings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let connection = Connection::open(dir.path().join("pragmas.db")).expect("open database");

        configure_pragmas(&connection).expect("pragmas");

        let journal_mode: String = connection
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .expect("journal_mode");
        let synchronous: i64 = connection
            .query_row("PRAGMA synchronous", [], |row| row.get(0))
            .expect("synchronous");
        let busy_timeout: i64 = connection
            .query_row("PRAGMA busy_timeout", [], |row| row.get(0))
            .expect("busy_timeout");
        let foreign_keys: i64 = connection
            .query_row("PRAGMA foreign_keys", [], |row| row.get(0))
            .expect("foreign_keys");
        let temp_store: i64 = connection
            .query_row("PRAGMA temp_store", [], |row| row.get(0))
            .expect("temp_store");

        assert!(journal_mode.eq_ignore_ascii_case("wal"));
        assert_eq!(synchronous, 1);
        assert_eq!(busy_timeout, 5000);
        assert_eq!(foreign_keys, 1);
        assert_eq!(temp_store, 2);
    }

    #[tokio::test]
    async fn concurrent_opens_on_new_databases_do_not_fail() {
        let dir = tempfile::tempdir().expect("tempdir");

        for index in 0..20 {
            let path = dir.path().join(format!("race-{index}.db"));
            let (first, second) = tokio::join!(DbHandle::open(&path), DbHandle::open(&path));
            let first = first.expect("first concurrent open");
            let second = second.expect("second concurrent open");
            drop(first);
            drop(second);
        }
    }

    #[tokio::test]
    async fn emit_event_deduplicates_per_agent_and_allows_null_keys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let first = handle
            .emit_event(new_event("agent-a", Some("dedup-1")))
            .await
            .expect("first emit");
        let first_id = match &first {
            EmitResult::Inserted { id } => id.clone(),
            EmitResult::Deduplicated => panic!("first emit should not deduplicate"),
        };
        assert!(first_id.starts_with("evt_"));

        assert_eq!(
            handle
                .emit_event(new_event("agent-a", Some("dedup-1")))
                .await
                .expect("duplicate emit"),
            EmitResult::Deduplicated
        );

        assert!(matches!(
            handle
                .emit_event(new_event("agent-b", Some("dedup-1")))
                .await
                .expect("same dedup on another agent"),
            EmitResult::Inserted { .. }
        ));

        assert!(matches!(
            handle
                .emit_event(new_event("agent-a", None))
                .await
                .expect("emit without dedup"),
            EmitResult::Inserted { .. }
        ));
        assert!(matches!(
            handle
                .emit_event(new_event("agent-a", None))
                .await
                .expect("another emit without dedup"),
            EmitResult::Inserted { .. }
        ));

        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("agent-a count"),
            3
        );
        assert_eq!(
            handle
                .count_pending_events(Some("agent-b".to_string()))
                .await
                .expect("agent-b count"),
            1
        );
        assert_eq!(
            handle
                .count_pending_events(None)
                .await
                .expect("total count"),
            4
        );

        let stored = handle
            .get_event(first_id)
            .await
            .expect("fetch event")
            .expect("event exists");
        assert_eq!(stored.status, EventStatus::Pending);
        assert_eq!(stored.dedup_key.as_deref(), Some("dedup-1"));
    }

    #[tokio::test]
    async fn claim_respects_priority_available_at_and_paused_agents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let mut low = new_event("agent-a", Some("low"));
        low.priority = 1;
        low.entity_id = Some("low".to_string());

        let mut high = new_event("agent-b", Some("high"));
        high.priority = 9;
        high.entity_id = Some("high".to_string());

        let mut paused = new_event("agent-c", Some("paused"));
        paused.priority = 50;
        paused.entity_id = Some("paused".to_string());

        let mut future = new_event("agent-d", Some("future"));
        future.priority = 100;
        future.entity_id = Some("future".to_string());
        future.available_at = now + 1;

        for event in [&low, &high, &paused, &future] {
            handle.emit_event(event.clone()).await.expect("emit event");
        }

        let runner_by_agent = HashMap::from([
            ("agent-a".to_string(), "runner-a".to_string()),
            ("agent-b".to_string(), "runner-b".to_string()),
            ("agent-c".to_string(), "runner-c".to_string()),
            ("agent-d".to_string(), "runner-d".to_string()),
        ]);

        let first = handle
            .claim_next_event(
                now,
                60_000,
                HashSet::from(["agent-c".to_string()]),
                runner_by_agent.clone(),
            )
            .await
            .expect("first claim")
            .expect("should claim the priority 9 event");
        assert_eq!(first.event.agent_id, "agent-b");
        assert_eq!(first.event.status, EventStatus::Processing);
        assert_eq!(first.lock_key, "agent-b:high");

        let runs = handle.list_runs(None, 10).await.expect("list runs");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].id, first.run_id);
        assert_eq!(runs[0].runner_name, "runner-b");
        assert_eq!(runs[0].stage, RunStage::Execute);
        assert_eq!(runs[0].status, RunStatus::Running);

        let second = handle
            .claim_next_event(
                now,
                60_000,
                HashSet::from(["agent-c".to_string()]),
                runner_by_agent,
            )
            .await
            .expect("second claim")
            .expect("should claim the priority 1 event");
        assert_eq!(second.event.agent_id, "agent-a");

        assert!(claim_at(&handle, now, &["agent-c"]).await.is_none());
    }

    #[tokio::test]
    async fn claim_serializes_same_entity_but_allows_other_entities() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 2_000_000;

        let mut first_shared = new_event("agent-a", Some("shared-1"));
        first_shared.entity_id = Some("shared".to_string());
        first_shared.priority = 5;

        let mut second_shared = new_event("agent-a", Some("shared-2"));
        second_shared.entity_id = Some("shared".to_string());
        second_shared.priority = 1;

        let mut other = new_event("agent-a", Some("other-1"));
        other.entity_id = Some("other".to_string());
        other.priority = 1;

        for event in [&first_shared, &second_shared, &other] {
            handle.emit_event(event.clone()).await.expect("emit event");
        }

        let claimed = claim_at(&handle, now, &[])
            .await
            .expect("first claim of the shared entity");
        assert_eq!(claimed.event.dedup_key.as_deref(), Some("shared-1"));
        assert_eq!(claimed.lock_key, "agent-a:shared");

        let parallel = claim_at(&handle, now, &[])
            .await
            .expect("claim of another entity");
        assert_eq!(parallel.event.dedup_key.as_deref(), Some("other-1"));
        assert_eq!(parallel.lock_key, "agent-a:other");

        assert!(claim_at(&handle, now, &[]).await.is_none());
    }

    #[tokio::test]
    async fn entity_lock_keys_distinguish_none_from_global_entity() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 30_000;

        let mut without_entity = new_event("agent-a", Some("none"));
        without_entity.entity_id = None;

        let mut with_global = new_event("agent-a", Some("global"));
        with_global.entity_id = Some("global".to_string());

        handle
            .emit_event(without_entity)
            .await
            .expect("emit without entity");
        handle
            .emit_event(with_global)
            .await
            .expect("emit with global entity");

        let first = claim_at(&handle, now, &[])
            .await
            .expect("claim without entity");
        let second = claim_at(&handle, now, &[])
            .await
            .expect("claim of the global entity");

        let mut lock_keys = vec![first.lock_key, second.lock_key];
        lock_keys.sort();
        assert_eq!(
            lock_keys,
            vec!["agent-a".to_string(), "agent-a:global".to_string()]
        );
    }

    #[tokio::test]
    async fn expired_lease_fails_old_run_and_requeues_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 10_000;

        handle
            .emit_event(new_event("agent-a", Some("crash")))
            .await
            .expect("emit event");

        let first = handle
            .claim_next_event(now, 1_000, HashSet::new(), HashMap::new())
            .await
            .expect("initial claim")
            .expect("event available");
        let first_run_id = first.run_id.clone();
        let first_lock_key = first.lock_key.clone();

        let later = now + 1_000;
        let recovered = handle
            .claim_next_event(later, 1_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim after expiration")
            .expect("event should return to pending and be claimed");

        assert_eq!(recovered.event.id, first.event.id);
        assert_ne!(recovered.run_id, first_run_id);

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        assert_eq!(runs.len(), 2);

        let old_run = runs
            .iter()
            .find(|run| run.id == first_run_id)
            .expect("old run exists");
        assert_eq!(old_run.status, RunStatus::Failed);
        assert_eq!(
            old_run.error_text.as_deref(),
            Some("lease expired (crash recovery)")
        );
        assert_eq!(old_run.finished_at, Some(later));

        let new_run = runs
            .iter()
            .find(|run| run.id == recovered.run_id)
            .expect("new run exists");
        assert_eq!(new_run.status, RunStatus::Running);
        assert_eq!(new_run.finished_at, None);

        assert!(!handle
            .renew_lease(first_lock_key, first_run_id, later + 60_000)
            .await
            .expect("renew old lock"));
    }

    #[tokio::test]
    async fn claim_session_event_coalesces_same_entity_and_recovers_after_crash() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 5_000_000;

        for (dedup, priority) in [("a", 100), ("b", 90), ("c", 80)] {
            handle
                .emit_event(event_for("agent-a", Some("entity-1"), dedup, priority))
                .await
                .expect("emit same entity");
        }
        handle
            .emit_event(event_for("agent-a", Some("entity-2"), "other", 10))
            .await
            .expect("emit other entity");

        let (claimed, was_triaged) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                false,
                "runner".to_string(),
                10,
            )
            .await
            .expect("claim session")
            .expect("event available");
        assert!(!was_triaged);
        assert_eq!(claimed.event.entity_id.as_deref(), Some("entity-1"));
        assert_eq!(claimed.coalesced.len(), 2);
        assert!(claimed
            .coalesced
            .iter()
            .all(|event| event.entity_id.as_deref() == Some("entity-1")));
        let other = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        assert_eq!(other.len(), 1);

        let primary_id = claimed.event.id.clone();
        let coalesced_ids = claimed
            .coalesced
            .iter()
            .map(|event| event.id.clone())
            .collect::<Vec<_>>();
        handle
            .complete_run(
                claimed.run_id.clone(),
                Some(primary_id.clone()),
                claimed.lock_key.clone(),
                RunCompletion {
                    status: RunStatus::Done,
                    event_status: EventStatus::Done,
                    tokens_in: 0,
                    tokens_cached: 0,
                    tokens_out: 0,
                    cost_usd: 0.0,
                    summary: Some("coalesced".to_string()),
                    error_text: None,
                    finished_at: now + 10,
                },
            )
            .await
            .expect("complete coalesced run");
        for event_id in std::iter::once(primary_id).chain(coalesced_ids) {
            let event = handle
                .get_event(event_id)
                .await
                .expect("get event")
                .expect("event exists");
            assert_eq!(event.status, EventStatus::Done);
        }

        for (dedup, priority) in [("d", 100), ("e", 90), ("f", 80)] {
            handle
                .emit_event(event_for("agent-a", Some("entity-1"), dedup, priority))
                .await
                .expect("emit crash batch");
        }
        let (crash, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 20,
                100,
                false,
                "runner".to_string(),
                10,
            )
            .await
            .expect("claim crash batch")
            .expect("event available");
        let crash_ids = std::iter::once(crash.event.id.clone())
            .chain(crash.coalesced.iter().map(|event| event.id.clone()))
            .collect::<Vec<_>>();
        assert_eq!(crash_ids.len(), 3);

        handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1_000)
            .await
            .expect("recover expired lease");
        for event_id in crash_ids {
            let event = handle
                .get_event(event_id)
                .await
                .expect("get recovered event")
                .expect("event exists");
            assert_eq!(event.status, EventStatus::Pending);
        }
    }

    #[tokio::test]
    async fn drain_inbox_absorbs_same_entity_and_free_entity_but_not_foreign_locks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 6_000_000;

        handle
            .emit_event(event_for("agent-a", Some("entity-1"), "primary", 100))
            .await
            .expect("emit primary");
        let (claimed, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                false,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session")
            .expect("event available");

        let same = handle
            .emit_event(event_for("agent-a", Some("entity-1"), "same", 50))
            .await
            .expect("emit same entity");
        let free = handle
            .emit_event(event_for("agent-a", Some("entity-2"), "free", 60))
            .await
            .expect("emit free entity");
        let blocked = handle
            .emit_event(event_for("agent-a", Some("entity-3"), "blocked", 70))
            .await
            .expect("emit blocked entity");
        let blocked_id = match blocked {
            EmitResult::Inserted { id } => id,
            EmitResult::Deduplicated => panic!("blocked event must insert"),
        };
        let same_id = match same {
            EmitResult::Inserted { id } => id,
            EmitResult::Deduplicated => panic!("same event must insert"),
        };
        let free_id = match free {
            EmitResult::Inserted { id } => id,
            EmitResult::Deduplicated => panic!("free event must insert"),
        };

        let connection = Connection::open(&path).expect("direct connection");
        connection
            .execute(
                "INSERT INTO entity_locks (lock_key, holder_run_id, leased_until)
                 VALUES (?1, ?2, ?3)",
                params!["agent-a:entity-3", "run-other", now + 60_000],
            )
            .expect("seed foreign lock");
        drop(connection);

        let absorbed = handle
            .drain_inbox_events(
                "agent-a".to_string(),
                claimed.run_id.clone(),
                Some("entity-1".to_string()),
                10,
                now + 1,
            )
            .await
            .expect("drain inbox");
        let ids = absorbed
            .iter()
            .map(|event| event.id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids.len(), 2);
        assert!(ids.contains(&same_id.as_str()));
        assert!(ids.contains(&free_id.as_str()));
        assert!(!ids.contains(&blocked_id.as_str()));
        assert!(absorbed
            .iter()
            .all(|event| event.status == EventStatus::Processing));

        let blocked_event = handle
            .get_event(blocked_id)
            .await
            .expect("get blocked")
            .expect("blocked exists");
        assert_eq!(blocked_event.status, EventStatus::Pending);
    }

    #[tokio::test]
    async fn claim_pending_steer_event_marks_batches_and_ignores_low_priority() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 7_000_000;

        let low = handle
            .emit_event(event_for("agent-a", Some("entity-low"), "low", 10))
            .await
            .expect("emit low");
        handle
            .emit_event(event_for("agent-a", Some("entity-a"), "high-a", 80))
            .await
            .expect("emit high a");
        handle
            .emit_event(event_for("agent-a", Some("entity-b"), "high-b", 90))
            .await
            .expect("emit high b");
        let low_id = match low {
            EmitResult::Inserted { id } => id,
            EmitResult::Deduplicated => panic!("low event must insert"),
        };

        let (top, count) = handle
            .claim_pending_steer_event("agent-a".to_string(), "run-active".to_string(), 80, now)
            .await
            .expect("claim steer")
            .expect("steer event");
        assert_eq!(count, 2);
        assert_eq!(top.priority, 90);
        assert!(handle
            .claim_pending_steer_event("agent-a".to_string(), "run-active".to_string(), 80, now)
            .await
            .expect("claim steer again")
            .is_none());

        handle
            .emit_event(event_for("agent-a", Some("entity-c"), "high-c", 85))
            .await
            .expect("emit new high");
        let (top, count) = handle
            .claim_pending_steer_event("agent-a".to_string(), "run-active".to_string(), 80, now + 1)
            .await
            .expect("claim new steer")
            .expect("new steer event");
        assert_eq!(count, 1);
        assert_eq!(top.priority, 85);

        let connection = Connection::open(&path).expect("direct connection");
        let low_steered: Option<i64> = connection
            .query_row(
                "SELECT steered_at FROM events WHERE id = ?1",
                params![low_id],
                |row| row.get(0),
            )
            .expect("low steered_at");
        assert_eq!(low_steered, None);
    }

    #[tokio::test]
    async fn defer_event_returns_coalesced_events_to_pending_without_claims() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 8_000_000;

        for (dedup, priority) in [("a", 100), ("b", 90), ("c", 80)] {
            handle
                .emit_event(event_for("agent-a", Some("entity-1"), dedup, priority))
                .await
                .expect("emit event");
        }
        let (claimed, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                false,
                "runner".to_string(),
                10,
            )
            .await
            .expect("claim session")
            .expect("event available");
        let event_ids = std::iter::once(claimed.event.id.clone())
            .chain(claimed.coalesced.iter().map(|event| event.id.clone()))
            .collect::<Vec<_>>();
        assert_eq!(event_ids.len(), 3);

        let connection = Connection::open(&path).expect("direct connection");
        connection
            .execute(
                "UPDATE events SET steered_at = ?1 WHERE claimed_by_run = ?2",
                params![now, claimed.run_id],
            )
            .expect("seed steered_at");
        drop(connection);

        let new_available_at = now + 5_000;
        handle
            .defer_event(
                claimed.run_id.clone(),
                claimed.event.id.clone(),
                claimed.lock_key.clone(),
                new_available_at,
                RunCompletion {
                    status: RunStatus::Waiting,
                    event_status: EventStatus::Pending,
                    tokens_in: 0,
                    tokens_cached: 0,
                    tokens_out: 0,
                    cost_usd: 0.0,
                    summary: Some("deferred".to_string()),
                    error_text: None,
                    finished_at: now + 1,
                },
            )
            .await
            .expect("defer run");

        for event_id in event_ids {
            let event = handle
                .get_event(event_id)
                .await
                .expect("get event")
                .expect("event exists");
            assert_eq!(event.status, EventStatus::Pending);
            assert_eq!(event.available_at, new_available_at);
        }
        let connection = Connection::open(&path).expect("direct connection");
        let claimed_or_steered: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM events
                 WHERE claimed_by_run IS NOT NULL OR steered_at IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .expect("claimed or steered count");
        assert_eq!(claimed_or_steered, 0);
    }

    #[tokio::test]
    async fn failed_completion_returns_coalesced_events_to_pending() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 8_100_000;

        for (dedup, priority) in [("a", 100), ("b", 90)] {
            handle
                .emit_event(event_for("agent-a", Some("entity-1"), dedup, priority))
                .await
                .expect("emit event");
        }
        let (claimed, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                false,
                "runner".to_string(),
                10,
            )
            .await
            .expect("claim session")
            .expect("event available");
        assert_eq!(claimed.coalesced.len(), 1);
        let coalesced_id = claimed.coalesced[0].id.clone();
        let connection = Connection::open(&path).expect("direct connection");
        connection
            .execute(
                "UPDATE events SET steered_at = ?1 WHERE id = ?2",
                params![now, coalesced_id],
            )
            .expect("seed steered_at");
        drop(connection);

        handle
            .complete_run(
                claimed.run_id.clone(),
                Some(claimed.event.id.clone()),
                claimed.lock_key.clone(),
                RunCompletion {
                    status: RunStatus::Failed,
                    event_status: EventStatus::Failed,
                    tokens_in: 0,
                    tokens_cached: 0,
                    tokens_out: 0,
                    cost_usd: 0.0,
                    summary: None,
                    error_text: Some("failed".to_string()),
                    finished_at: now + 1,
                },
            )
            .await
            .expect("complete failed run");

        let primary = handle
            .get_event(claimed.event.id)
            .await
            .expect("get primary")
            .expect("primary exists");
        assert_eq!(primary.status, EventStatus::Failed);
        let coalesced = handle
            .get_event(coalesced_id)
            .await
            .expect("get coalesced")
            .expect("coalesced exists");
        assert_eq!(coalesced.status, EventStatus::Pending);
        let connection = Connection::open(&path).expect("direct connection");
        let (claimed_by_run, steered_at): (Option<String>, Option<i64>) = connection
            .query_row(
                "SELECT claimed_by_run, steered_at FROM events WHERE id = ?1",
                params![coalesced.id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("coalesced state");
        assert_eq!(claimed_by_run, None);
        assert_eq!(steered_at, None);
    }

    #[tokio::test]
    async fn expired_lease_recovery_clears_claim_and_steer_markers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 8_200_000;

        handle
            .emit_event(event_for("agent-a", Some("entity-1"), "a", 100))
            .await
            .expect("emit event");
        let (claimed, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                100,
                false,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session")
            .expect("event available");
        let connection = Connection::open(&path).expect("direct connection");
        connection
            .execute(
                "UPDATE events SET steered_at = ?1 WHERE id = ?2",
                params![now, claimed.event.id],
            )
            .expect("seed steered_at");
        drop(connection);

        handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1_000)
            .await
            .expect("recover expired lease");

        let event = handle
            .get_event(claimed.event.id)
            .await
            .expect("get recovered event")
            .expect("event exists");
        assert_eq!(event.status, EventStatus::Pending);
        let connection = Connection::open(&path).expect("direct connection");
        let (claimed_by_run, steered_at): (Option<String>, Option<i64>) = connection
            .query_row(
                "SELECT claimed_by_run, steered_at FROM events WHERE id = ?1",
                params![event.id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("event markers");
        assert_eq!(claimed_by_run, None);
        assert_eq!(steered_at, None);
    }

    #[tokio::test]
    async fn stale_run_cannot_complete_after_lease_recovery() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 20_000;

        handle
            .emit_event(new_event("agent-a", Some("stale")))
            .await
            .expect("emit event");

        let first = handle
            .claim_next_event(now, 1_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim a")
            .expect("event available");

        let later = now + 1_000;
        let second = handle
            .claim_next_event(later, 1_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim b")
            .expect("event claimed after recovery");

        let result = handle
            .complete_run(
                first.run_id.clone(),
                Some(first.event.id.clone()),
                first.lock_key.clone(),
                RunCompletion {
                    status: RunStatus::Done,
                    event_status: EventStatus::Done,
                    tokens_in: 1,
                    tokens_cached: 0,
                    tokens_out: 1,
                    cost_usd: 0.01,
                    summary: Some("stale completion".to_string()),
                    error_text: None,
                    finished_at: later + 10,
                },
            )
            .await;

        assert!(matches!(
            result,
            Err(DbError::LeaseLost { ref run_id }) if run_id == &first.run_id
        ));

        let event = handle
            .get_event(first.event.id.clone())
            .await
            .expect("fetch event")
            .expect("event exists");
        assert_eq!(event.status, EventStatus::Processing);

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        let old_run = runs
            .iter()
            .find(|run| run.id == first.run_id)
            .expect("old run exists");
        assert_eq!(old_run.status, RunStatus::Failed);
        assert_eq!(
            old_run.error_text.as_deref(),
            Some("lease expired (crash recovery)")
        );

        let new_run = runs
            .iter()
            .find(|run| run.id == second.run_id)
            .expect("new run exists");
        assert_eq!(new_run.status, RunStatus::Running);

        assert!(claim_at(&handle, later, &[]).await.is_none());
    }

    #[tokio::test]
    async fn renew_lease_and_complete_run_update_usage_and_release_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 3_000_000;

        handle
            .emit_event(new_event("agent-a", Some("complete-me")))
            .await
            .expect("emit event");

        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");

        assert!(handle
            .renew_lease(
                claimed.lock_key.clone(),
                claimed.run_id.clone(),
                now + 120_000,
            )
            .await
            .expect("renew lease"));
        assert!(!handle
            .renew_lease(
                claimed.lock_key.clone(),
                "run_missing".to_string(),
                now + 120_000,
            )
            .await
            .expect("renew lease with wrong holder"));

        handle
            .complete_run(
                claimed.run_id.clone(),
                Some(claimed.event.id.clone()),
                claimed.lock_key.clone(),
                RunCompletion {
                    status: RunStatus::Done,
                    event_status: EventStatus::Done,
                    tokens_in: 1200,
                    tokens_cached: 300,
                    tokens_out: 450,
                    cost_usd: 0.123,
                    summary: Some("run summary".to_string()),
                    error_text: None,
                    finished_at: now + 500,
                },
            )
            .await
            .expect("complete run");

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0].status, RunStatus::Done);
        assert_eq!(runs[0].tokens_in, 1200);
        assert_eq!(runs[0].tokens_cached, 300);
        assert_eq!(runs[0].tokens_out, 450);
        assert_eq!(runs[0].cost_usd, 0.123);
        assert_eq!(runs[0].summary.as_deref(), Some("run summary"));
        assert_eq!(runs[0].finished_at, Some(now + 500));

        let event = handle
            .get_event(claimed.event.id)
            .await
            .expect("fetch event")
            .expect("event exists");
        assert_eq!(event.status, EventStatus::Done);

        assert!(handle
            .get_event("evt_inexistente".to_string())
            .await
            .expect("fetch missing event")
            .is_none());

        handle
            .emit_event(new_event("agent-a", Some("after-complete")))
            .await
            .expect("emit next event");
        let next = claim_at(&handle, now + 1_000, &[])
            .await
            .expect("released lock allows a new claim");
        assert_eq!(next.event.dedup_key.as_deref(), Some("after-complete"));
        assert_eq!(next.lock_key, "agent-a:entity-1");
    }

    #[tokio::test]
    async fn lease_is_live_checks_the_lease_without_extending_it() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = 3_700_000;

        handle
            .emit_event(new_event("agent-a", Some("live")))
            .await
            .expect("emit event");
        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");

        assert!(handle
            .lease_is_live(claimed.lock_key.clone(), claimed.run_id.clone(), now,)
            .await
            .expect("check live lease"));
        assert!(!handle
            .lease_is_live(claimed.lock_key.clone(), "run_missing".to_string(), now,)
            .await
            .expect("check wrong holder"));
        assert!(!handle
            .lease_is_live(
                claimed.lock_key.clone(),
                claimed.run_id.clone(),
                now + 60_000,
            )
            .await
            .expect("check expired lease"));

        let connection = Connection::open(&path).expect("open sqlite directly");
        let leased_until: i64 = connection
            .query_row(
                "SELECT leased_until FROM entity_locks WHERE lock_key = ?1",
                params![claimed.lock_key],
                |row| row.get(0),
            )
            .expect("read lease");
        assert_eq!(leased_until, now + 60_000);
    }

    #[tokio::test]
    async fn mark_event_ready_for_session_closes_triage_run_and_releases_lock() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 4_000_000;

        handle
            .emit_event(new_event("agent-a", Some("ready")))
            .await
            .expect("emit event");
        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");

        handle
            .mark_event_ready_for_session(
                claimed.run_id.clone(),
                claimed.event.id.clone(),
                claimed.lock_key.clone(),
                now + 500,
                "ready for session".to_string(),
            )
            .await
            .expect("mark ready");

        let event = handle
            .get_event(claimed.event.id.clone())
            .await
            .expect("fetch event")
            .expect("event exists");
        assert_eq!(event.status, EventStatus::Pending);

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        let run = runs
            .iter()
            .find(|run| run.id == claimed.run_id)
            .expect("run exists");
        assert_eq!(run.stage, RunStage::Triage);
        assert_eq!(run.status, RunStatus::Done);
        assert_eq!(run.summary.as_deref(), Some("ready for session"));
        assert_eq!(run.finished_at, Some(now + 500));

        assert!(handle
            .claim_next_event(now + 1, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim next event")
            .is_none());
        assert!(matches!(
            handle
                .mark_event_ready_for_session(
                    claimed.run_id,
                    claimed.event.id,
                    claimed.lock_key,
                    now + 1_000,
                    "again".to_string(),
                )
                .await,
            Err(DbError::LeaseLost { .. })
        ));
    }

    #[tokio::test]
    async fn claim_session_event_orders_triaged_events_first() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 5_000_000;

        handle
            .emit_event(new_event("agent-a", Some("triaged")))
            .await
            .expect("emit event");
        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");
        handle
            .mark_event_ready_for_session(
                claimed.run_id,
                claimed.event.id,
                claimed.lock_key,
                now + 500,
                "triaged".to_string(),
            )
            .await
            .expect("mark ready");

        let mut untriaged = new_event("agent-a", Some("untriaged"));
        untriaged.entity_id = Some("entity-2".to_string());
        untriaged.priority = 9;
        handle
            .emit_event(untriaged)
            .await
            .expect("emit untriaged event");

        let (first, was_triaged) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1,
                90_000,
                false,
                "session-runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");
        assert_eq!(first.event.dedup_key.as_deref(), Some("triaged"));
        assert!(was_triaged);
        assert_eq!(first.lock_key, "agent-a:entity-1");

        let (second, was_triaged) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1,
                90_000,
                false,
                "session-runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");
        assert_eq!(second.event.dedup_key.as_deref(), Some("untriaged"));
        assert!(!was_triaged);
        assert_eq!(second.lock_key, "agent-a:entity-2");

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        let session_run = runs
            .iter()
            .find(|run| run.id == first.run_id)
            .expect("session run exists");
        assert_eq!(session_run.runner_name, "session-runner");
        assert_eq!(session_run.stage, RunStage::Execute);
        assert_eq!(session_run.status, RunStatus::Running);
    }

    #[tokio::test]
    async fn claim_session_event_require_triaged_ignores_untriaged_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 6_000_000;

        handle
            .emit_event(new_event("agent-a", Some("untriaged")))
            .await
            .expect("emit event");

        assert!(handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .is_none());

        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");
        handle
            .mark_event_ready_for_session(
                claimed.run_id,
                claimed.event.id,
                claimed.lock_key,
                now + 500,
                "triaged".to_string(),
            )
            .await
            .expect("mark ready");

        let (event, was_triaged) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1,
                60_000,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");
        assert_eq!(event.event.dedup_key.as_deref(), Some("untriaged"));
        assert!(was_triaged);
    }

    #[tokio::test]
    async fn peek_ready_event_for_wake_returns_top_event_and_unlocked_count() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 7_000_000;

        let mut high = new_event("agent-a", Some("high"));
        high.priority = 5;
        let mut low = new_event("agent-a", Some("low"));
        low.entity_id = Some("entity-2".to_string());
        low.priority = 1;

        for event in [high, low] {
            handle.emit_event(event).await.expect("emit event");
        }

        for _ in 0..2 {
            let claimed = handle
                .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
                .await
                .expect("claim")
                .expect("event available");
            handle
                .mark_event_ready_for_session(
                    claimed.run_id,
                    claimed.event.id,
                    claimed.lock_key,
                    now + 500,
                    "triaged".to_string(),
                )
                .await
                .expect("mark ready");
        }

        let (event, count) = handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1)
            .await
            .expect("peek")
            .expect("ready event");
        assert_eq!(event.dedup_key.as_deref(), Some("high"));
        assert_eq!(count, 2);

        let (claimed, _) = handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1,
                60_000,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");
        assert_eq!(claimed.event.dedup_key.as_deref(), Some("high"));

        let (event, count) = handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1)
            .await
            .expect("peek")
            .expect("ready event");
        assert_eq!(event.dedup_key.as_deref(), Some("low"));
        assert_eq!(count, 1);

        handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1,
                60_000,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");

        assert!(handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1)
            .await
            .expect("peek")
            .is_none());
    }

    #[tokio::test]
    async fn peek_ready_event_for_wake_recovers_expired_leases() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 8_000_000;

        handle
            .emit_event(new_event("agent-a", Some("wake")))
            .await
            .expect("emit event");
        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");
        handle
            .mark_event_ready_for_session(
                claimed.run_id,
                claimed.event.id,
                claimed.lock_key,
                now + 500,
                "triaged".to_string(),
            )
            .await
            .expect("mark ready");

        handle
            .claim_session_event(
                "agent-a".to_string(),
                now + 1_000,
                100,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("event available");

        assert!(handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1_099)
            .await
            .expect("peek before expiry")
            .is_none());

        let (event, count) = handle
            .peek_ready_event_for_wake("agent-a".to_string(), now + 1_100)
            .await
            .expect("peek after expiry")
            .expect("recovered event");
        assert_eq!(event.dedup_key.as_deref(), Some("wake"));
        assert_eq!(count, 1);
    }

    #[tokio::test]
    async fn count_ready_events_respects_triaged_and_active_locks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 9_000_000;

        handle
            .emit_event(new_event("agent-a", Some("first")))
            .await
            .expect("emit event");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let mut second = new_event("agent-a", Some("second"));
        second.entity_id = Some("entity-2".to_string());
        handle.emit_event(second).await.expect("emit event");

        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, true)
                .await
                .expect("count all"),
            2
        );
        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, false)
                .await
                .expect("count triaged"),
            0
        );

        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");
        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, true)
                .await
                .expect("count with lock"),
            1
        );

        handle
            .mark_event_ready_for_session(
                claimed.run_id,
                claimed.event.id,
                claimed.lock_key,
                now + 500,
                "triaged".to_string(),
            )
            .await
            .expect("mark ready");

        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, true)
                .await
                .expect("count all after triage"),
            2
        );
        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, false)
                .await
                .expect("count triaged after triage"),
            1
        );

        assert!(
            handle
                .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
                .await
                .expect("claim")
                .expect("untriaged event available")
                .event
                .dedup_key
                .as_deref()
                == Some("second")
        );

        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, true)
                .await
                .expect("count with one lock"),
            1
        );

        handle
            .claim_session_event(
                "agent-a".to_string(),
                now,
                60_000,
                true,
                "runner".to_string(),
                1,
            )
            .await
            .expect("claim session event")
            .expect("triaged event available");

        assert_eq!(
            handle
                .count_ready_events("agent-a".to_string(), now, true)
                .await
                .expect("count with both locks"),
            0
        );
    }

    #[tokio::test]
    async fn set_agent_mode_upserts_and_lists_overrides() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        assert!(handle
            .get_agent_modes()
            .await
            .expect("empty modes")
            .is_empty());

        handle
            .set_agent_mode("agent-a".to_string(), AgentMode::Active, 100)
            .await
            .expect("set mode a");
        handle
            .set_agent_mode("agent-b".to_string(), AgentMode::Paused, 200)
            .await
            .expect("set mode b");

        let modes = handle.get_agent_modes().await.expect("read modes");
        assert_eq!(modes.len(), 2);
        assert_eq!(modes.get("agent-a"), Some(&AgentMode::Active));
        assert_eq!(modes.get("agent-b"), Some(&AgentMode::Paused));

        handle
            .set_agent_mode("agent-a".to_string(), AgentMode::Active, 300)
            .await
            .expect("update mode a");

        let modes = handle.get_agent_modes().await.expect("re-read modes");
        assert_eq!(modes.get("agent-a"), Some(&AgentMode::Active));
        assert_eq!(modes.len(), 2);
    }

    #[tokio::test]
    async fn session_attachments_round_trip_touch_and_detach() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let first = SessionAttachment {
            agent_id: "agent-a".to_string(),
            session_pid: Some(1234),
            wake_cmd: Some("wake-a".to_string()),
            attached_at: 1_000,
            last_seen_at: 1_000,
        };
        let second = SessionAttachment {
            agent_id: "agent-b".to_string(),
            session_pid: None,
            wake_cmd: Some("wake-b".to_string()),
            attached_at: 2_000,
            last_seen_at: 2_000,
        };

        handle
            .attach_session(first.clone())
            .await
            .expect("attach first");
        handle
            .attach_session(second.clone())
            .await
            .expect("attach second");

        assert_eq!(
            handle
                .get_session_attachment("agent-a".to_string())
                .await
                .expect("get first"),
            Some(first.clone())
        );
        assert_eq!(
            handle
                .list_session_attachments()
                .await
                .expect("list attachments"),
            vec![first.clone(), second.clone()]
        );

        assert!(handle
            .touch_session_attachment("agent-a".to_string(), 3_000)
            .await
            .expect("touch first"));
        let touched = handle
            .get_session_attachment("agent-a".to_string())
            .await
            .expect("get touched")
            .expect("attachment exists");
        assert_eq!(touched.last_seen_at, 3_000);
        assert!(!handle
            .touch_session_attachment("agent-missing".to_string(), 3_000)
            .await
            .expect("touch missing"));

        let replacement = SessionAttachment {
            session_pid: Some(9999),
            last_seen_at: 4_000,
            ..first.clone()
        };
        handle
            .attach_session(replacement.clone())
            .await
            .expect("replace attachment");
        assert_eq!(
            handle
                .get_session_attachment("agent-a".to_string())
                .await
                .expect("get replacement"),
            Some(replacement)
        );

        assert!(handle
            .detach_session("agent-a".to_string())
            .await
            .expect("detach first"));
        assert!(!handle
            .detach_session("agent-a".to_string())
            .await
            .expect("detach first again"));
        assert_eq!(
            handle
                .list_session_attachments()
                .await
                .expect("list remaining"),
            vec![second]
        );
    }

    #[tokio::test]
    async fn fire_due_schedules_with_skip_advances_cron_and_keeps_one_shot() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;
        let cron = "*/5 * * * *";

        let skipped_cron = handle
            .add_schedule(new_schedule("agent-a", Some(cron), now - 1))
            .await
            .expect("skipped cron");
        let skipped_one_shot = handle
            .add_schedule(new_schedule("agent-a", None, now - 1))
            .await
            .expect("skipped one-shot");
        let active_cron = handle
            .add_schedule(new_schedule("agent-b", Some(cron), now - 1))
            .await
            .expect("active cron");

        let fired = handle
            .fire_due_schedules_with_skip(now, HashSet::from(["agent-a".to_string()]))
            .await
            .expect("fire with skip");
        assert_eq!(fired, 1);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("agent-a pending"),
            0
        );
        assert_eq!(
            handle
                .count_pending_events(Some("agent-b".to_string()))
                .await
                .expect("agent-b pending"),
            1
        );

        let agent_a = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list agent-a schedules");
        let stored_cron = schedule_by_id(&agent_a, &skipped_cron);
        assert!(stored_cron.enabled);
        assert!(stored_cron.next_run_at > now);
        let stored_one_shot = schedule_by_id(&agent_a, &skipped_one_shot);
        assert!(stored_one_shot.enabled);
        assert_eq!(stored_one_shot.next_run_at, now - 1);

        let agent_b = handle
            .list_schedules(Some("agent-b".to_string()), false)
            .await
            .expect("list agent-b schedules");
        assert!(schedule_by_id(&agent_b, &active_cron).next_run_at > now);

        assert_eq!(
            handle
                .fire_due_schedules(now)
                .await
                .expect("fire without skip"),
            1
        );
        let agent_a = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list agent-a after fire");
        assert!(!schedule_by_id(&agent_a, &skipped_one_shot).enabled);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("agent-a pending after fire"),
            1
        );
    }

    #[tokio::test]
    async fn list_recent_memories_for_agent_filters_and_orders() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = now_epoch_ms();

        let first = handle
            .put_memory(memory("agent-a", Some("entity-1"), "first"))
            .await
            .expect("first memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = handle
            .put_memory(memory("agent-a", Some("entity-2"), "second"))
            .await
            .expect("second memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let mut expired = memory("agent-a", Some("entity-1"), "expired");
        expired.expires_at = Some(now - 1);
        handle.put_memory(expired).await.expect("expired memory");
        let archived = handle
            .put_memory(memory("agent-a", Some("entity-1"), "archived"))
            .await
            .expect("archived memory");
        handle
            .archive_memories_by_ids("agent-a".to_string(), vec![archived], now)
            .await
            .expect("archive memory");
        handle
            .put_memory(memory("agent-b", Some("entity-1"), "foreign"))
            .await
            .expect("foreign memory");

        let memories = handle
            .list_recent_memories_for_agent("agent-a".to_string(), 10, now)
            .await
            .expect("list recent memories");
        let ids: Vec<&str> = memories.iter().map(|memory| memory.id.as_str()).collect();
        assert_eq!(ids, vec![second.as_str(), first.as_str()]);

        let limited = handle
            .list_recent_memories_for_agent("agent-a".to_string(), 1, now)
            .await
            .expect("list limited memories");
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, second);
    }

    fn memory(agent_id: &str, entity_id: Option<&str>, content: &str) -> NewMemory {
        NewMemory {
            agent_id: agent_id.to_string(),
            entity_id: entity_id.map(ToString::to_string),
            kind: MemoryKind::Fact,
            content: content.to_string(),
            confidence: 1.0,
            source_run_id: None,
            expires_at: None,
        }
    }

    fn new_source(
        id: Option<&str>,
        cmd: &str,
        interval_secs: u64,
        next_check_at: i64,
    ) -> NewSource {
        NewSource {
            id: id.map(ToString::to_string),
            cmd: cmd.to_string(),
            interval_secs,
            next_check_at,
        }
    }

    fn config_source(
        id: &str,
        cmd: &str,
        interval_secs: u64,
        next_check_at: i64,
        enabled: bool,
    ) -> ConfigSourceSync {
        ConfigSourceSync {
            id: id.to_string(),
            cmd: cmd.to_string(),
            interval_secs,
            next_check_at,
            enabled,
        }
    }

    fn source_event(agent_id: &str, dedup_key: &str) -> NewEvent {
        NewEvent {
            agent_id: agent_id.to_string(),
            event_type: "source_event".to_string(),
            entity_id: None,
            dedup_key: Some(dedup_key.to_string()),
            payload_json: "{}".to_string(),
            priority: 50,
            wakeup_depth: 0,
            available_at: 0,
        }
    }

    fn source_by_id<'a>(sources: &'a [SourceRecord], id: &str) -> &'a SourceRecord {
        sources
            .iter()
            .find(|source| source.id == id)
            .expect("source exists")
    }

    #[tokio::test]
    async fn sources_add_list_and_remove_protect_config_ids() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let cli_id = handle
            .add_source(new_source(Some("cli-source"), "check-cli", 30, 1_000))
            .await
            .expect("explicit source id");
        let generated = handle
            .add_source(new_source(None, "check-generated", 5, 2_000))
            .await
            .expect("generated source id");

        assert_eq!(cli_id, "cli-source");
        assert!(generated.starts_with("src_"));

        let sources = handle.list_sources(false).await.expect("list sources");
        assert_eq!(sources.len(), 2);
        assert_eq!(sources[0].id, "cli-source");
        assert_eq!(sources[0].interval_secs, 30);
        assert_eq!(sources[1].id, generated);

        assert!(matches!(
            handle
                .add_source(new_source(Some("cfg:bad"), "check", 5, 1_000))
                .await,
            Err(DbError::InvalidData(_))
        ));
        assert!(matches!(
            handle.add_source(new_source(None, "check", 2, 1_000)).await,
            Err(DbError::InvalidData(_))
        ));
        assert!(matches!(
            handle.remove_source("cfg:inbox".to_string()).await,
            Err(DbError::InvalidData(_))
        ));
        assert!(handle
            .remove_source(cli_id.clone())
            .await
            .expect("remove source"));
        assert!(!handle
            .remove_source(cli_id)
            .await
            .expect("remove source again"));
    }

    #[tokio::test]
    async fn sync_config_sources_preserves_state_and_disables_removed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let cli_id = handle
            .add_source(new_source(Some("cli-source"), "check-cli", 30, 1_000))
            .await
            .expect("cli source");
        handle
            .sync_config_sources(vec![config_source("inbox", "check-inbox", 60, 5_000, true)])
            .await
            .expect("initial sync");

        handle
            .record_source_check(
                SourceCheck {
                    id: "cfg:inbox".to_string(),
                    checked_at: 500,
                    next_check_at: 5_000,
                    cursor: Some("cursor-1".to_string()),
                },
                Vec::new(),
            )
            .await
            .expect("record cursor");

        handle
            .sync_config_sources(vec![config_source("inbox", "check-inbox", 60, 9_000, true)])
            .await
            .expect("idempotent sync");
        let sources = handle.list_sources(false).await.expect("list sources");
        let inbox = source_by_id(&sources, "cfg:inbox");
        assert_eq!(inbox.next_check_at, 5_000);
        assert_eq!(inbox.cursor.as_deref(), Some("cursor-1"));

        handle
            .sync_config_sources(vec![config_source("inbox", "check-new", 60, 7_000, true)])
            .await
            .expect("changed command sync");
        let sources = handle
            .list_sources(false)
            .await
            .expect("list changed sources");
        let inbox = source_by_id(&sources, "cfg:inbox");
        assert_eq!(inbox.cmd, "check-new");
        assert_eq!(inbox.next_check_at, 7_000);
        assert_eq!(inbox.cursor.as_deref(), Some("cursor-1"));

        handle
            .sync_config_sources(Vec::new())
            .await
            .expect("remove config source");
        let sources = handle.list_sources(false).await.expect("list all sources");
        assert!(!source_by_id(&sources, "cfg:inbox").enabled);
        assert!(source_by_id(&sources, &cli_id).enabled);
    }

    #[tokio::test]
    async fn claim_due_sources_advances_next_check_once_per_tick() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let due = handle
            .add_source(new_source(Some("due"), "check-due", 60, 1_000))
            .await
            .expect("due source");
        let future = handle
            .add_source(new_source(Some("future"), "check-future", 60, 5_000))
            .await
            .expect("future source");

        let claimed = handle.claim_due_sources(1_000).await.expect("claim due");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, due);
        assert_eq!(claimed[0].next_check_at, 61_000);

        assert!(handle
            .claim_due_sources(1_000)
            .await
            .expect("claim again")
            .is_empty());

        let sources = handle.list_sources(false).await.expect("list sources");
        assert_eq!(source_by_id(&sources, &due).next_check_at, 61_000);
        assert_eq!(source_by_id(&sources, &future).next_check_at, 5_000);
    }

    #[tokio::test]
    async fn record_source_check_inserts_deduped_events_and_preserves_cursor() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let id = handle
            .add_source(new_source(Some("inbox"), "check-inbox", 30, 1_000))
            .await
            .expect("source");

        let inserted = handle
            .record_source_check(
                SourceCheck {
                    id: id.clone(),
                    checked_at: 1_000,
                    next_check_at: 31_000,
                    cursor: Some("cursor-1".to_string()),
                },
                vec![
                    source_event("agent-a", "same"),
                    source_event("agent-a", "same"),
                    source_event("agent-a", "other"),
                ],
            )
            .await
            .expect("record check");
        assert_eq!(inserted, 2);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("pending events"),
            2
        );

        let sources = handle.list_sources(false).await.expect("list sources");
        let source = source_by_id(&sources, &id);
        assert_eq!(source.cursor.as_deref(), Some("cursor-1"));
        assert_eq!(source.last_checked_at, Some(1_000));
        assert_eq!(source.next_check_at, 31_000);

        handle
            .record_source_check(
                SourceCheck {
                    id: id.clone(),
                    checked_at: 2_000,
                    next_check_at: 32_000,
                    cursor: None,
                },
                Vec::new(),
            )
            .await
            .expect("record without cursor");
        let sources = handle.list_sources(false).await.expect("list after second");
        let source = source_by_id(&sources, &id);
        assert_eq!(source.cursor.as_deref(), Some("cursor-1"));
        assert_eq!(source.last_checked_at, Some(2_000));
        assert_eq!(source.next_check_at, 32_000);

        assert!(matches!(
            handle
                .record_source_check(
                    SourceCheck {
                        id: "missing".to_string(),
                        checked_at: 3_000,
                        next_check_at: 4_000,
                        cursor: None,
                    },
                    vec![source_event("agent-b", "missing")],
                )
                .await,
            Err(DbError::InvalidData(_))
        ));
    }

    fn new_schedule(agent_id: &str, cron_expr: Option<&str>, next_run_at: i64) -> NewSchedule {
        NewSchedule {
            agent_id: agent_id.to_string(),
            entity_id: Some("entity-1".to_string()),
            cron_expr: cron_expr.map(ToString::to_string),
            spec_json: None,
            next_run_at,
            event_type: "timer".to_string(),
            payload_json: r#"{"reason":"test"}"#.to_string(),
            wakeup_depth: 1,
            created_by_run: None,
        }
    }

    #[tokio::test]
    async fn put_and_query_memories_handles_fts_special_characters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let content = r#"foo:bar (test) -baz "quoted" AND OR"#;
        let now = now_epoch_ms();

        let id = handle
            .put_memory(NewMemory {
                agent_id: "agent-a".to_string(),
                entity_id: Some("entity-1".to_string()),
                kind: MemoryKind::Fact,
                content: content.to_string(),
                confidence: 0.9,
                source_run_id: None,
                expires_at: None,
            })
            .await
            .expect("store memory");

        let found = handle
            .query_memories("agent-a".to_string(), content.to_string(), None, 10, now)
            .await
            .expect("query memory");

        assert_eq!(found.len(), 1);
        assert_eq!(found[0].id, id);
        assert_eq!(found[0].entity_id.as_deref(), Some("entity-1"));
        assert_eq!(found[0].kind, MemoryKind::Fact);
        assert_eq!(found[0].confidence, 0.9);
    }

    #[tokio::test]
    async fn memories_respect_entity_agent_and_ttl_filters() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = now_epoch_ms();

        for (agent, entity) in [
            ("agent-a", Some("entity-1")),
            ("agent-a", Some("entity-2")),
            ("agent-a", None),
            ("agent-b", Some("entity-1")),
        ] {
            handle
                .put_memory(memory(agent, entity, "alpha memory"))
                .await
                .expect("store memory");
        }

        let mut expired = memory("agent-a", Some("entity-1"), "alpha expired");
        expired.expires_at = Some(now - 1);
        handle
            .put_memory(expired)
            .await
            .expect("store expired memory");

        let entity_one = handle
            .query_memories(
                "agent-a".to_string(),
                "alpha".to_string(),
                Some("entity-1".to_string()),
                10,
                now,
            )
            .await
            .expect("query entity-1");
        assert_eq!(entity_one.len(), 1);
        assert_eq!(entity_one[0].entity_id.as_deref(), Some("entity-1"));

        let all_agent_a = handle
            .query_memories("agent-a".to_string(), "alpha".to_string(), None, 10, now)
            .await
            .expect("query agent-a");
        assert_eq!(all_agent_a.len(), 3);

        let all_agent_b = handle
            .query_memories("agent-b".to_string(), "alpha".to_string(), None, 10, now)
            .await
            .expect("query agent-b");
        assert_eq!(all_agent_b.len(), 1);

        let recent = handle
            .recent_memories("agent-a".to_string(), None, 10, now)
            .await
            .expect("recent memories");
        assert_eq!(
            recent.len(),
            1,
            "a run without an entity should only inject global memories"
        );
        assert_eq!(recent[0].entity_id, None);
        assert_eq!(recent[0].content, "alpha memory");

        let query_all = handle
            .query_memories("agent-a".to_string(), "  \"\"  ".to_string(), None, 10, now)
            .await
            .expect("empty query fallback");
        assert_eq!(
            query_all.len(),
            3,
            "an explicit query without an entity still sees all entities"
        );

        let recent_entity = handle
            .recent_memories("agent-a".to_string(), Some("entity-1".to_string()), 10, now)
            .await
            .expect("recent for entity-1");
        assert_eq!(recent_entity.len(), 1);
        assert_eq!(recent_entity[0].entity_id.as_deref(), Some("entity-1"));
    }

    #[tokio::test]
    async fn put_memory_rejects_invalid_confidence() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        for confidence in [-0.1, 1.1, f64::NAN, f64::INFINITY] {
            let mut candidate = memory("agent-a", None, "x");
            candidate.confidence = confidence;
            let result = handle.put_memory(candidate).await;
            assert!(
                matches!(result, Err(DbError::InvalidData(_))),
                "confidence {confidence} should be rejected"
            );
        }
    }

    #[tokio::test]
    async fn empty_fts_query_falls_back_to_recent_memories() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let first = handle
            .put_memory(memory("agent-a", None, "first memory"))
            .await
            .expect("first memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = handle
            .put_memory(memory("agent-a", None, "second memory"))
            .await
            .expect("second memory");

        let recent = handle
            .query_memories(
                "agent-a".to_string(),
                "  \"\"  ".to_string(),
                None,
                10,
                now_epoch_ms(),
            )
            .await
            .expect("fallback to recent");

        assert_eq!(recent.len(), 2);
        assert_eq!(recent[0].id, second);
        assert_eq!(recent[1].id, first);
    }

    #[tokio::test]
    async fn add_cancel_and_list_schedules() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let first = handle
            .add_schedule(new_schedule("agent-a", None, 3_000))
            .await
            .expect("first schedule");
        let second = handle
            .add_schedule(new_schedule("agent-a", None, 1_000))
            .await
            .expect("second schedule");
        let third = handle
            .add_schedule(new_schedule("agent-a", None, 2_000))
            .await
            .expect("third schedule");
        let other = handle
            .add_schedule(new_schedule("agent-b", None, 500))
            .await
            .expect("schedule from another agent");

        assert!(first.starts_with("sch_"));
        assert!(second.starts_with("sch_"));
        assert!(third.starts_with("sch_"));
        assert!(other.starts_with("sch_"));

        let enabled = handle
            .list_schedules(Some("agent-a".to_string()), true)
            .await
            .expect("list enabled");
        let ids: Vec<&str> = enabled
            .iter()
            .map(|schedule| schedule.id.as_str())
            .collect();
        assert_eq!(ids, vec![second.as_str(), third.as_str(), first.as_str()]);
        assert!(enabled.iter().all(|schedule| schedule.enabled));

        assert!(handle
            .cancel_schedule(Some("agent-a".to_string()), second.clone())
            .await
            .expect("cancel schedule"));
        assert!(!handle
            .cancel_schedule(Some("agent-a".to_string()), second.clone())
            .await
            .expect("cancel again"));
        assert!(!handle
            .cancel_schedule(Some("agent-b".to_string()), first.clone())
            .await
            .expect("cancel with wrong agent"));

        let enabled = handle
            .list_schedules(Some("agent-a".to_string()), true)
            .await
            .expect("re-list enabled");
        assert_eq!(enabled.len(), 2);
        assert!(enabled.iter().all(|schedule| schedule.id != second));

        let all = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list all");
        assert_eq!(all.len(), 3);
        assert!(all
            .iter()
            .any(|schedule| schedule.id == second && !schedule.enabled));

        let agent_b = handle
            .list_schedules(Some("agent-b".to_string()), false)
            .await
            .expect("list agent-b");
        assert_eq!(agent_b.len(), 1);
        assert_eq!(agent_b[0].id, other);
    }

    fn config_schedule(
        id: &str,
        cron: &str,
        next_run_at: i64,
        enabled: bool,
    ) -> ConfigScheduleSync {
        ConfigScheduleSync {
            id: id.to_string(),
            entity_id: Some("entity-1".to_string()),
            cron_expr: Some(cron.to_string()),
            spec_json: None,
            next_run_at,
            event_type: "timer".to_string(),
            payload_json: r#"{"reason":"test"}"#.to_string(),
            enabled,
        }
    }

    fn schedule_by_id<'a>(schedules: &'a [ScheduleRecord], id: &str) -> &'a ScheduleRecord {
        schedules
            .iter()
            .find(|schedule| schedule.id == id)
            .expect("schedule exists")
    }

    #[tokio::test]
    async fn sync_config_schedules_inserts_idempotently_and_preserves_next_run_at() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let pulse = config_schedule("cfg:agent-a:pulse", "*/5 * * * *", now + 5_000, true);
        let digest = config_schedule("cfg:agent-a:digest", "0 * * * * *", now + 60_000, true);
        assert_eq!(
            handle
                .sync_config_schedules(
                    "agent-a".to_string(),
                    vec![pulse.clone(), digest.clone()],
                    now,
                )
                .await
                .expect("first sync"),
            2
        );

        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list schedules");
        assert_eq!(schedules.len(), 2);
        assert_eq!(
            schedule_by_id(&schedules, &pulse.id).next_run_at,
            now + 5_000
        );
        assert_eq!(
            schedule_by_id(&schedules, &digest.id).next_run_at,
            now + 60_000
        );
        assert!(schedules
            .iter()
            .all(|schedule| schedule.wakeup_depth == 0 && schedule.created_by_run.is_none()));

        let pulse_later = config_schedule("cfg:agent-a:pulse", "*/5 * * * *", now + 900_000, true);
        let digest_later =
            config_schedule("cfg:agent-a:digest", "0 * * * * *", now + 900_000, true);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![pulse_later, digest_later], now)
            .await
            .expect("idempotent sync");

        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("re-list schedules");
        assert_eq!(
            schedule_by_id(&schedules, &pulse.id).next_run_at,
            now + 5_000
        );
        assert_eq!(
            schedule_by_id(&schedules, &digest.id).next_run_at,
            now + 60_000
        );
    }

    #[tokio::test]
    async fn sync_config_schedules_updates_changed_cron_and_reenables() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let pulse = config_schedule("cfg:agent-a:pulse", "*/5 * * * *", now + 5_000, true);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![pulse], now)
            .await
            .expect("initial sync");

        let changed = config_schedule("cfg:agent-a:pulse", "0 * * * * *", now + 60_000, true);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![changed.clone()], now)
            .await
            .expect("cron change sync");
        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list after cron change");
        let stored = schedule_by_id(&schedules, &changed.id);
        assert_eq!(stored.cron_expr.as_deref(), Some("0 * * * * *"));
        assert_eq!(stored.next_run_at, now + 60_000);

        let disabled = config_schedule("cfg:agent-a:pulse", "0 * * * * *", now + 120_000, false);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![disabled], now)
            .await
            .expect("disable sync");
        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list after disable");
        let stored = schedule_by_id(&schedules, "cfg:agent-a:pulse");
        assert!(!stored.enabled);
        assert_eq!(stored.next_run_at, now + 120_000);

        let enabled = config_schedule("cfg:agent-a:pulse", "0 * * * * *", now + 180_000, true);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![enabled], now)
            .await
            .expect("re-enable sync");
        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list after re-enable");
        let stored = schedule_by_id(&schedules, "cfg:agent-a:pulse");
        assert!(stored.enabled);
        assert_eq!(stored.next_run_at, now + 180_000);
    }

    #[tokio::test]
    async fn sync_config_schedules_disables_removed_without_touching_agent_schedules() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let agent_schedule = handle
            .add_schedule(new_schedule("agent-a", None, now + 7_000))
            .await
            .expect("agent schedule");
        handle
            .add_schedule(new_schedule("agent-b", None, now + 8_000))
            .await
            .expect("other agent schedule");

        let pulse_a = config_schedule("cfg:agent-a:pulse", "* * * * *", now + 5_000, true);
        let pulse_b = config_schedule("cfg:agent-b:pulse", "* * * * *", now + 6_000, true);
        handle
            .sync_config_schedules("agent-a".to_string(), vec![pulse_a.clone()], now)
            .await
            .expect("sync agent-a");
        handle
            .sync_config_schedules("agent-b".to_string(), vec![pulse_b.clone()], now)
            .await
            .expect("sync agent-b");

        assert_eq!(
            handle
                .sync_config_schedules("agent-a".to_string(), Vec::new(), now)
                .await
                .expect("remove agent-a config"),
            0
        );

        let agent_a = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list agent-a");
        assert!(!schedule_by_id(&agent_a, &pulse_a.id).enabled);
        assert!(schedule_by_id(&agent_a, &agent_schedule).enabled);

        let agent_b = handle
            .list_schedules(Some("agent-b".to_string()), false)
            .await
            .expect("list agent-b");
        assert!(schedule_by_id(&agent_b, &pulse_b.id).enabled);

        let active = HashSet::from(["agent-a".to_string()]);
        assert_eq!(
            handle
                .disable_orphan_config_schedules(active)
                .await
                .expect("disable orphan agent-b"),
            1
        );
        let agent_b_after = handle
            .list_schedules(Some("agent-b".to_string()), false)
            .await
            .expect("list agent-b after orphan disable");
        assert!(!schedule_by_id(&agent_b_after, &pulse_b.id).enabled);
        let agent_a_after = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list agent-a after orphan disable");
        assert!(schedule_by_id(&agent_a_after, &agent_schedule).enabled);
    }

    fn new_thread(agent_id: &str, title: &str, priority: ThreadPriority, now_ms: i64) -> NewThread {
        NewThread {
            agent_id: agent_id.to_string(),
            title: title.to_string(),
            priority,
            entity_id: Some("entity-1".to_string()),
            next_step: Some("first step".to_string()),
            notes: Some("notes".to_string()),
            now_ms,
        }
    }

    #[tokio::test]
    async fn threads_round_trip_updates_and_closes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let normal = handle
            .add_thread(new_thread(
                "agent-a",
                "normal goal",
                ThreadPriority::Normal,
                1_000,
            ))
            .await
            .expect("normal thread");
        let high = handle
            .add_thread(new_thread(
                "agent-a",
                "high goal",
                ThreadPriority::High,
                2_000,
            ))
            .await
            .expect("high thread");
        handle
            .add_thread(new_thread(
                "agent-b",
                "other goal",
                ThreadPriority::High,
                3_000,
            ))
            .await
            .expect("other thread");

        assert!(normal.starts_with("thr_"));
        assert!(high.starts_with("thr_"));

        let threads = handle
            .list_threads(Some("agent-a".to_string()), None, 10)
            .await
            .expect("list threads");
        let ids: Vec<&str> = threads.iter().map(|thread| thread.id.as_str()).collect();
        assert_eq!(ids, vec![high.as_str(), normal.as_str()]);
        assert_eq!(threads[0].status, ThreadStatus::Open);
        assert_eq!(threads[0].priority, ThreadPriority::High);

        assert!(handle
            .update_thread(ThreadUpdate {
                agent_id: "agent-a".to_string(),
                id: high.clone(),
                title: Some("renamed goal".to_string()),
                status: Some(ThreadStatus::Waiting),
                priority: Some(ThreadPriority::Low),
                entity_id: Some(String::new()),
                next_step: Some("waiting on review".to_string()),
                notes: Some(String::new()),
                now_ms: 4_000,
            })
            .await
            .expect("update thread"));

        let updated = handle
            .get_thread("agent-a".to_string(), high.clone())
            .await
            .expect("get thread")
            .expect("thread exists");
        assert_eq!(updated.title, "renamed goal");
        assert_eq!(updated.status, ThreadStatus::Waiting);
        assert_eq!(updated.priority, ThreadPriority::Low);
        assert_eq!(updated.entity_id, None);
        assert_eq!(updated.next_step.as_deref(), Some("waiting on review"));
        assert_eq!(updated.notes, None);
        assert_eq!(updated.updated_at, 4_000);

        assert!(handle
            .close_thread("agent-a".to_string(), high.clone(), 5_000)
            .await
            .expect("close thread"));
        assert!(!handle
            .close_thread("agent-a".to_string(), high.clone(), 5_000)
            .await
            .expect("close again"));
        assert!(!handle
            .close_thread("agent-b".to_string(), normal.clone(), 5_000)
            .await
            .expect("close with wrong agent"));

        let done = handle
            .list_threads(Some("agent-a".to_string()), Some(ThreadStatus::Done), 10)
            .await
            .expect("list done");
        assert_eq!(done.len(), 1);
        assert_eq!(done[0].id, high);

        let limited = handle
            .list_threads(Some("agent-a".to_string()), None, 1)
            .await
            .expect("list limited");
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, normal);

        assert!(matches!(
            handle
                .update_thread(ThreadUpdate {
                    agent_id: "agent-a".to_string(),
                    id: normal,
                    title: Some("   ".to_string()),
                    status: None,
                    priority: None,
                    entity_id: None,
                    next_step: None,
                    notes: None,
                    now_ms: 6_000,
                })
                .await,
            Err(DbError::InvalidData(_))
        ));
    }

    fn new_watcher(agent_id: &str, cmd: &str, next_check_at: i64) -> NewWatcher {
        NewWatcher {
            id: None,
            agent_id: agent_id.to_string(),
            cmd: cmd.to_string(),
            interval_secs: 300,
            mode: WatcherMode::OnChange,
            event_type: "watcher_signal".to_string(),
            entity_id: Some("entity-1".to_string()),
            reason: Some("health".to_string()),
            active_hours: Some("09:00-18:00".to_string()),
            emit_initial: false,
            next_check_at,
        }
    }

    fn config_watcher(id: &str, cmd: &str, next_check_at: i64) -> ConfigWatcherSync {
        ConfigWatcherSync {
            id: id.to_string(),
            cmd: cmd.to_string(),
            interval_secs: 300,
            mode: WatcherMode::OnChange,
            event_type: "watcher_signal".to_string(),
            entity_id: Some("entity-1".to_string()),
            reason: Some("health".to_string()),
            active_hours: Some("09:00-18:00".to_string()),
            emit_initial: true,
            next_check_at,
            enabled: true,
        }
    }

    #[tokio::test]
    async fn watchers_claim_record_remove_and_protect_config_entries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let agent_watcher = handle
            .add_watcher(new_watcher("agent-a", "check-leads", now - 1))
            .await
            .expect("agent watcher");
        let config_id = "cfg:agent-a:pipeline".to_string();
        handle
            .sync_config_watchers(
                "agent-a".to_string(),
                vec![config_watcher(&config_id, "check-pipeline", now + 300_000)],
            )
            .await
            .expect("config watcher");

        assert!(agent_watcher.starts_with("wat_"));

        let claimed = handle
            .claim_due_watchers(now, 10)
            .await
            .expect("claim due watchers");
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, agent_watcher);
        assert_eq!(claimed[0].next_check_at, now + 300_000);

        assert!(handle
            .claim_due_watchers(now, 10)
            .await
            .expect("claim again")
            .is_empty());

        assert!(handle
            .record_watcher_check(WatcherCheck {
                id: agent_watcher.clone(),
                checked_at: now,
                next_check_at: now + 300_000,
                last_hash: Some("hash-2".to_string()),
                last_excerpt: Some("changed".to_string()),
            })
            .await
            .expect("record watcher check"));

        let stored = handle
            .list_watchers(Some("agent-a".to_string()), true)
            .await
            .expect("list watchers");
        assert_eq!(stored.len(), 2);
        let stored_agent = stored
            .iter()
            .find(|watcher| watcher.id == agent_watcher)
            .expect("agent watcher listed");
        assert_eq!(stored_agent.last_hash.as_deref(), Some("hash-2"));
        assert_eq!(stored_agent.last_excerpt.as_deref(), Some("changed"));
        assert_eq!(stored_agent.last_checked_at, Some(now));
        let stored_config = stored
            .iter()
            .find(|watcher| watcher.id == config_id)
            .expect("config watcher listed");
        assert!(stored_config.emit_initial);

        assert!(handle
            .remove_watcher("agent-a".to_string(), agent_watcher.clone())
            .await
            .expect("remove agent watcher"));
        assert!(!handle
            .remove_watcher("agent-a".to_string(), agent_watcher.clone())
            .await
            .expect("remove again"));
        assert!(!handle
            .remove_watcher("agent-a".to_string(), config_id.clone())
            .await
            .expect("config watcher is protected"));
        assert!(!handle
            .remove_watcher("agent-b".to_string(), config_id.clone())
            .await
            .expect("config watcher belongs to agent-a"));

        handle
            .sync_config_watchers("agent-a".to_string(), Vec::new())
            .await
            .expect("remove config watcher");
        let stored = handle
            .list_watchers(Some("agent-a".to_string()), false)
            .await
            .expect("list all watchers");
        let stored_config = stored
            .iter()
            .find(|watcher| watcher.id == config_id)
            .expect("disabled config watcher listed");
        assert!(!stored_config.enabled);

        assert_eq!(
            handle
                .disable_orphan_config_watchers(HashSet::from(["agent-b".to_string()]))
                .await
                .expect("disable orphan watchers"),
            0
        );
    }

    #[tokio::test]
    async fn watchers_accept_explicit_ids_and_reject_config_prefixes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let mut watcher = new_watcher("agent-a", "check-leads", 1_000);
        watcher.id = Some("lead-flow".to_string());
        let id = handle
            .add_watcher(watcher)
            .await
            .expect("explicit watcher id");
        assert_eq!(id, "lead-flow");

        let mut reserved = new_watcher("agent-a", "check-leads", 1_000);
        reserved.id = Some("cfg:agent-a:pulse".to_string());
        assert!(matches!(
            handle.add_watcher(reserved).await,
            Err(DbError::InvalidData(_))
        ));
    }

    #[tokio::test]
    async fn sync_config_watchers_preserves_next_check_and_resets_changed_commands() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;
        let id = "cfg:agent-a:pipeline";

        handle
            .sync_config_watchers(
                "agent-a".to_string(),
                vec![config_watcher(id, "check-pipeline", now + 300_000)],
            )
            .await
            .expect("initial sync");

        handle
            .sync_config_watchers(
                "agent-a".to_string(),
                vec![config_watcher(id, "check-pipeline", now + 900_000)],
            )
            .await
            .expect("idempotent sync");
        let stored = handle
            .list_watchers(Some("agent-a".to_string()), false)
            .await
            .expect("list after idempotent sync");
        assert_eq!(stored[0].next_check_at, now + 300_000);

        handle
            .record_watcher_check(WatcherCheck {
                id: id.to_string(),
                checked_at: now,
                next_check_at: now + 300_000,
                last_hash: Some("hash-1".to_string()),
                last_excerpt: Some("first".to_string()),
            })
            .await
            .expect("record state");

        handle
            .sync_config_watchers(
                "agent-a".to_string(),
                vec![config_watcher(id, "check-new-pipeline", now + 600_000)],
            )
            .await
            .expect("changed command sync");
        let stored = handle
            .list_watchers(Some("agent-a".to_string()), false)
            .await
            .expect("list after command change");
        assert_eq!(stored[0].cmd, "check-new-pipeline");
        assert_eq!(stored[0].next_check_at, now + 600_000);
        assert_eq!(stored[0].last_hash, None);
        assert_eq!(stored[0].last_checked_at, None);

        let mut disabled = config_watcher(id, "check-new-pipeline", now + 1_200_000);
        disabled.enabled = false;
        handle
            .sync_config_watchers("agent-a".to_string(), vec![disabled])
            .await
            .expect("disable sync");
        let stored = handle
            .list_watchers(Some("agent-a".to_string()), false)
            .await
            .expect("list disabled");
        assert!(!stored[0].enabled);
        assert_eq!(stored[0].next_check_at, now + 1_200_000);
    }

    #[tokio::test]
    async fn fire_due_schedules_advances_spec_json_and_disables_invalid_specs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;
        let every = r#"{"kind":"every","min_secs":60,"max_secs":60,"timezone":"utc"}"#;

        let id = handle
            .add_schedule(NewSchedule {
                spec_json: Some(every.to_string()),
                ..new_schedule("agent-a", None, now - 1)
            })
            .await
            .expect("organic schedule");
        let invalid = handle
            .add_schedule(NewSchedule {
                spec_json: Some(r#"{"kind":"every","min_secs":0,"max_secs":0}"#.to_string()),
                ..new_schedule("agent-a", None, now - 1)
            })
            .await
            .expect("invalid organic schedule");

        assert_eq!(handle.fire_due_schedules(now).await.expect("fire"), 1);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("pending"),
            1
        );
        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list schedules");
        let stored = schedule_by_id(&schedules, &id);
        assert!(stored.enabled);
        assert_eq!(stored.spec_json.as_deref(), Some(every));
        assert_eq!(stored.next_run_at, now + 60_000);
        assert!(!schedule_by_id(&schedules, &invalid).enabled);
    }

    #[tokio::test]
    async fn fire_due_window_schedule_moves_to_the_next_day() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let monday = 1_797_238_800_000;
        let tuesday_start = 1_797_325_200_000;
        let tuesday_end = 1_797_334_200_000;
        let window = r#"{"kind":"window","start":"09:00","end":"11:30","timezone":"utc"}"#;

        let id = handle
            .add_schedule(NewSchedule {
                spec_json: Some(window.to_string()),
                ..new_schedule("agent-a", None, monday)
            })
            .await
            .expect("window schedule");

        assert_eq!(handle.fire_due_schedules(monday).await.expect("fire"), 1);
        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list schedules");
        let stored = schedule_by_id(&schedules, &id);
        assert!(stored.enabled);
        assert!(stored.next_run_at >= tuesday_start);
        assert!(stored.next_run_at <= tuesday_end);
    }

    #[tokio::test]
    async fn fire_due_one_shot_schedule_disables_and_does_not_duplicate() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_000_000;

        let id = handle
            .add_schedule(new_schedule("agent-a", None, now - 1))
            .await
            .expect("add one-shot");

        assert_eq!(handle.fire_due_schedules(now).await.expect("first fire"), 1);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("pending"),
            1
        );

        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list schedules");
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].id, id);
        assert!(!schedules[0].enabled);

        assert_eq!(
            handle.fire_due_schedules(now).await.expect("second fire"),
            0
        );
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("no duplicate"),
            1
        );
    }

    #[tokio::test]
    async fn fire_due_cron_schedule_advances_next_run() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 1_704_067_200_000;
        let five_minutes = 5 * 60 * 1_000;

        let id = handle
            .add_schedule(new_schedule("agent-a", Some("*/5 * * * *"), now))
            .await
            .expect("add cron");

        assert_eq!(handle.fire_due_schedules(now).await.expect("first fire"), 1);

        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), true)
            .await
            .expect("list schedules");
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].id, id);
        assert!(schedules[0].enabled);
        assert_eq!(schedules[0].next_run_at, now + five_minutes);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("pending"),
            1
        );

        assert_eq!(handle.fire_due_schedules(now).await.expect("none due"), 0);
        assert_eq!(
            handle
                .fire_due_schedules(now + five_minutes)
                .await
                .expect("second due"),
            1
        );

        let schedules = handle
            .list_schedules(Some("agent-a".to_string()), true)
            .await
            .expect("re-list schedules");
        assert_eq!(schedules[0].next_run_at, now + 2 * five_minutes);
        assert_eq!(
            handle
                .count_pending_events(Some("agent-a".to_string()))
                .await
                .expect("two events"),
            2
        );
    }

    async fn emit_event_id(handle: &DbHandle, agent_id: &str, dedup: &str) -> String {
        match handle
            .emit_event(new_event(agent_id, Some(dedup)))
            .await
            .expect("emit event")
        {
            EmitResult::Inserted { id } => id,
            EmitResult::Deduplicated => panic!("event '{dedup}' should not deduplicate"),
        }
    }

    fn standalone_run(agent_id: &str, stage: RunStage, status: RunStatus) -> NewStandaloneRun {
        NewStandaloneRun {
            agent_id: agent_id.to_string(),
            event_id: None,
            entity_id: Some("entity-1".to_string()),
            runner_name: "cheap".to_string(),
            stage,
            status,
            tokens_in: 0,
            tokens_cached: 0,
            tokens_out: 0,
            cost_usd: 0.0,
            summary: None,
            error_text: None,
            started_at: 0,
            finished_at: 0,
        }
    }

    #[tokio::test]
    async fn sum_agent_cost_since_filters_agent_and_window() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        for (agent_id, started_at, cost_usd) in [
            ("agent-a", 100, 0.5),
            ("agent-a", 200, 0.25),
            ("agent-b", 150, 1.0),
        ] {
            let mut run = standalone_run(agent_id, RunStage::Execute, RunStatus::Done);
            run.started_at = started_at;
            run.finished_at = started_at + 10;
            run.cost_usd = cost_usd;
            handle.record_standalone_run(run).await.expect("record run");
        }

        assert_eq!(
            handle
                .sum_agent_cost_since("agent-a".to_string(), 150)
                .await
                .expect("sum within window"),
            0.25
        );
        assert_eq!(
            handle
                .sum_agent_cost_since("agent-a".to_string(), 0)
                .await
                .expect("total sum"),
            0.75
        );
        assert_eq!(
            handle
                .sum_agent_cost_since("agent-c".to_string(), 0)
                .await
                .expect("agent without runs"),
            0.0
        );
    }

    #[tokio::test]
    async fn cost_report_groups_by_agent_and_stage_and_filters_the_window() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        for (agent_id, stage, started_at, tokens_in, tokens_cached, tokens_out, cost) in [
            ("agent-a", RunStage::Execute, 100, 10, 2, 3, 0.1),
            ("agent-a", RunStage::Execute, 200, 20, 4, 6, 0.2),
            ("agent-a", RunStage::Triage, 150, 5, 0, 1, 0.01),
            ("agent-b", RunStage::Hygiene, 300, 7, 1, 2, 0.03),
            ("agent-b", RunStage::Execute, 50, 99, 0, 99, 9.0),
        ] {
            let mut run = standalone_run(agent_id, stage, RunStatus::Done);
            run.started_at = started_at;
            run.finished_at = started_at + 10;
            run.tokens_in = tokens_in;
            run.tokens_cached = tokens_cached;
            run.tokens_out = tokens_out;
            run.cost_usd = cost;
            handle.record_standalone_run(run).await.expect("record run");
        }

        let report = handle.cost_report(100, None).await.expect("report");
        assert_eq!(
            report.len(),
            3,
            "run outside the window is excluded: {report:?}"
        );
        assert_eq!(report[0].agent_id, "agent-a");
        assert_eq!(report[0].stage, RunStage::Execute);
        assert_eq!(report[0].run_count, 2);
        assert_eq!(report[0].tokens_in, 30);
        assert_eq!(report[0].tokens_cached, 6);
        assert_eq!(report[0].tokens_out, 9);
        assert!(
            (report[0].cost_usd - 0.3).abs() < 1e-9,
            "aggregated cost: {}",
            report[0].cost_usd
        );
        assert_eq!(report[1].stage, RunStage::Triage);
        assert_eq!(report[1].run_count, 1);
        assert_eq!(report[2].agent_id, "agent-b");
        assert_eq!(report[2].stage, RunStage::Hygiene);

        let filtered = handle
            .cost_report(0, Some("agent-a".to_string()))
            .await
            .expect("filtered report");
        assert_eq!(filtered.len(), 2);
        assert!(filtered.iter().all(|row| row.agent_id == "agent-a"));

        assert!(handle
            .cost_report(0, Some("agent-c".to_string()))
            .await
            .expect("agent without runs")
            .is_empty());
    }

    #[tokio::test]
    async fn last_entity_run_started_at_filters_entity_stage_and_current_run() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let mut first = standalone_run("agent-a", RunStage::Execute, RunStatus::Done);
        first.entity_id = Some("lead:1".to_string());
        first.started_at = 100;
        first.finished_at = 110;
        let first_id = handle
            .record_standalone_run(first)
            .await
            .expect("first run");

        let mut second = standalone_run("agent-a", RunStage::Execute, RunStatus::Done);
        second.entity_id = Some("lead:1".to_string());
        second.started_at = 300;
        second.finished_at = 310;
        let second_id = handle
            .record_standalone_run(second)
            .await
            .expect("second run");

        let mut triage = standalone_run("agent-a", RunStage::Triage, RunStatus::Done);
        triage.entity_id = Some("lead:1".to_string());
        triage.started_at = 400;
        triage.finished_at = 410;
        handle
            .record_standalone_run(triage)
            .await
            .expect("triage run");

        let mut other_entity = standalone_run("agent-a", RunStage::Execute, RunStatus::Done);
        other_entity.entity_id = Some("lead:2".to_string());
        other_entity.started_at = 500;
        other_entity.finished_at = 510;
        handle
            .record_standalone_run(other_entity)
            .await
            .expect("run from another entity");

        let mut global = standalone_run("agent-a", RunStage::Execute, RunStatus::Done);
        global.entity_id = None;
        global.started_at = 600;
        global.finished_at = 610;
        handle
            .record_standalone_run(global)
            .await
            .expect("global run");

        assert_eq!(
            handle
                .last_entity_run_started_at("agent-a".to_string(), Some("lead:1".to_string()), None)
                .await
                .expect("last run for the entity"),
            Some(300)
        );
        assert_eq!(
            handle
                .last_entity_run_started_at(
                    "agent-a".to_string(),
                    Some("lead:1".to_string()),
                    Some(second_id.clone()),
                )
                .await
                .expect("excluding the current run"),
            Some(100)
        );
        assert_eq!(
            handle
                .last_entity_run_started_at("agent-a".to_string(), None, None)
                .await
                .expect("global run"),
            Some(600)
        );
        assert_eq!(
            handle
                .last_entity_run_started_at("agent-b".to_string(), Some("lead:1".to_string()), None)
                .await
                .expect("agent without history"),
            None
        );
        assert_ne!(first_id, second_id);
    }

    #[tokio::test]
    async fn defer_event_requires_the_current_holder_and_requeues_the_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = 10_000;

        handle
            .emit_event(new_event("agent-a", Some("defer-me")))
            .await
            .expect("emit event");

        let claimed = handle
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim")
            .expect("event available");

        let completion = RunCompletion {
            status: RunStatus::Waiting,
            event_status: EventStatus::Done,
            tokens_in: 12,
            tokens_cached: 3,
            tokens_out: 4,
            cost_usd: 0.002,
            summary: Some("deferred for 5s".to_string()),
            error_text: None,
            finished_at: now + 500,
        };

        let stale = handle
            .defer_event(
                "run_from_another_owner".to_string(),
                claimed.event.id.clone(),
                claimed.lock_key.clone(),
                now + 5_000,
                completion.clone(),
            )
            .await;
        assert!(matches!(stale, Err(DbError::LeaseLost { .. })));

        let event = handle
            .get_event(claimed.event.id.clone())
            .await
            .expect("fetch event")
            .expect("event exists");
        assert_eq!(
            event.status,
            EventStatus::Processing,
            "a stale owner must not return the event to the queue"
        );
        let runs = handle.list_runs(None, 10).await.expect("list runs");
        assert_eq!(runs[0].status, RunStatus::Running);

        handle
            .defer_event(
                claimed.run_id.clone(),
                claimed.event.id.clone(),
                claimed.lock_key.clone(),
                now + 5_000,
                completion,
            )
            .await
            .expect("defer with the current owner");

        let event = handle
            .get_event(claimed.event.id.clone())
            .await
            .expect("re-fetch event")
            .expect("event exists");
        assert_eq!(event.status, EventStatus::Pending);
        assert_eq!(event.available_at, now + 5_000);

        let runs = handle.list_runs(None, 10).await.expect("re-list runs");
        let deferred = runs
            .iter()
            .find(|run| run.id == claimed.run_id)
            .expect("deferred run exists");
        assert_eq!(deferred.status, RunStatus::Waiting);
        assert_eq!(
            deferred.stage,
            RunStage::Triage,
            "a deferred run did not execute the CLI and must not count toward the entity cooldown"
        );
        assert_eq!(deferred.tokens_in, 12);
        assert_eq!(deferred.tokens_cached, 3);
        assert_eq!(deferred.tokens_out, 4);
        assert_eq!(deferred.cost_usd, 0.002);
        assert_eq!(deferred.summary.as_deref(), Some("deferred for 5s"));
        assert_eq!(deferred.finished_at, Some(now + 500));

        assert!(claim_at(&handle, now + 4_999, &[]).await.is_none());
        let reclaimed = claim_at(&handle, now + 5_000, &[])
            .await
            .expect("event becomes claimable again");
        assert_ne!(reclaimed.run_id, claimed.run_id);
        assert_eq!(reclaimed.lock_key, claimed.lock_key);
    }

    #[tokio::test]
    async fn standalone_runs_record_triage_and_hygiene_executions() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let event_id = emit_event_id(&handle, "agent-a", "standalone").await;

        let mut triage = standalone_run("agent-a", RunStage::Triage, RunStatus::Done);
        triage.event_id = Some(event_id.clone());
        triage.runner_name = "cheap".to_string();
        triage.tokens_in = 100;
        triage.tokens_cached = 20;
        triage.tokens_out = 10;
        triage.cost_usd = 0.000_28;
        triage.summary = Some(r#"{"decision":"defer"}"#.to_string());
        triage.started_at = 1_000;
        triage.finished_at = 1_500;
        let triage_id = handle
            .record_standalone_run(triage)
            .await
            .expect("record triage");

        let mut hygiene = standalone_run("agent-a", RunStage::Hygiene, RunStatus::Failed);
        hygiene.runner_name = "cheap-hygiene".to_string();
        hygiene.summary = Some("consolidated memories".to_string());
        hygiene.error_text = Some("timeout".to_string());
        hygiene.started_at = 2_000;
        hygiene.finished_at = 2_500;
        let hygiene_id = handle
            .record_standalone_run(hygiene)
            .await
            .expect("record hygiene");

        assert!(triage_id.starts_with("run_"));
        assert!(hygiene_id.starts_with("run_"));
        assert_ne!(triage_id, hygiene_id);

        let runs = handle
            .list_runs(Some("agent-a".to_string()), 10)
            .await
            .expect("list runs");
        assert_eq!(runs.len(), 2);

        let stored_hygiene = runs
            .iter()
            .find(|run| run.id == hygiene_id)
            .expect("hygiene run");
        assert_eq!(stored_hygiene.stage, RunStage::Hygiene);
        assert_eq!(stored_hygiene.status, RunStatus::Failed);
        assert_eq!(stored_hygiene.runner_name, "cheap-hygiene");
        assert_eq!(stored_hygiene.error_text.as_deref(), Some("timeout"));
        assert_eq!(stored_hygiene.event_id, None);
        assert_eq!(stored_hygiene.finished_at, Some(2_500));

        let stored_triage = runs
            .iter()
            .find(|run| run.id == triage_id)
            .expect("triage run");
        assert_eq!(stored_triage.stage, RunStage::Triage);
        assert_eq!(stored_triage.status, RunStatus::Done);
        assert_eq!(stored_triage.event_id.as_deref(), Some(event_id.as_str()));
        assert_eq!(stored_triage.tokens_in, 100);
        assert_eq!(stored_triage.tokens_cached, 20);
        assert_eq!(stored_triage.tokens_out, 10);
        assert_eq!(stored_triage.cost_usd, 0.000_28);
        assert_eq!(
            stored_triage.summary.as_deref(),
            Some(r#"{"decision":"defer"}"#)
        );
    }

    #[tokio::test]
    async fn count_event_failed_runs_counts_only_execute_failures_of_the_event() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let event_a = emit_event_id(&handle, "agent-a", "failures-a").await;
        let event_b = emit_event_id(&handle, "agent-a", "failures-b").await;

        for (event_id, stage, status) in [
            (Some(event_a.as_str()), RunStage::Execute, RunStatus::Failed),
            (
                Some(event_a.as_str()),
                RunStage::Execute,
                RunStatus::Timeout,
            ),
            (Some(event_a.as_str()), RunStage::Execute, RunStatus::Done),
            (Some(event_a.as_str()), RunStage::Triage, RunStatus::Failed),
            (Some(event_b.as_str()), RunStage::Execute, RunStatus::Failed),
            (None, RunStage::Execute, RunStatus::Failed),
        ] {
            let mut run = standalone_run("agent-a", stage, status);
            run.event_id = event_id.map(ToString::to_string);
            run.started_at = 100;
            run.finished_at = 200;
            handle.record_standalone_run(run).await.expect("record run");
        }

        assert_eq!(
            handle
                .count_event_failed_runs(event_a.clone())
                .await
                .expect("failures for event a"),
            2
        );
        assert_eq!(
            handle
                .count_event_failed_runs(event_b)
                .await
                .expect("failures for event b"),
            1
        );
        assert_eq!(
            handle
                .count_event_failed_runs("evt_inexistente".to_string())
                .await
                .expect("unknown event"),
            0
        );
    }

    #[tokio::test]
    async fn recent_memories_across_entities_respect_agent_window_and_archive() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = now_epoch_ms();

        let first = handle
            .put_memory(memory("agent-a", Some("entity-1"), "first"))
            .await
            .expect("first memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let second = handle
            .put_memory(memory("agent-a", Some("entity-2"), "second"))
            .await
            .expect("second memory");
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let archived = handle
            .put_memory(memory("agent-a", None, "archived"))
            .await
            .expect("memory to archive");
        let old = handle
            .put_memory(memory("agent-a", Some("entity-1"), "old"))
            .await
            .expect("old memory");
        handle
            .put_memory(memory("agent-b", Some("entity-1"), "from another agent"))
            .await
            .expect("memory from another agent");

        assert_eq!(
            handle
                .archive_memories_by_ids("agent-a".to_string(), vec![archived], now)
                .await
                .expect("archive memory"),
            1
        );

        let connection = Connection::open(&path).expect("open sqlite directly");
        connection
            .execute(
                "UPDATE memories SET updated_at = ?2 WHERE id = ?1",
                params![old, now - 600_000],
            )
            .expect("age memory");
        drop(connection);

        let recent = handle
            .list_recent_memories_all_entities("agent-a".to_string(), now - 300_000, 10)
            .await
            .expect("recent memories");
        let ids: Vec<&str> = recent.iter().map(|memory| memory.id.as_str()).collect();
        assert_eq!(ids, vec![second.as_str(), first.as_str()]);

        let limited = handle
            .list_recent_memories_all_entities("agent-a".to_string(), now - 300_000, 1)
            .await
            .expect("limit one");
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, second);
    }

    #[tokio::test]
    async fn archive_expired_memories_only_touches_due_ttls() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let now = now_epoch_ms();

        let mut expired = memory("agent-a", None, "expired");
        expired.expires_at = Some(now - 1);
        let expired_id = handle.put_memory(expired).await.expect("expired memory");

        let mut due_now = memory("agent-a", None, "expires now");
        due_now.expires_at = Some(now);
        let due_now_id = handle
            .put_memory(due_now)
            .await
            .expect("memory at the limit");

        let mut future = memory("agent-a", None, "future");
        future.expires_at = Some(now + 60_000);
        let _future_id = handle.put_memory(future).await.expect("future memory");

        let _without_ttl = handle
            .put_memory(memory("agent-a", None, "without ttl"))
            .await
            .expect("memory without ttl");

        assert_eq!(
            handle
                .archive_expired_memories(now)
                .await
                .expect("archive expired"),
            2
        );
        assert_eq!(
            handle
                .archive_expired_memories(now)
                .await
                .expect("second pass"),
            0
        );

        let connection = Connection::open(&path).expect("open sqlite directly");
        let archived: Vec<(String, i64)> = {
            let mut statement = connection
                .prepare("SELECT id, archived FROM memories ORDER BY id")
                .expect("prepare query");
            let rows = statement
                .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
                .expect("query memories");
            rows.collect::<Result<Vec<_>, _>>().expect("rows")
        };
        drop(connection);

        for (id, flag) in archived {
            let expected = if id == expired_id || id == due_now_id {
                1
            } else {
                0
            };
            assert_eq!(flag, expected, "memory {id}");
        }
    }

    #[tokio::test]
    async fn archive_memories_by_ids_is_scoped_to_the_agent() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let now = now_epoch_ms();

        let first = handle
            .put_memory(memory("agent-a", None, "first"))
            .await
            .expect("first memory");
        let second = handle
            .put_memory(memory("agent-a", None, "second"))
            .await
            .expect("second memory");
        let foreign = handle
            .put_memory(memory("agent-b", None, "from another agent"))
            .await
            .expect("memory from another agent");

        assert_eq!(
            handle
                .archive_memories_by_ids(
                    "agent-a".to_string(),
                    vec![
                        first.clone(),
                        foreign.clone(),
                        "mem_inexistente".to_string()
                    ],
                    now,
                )
                .await
                .expect("archive ids"),
            1
        );
        assert_eq!(
            handle
                .archive_memories_by_ids("agent-a".to_string(), vec![first.clone()], now)
                .await
                .expect("second pass"),
            0
        );
        assert_eq!(
            handle
                .archive_memories_by_ids("agent-a".to_string(), Vec::new(), now)
                .await
                .expect("empty list"),
            0
        );

        let visible_agent_a = handle
            .recent_memories("agent-a".to_string(), None, 10, now)
            .await
            .expect("memories visible to agent-a");
        let ids: Vec<&str> = visible_agent_a
            .iter()
            .map(|memory| memory.id.as_str())
            .collect();
        assert_eq!(ids, vec![second.as_str()]);

        let visible_agent_b = handle
            .recent_memories("agent-b".to_string(), None, 10, now)
            .await
            .expect("memories visible to agent-b");
        assert_eq!(visible_agent_b.len(), 1);
        assert_eq!(visible_agent_b[0].id, foreign);
    }
}
