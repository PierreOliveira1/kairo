//! SQLite writer actor: a dedicated thread owns the `Connection` and receives
//! commands over an `mpsc` channel.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::path::Path;
use std::str::FromStr;
use std::thread;

use kairo_core::{
    new_approval_id, new_audit_id, new_event_id, new_memory_id, new_run_id, new_schedule_id,
    next_cron_epoch_ms, now_epoch_ms, AgentMode, ApprovalRecord, ApprovalStatus, EventRecord,
    EventStatus, MemoryKind, MemoryRecord, NewEvent, RiskLevel, RunCompletion, RunRecord, RunStage,
    RunStatus, ScheduleRecord, ToolDecision,
};
use rusqlite::types::{FromSql, FromSqlError, FromSqlResult, Value as SqlValue, ValueRef};
use rusqlite::{params, Connection, OptionalExtension, Row, Transaction, TransactionBehavior};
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

const SCHEDULE_COLUMNS: &str = "id, agent_id, entity_id, cron_expr, next_run_at, event_type, \
                                payload_json, wakeup_depth, enabled, created_by_run";

const APPROVAL_COLUMNS: &str = "id, agent_id, run_id, tool_name, argv_json, payload_hash, summary, \
                                risk_level, status, result_json, expires_at, created_at, decided_at";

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
    pub cron_expr: String,
    pub next_run_at: i64,
    pub event_type: String,
    pub payload_json: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewToolAudit {
    pub agent_id: String,
    pub run_id: Option<String>,
    pub tool_name: String,
    pub argv_json: String,
    pub decision: ToolDecision,
    pub exit_code: Option<i32>,
    pub duration_ms: i64,
    pub rule_cmd: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewApproval {
    pub agent_id: String,
    pub run_id: Option<String>,
    pub tool_name: String,
    pub argv_json: String,
    pub payload_hash: String,
    pub summary: String,
    pub risk_level: RiskLevel,
    pub expires_at: Option<i64>,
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
    ) -> Result<Option<(ClaimedEvent, bool)>, DbError> {
        self.request(|reply| DbCommand::ClaimSessionEvent {
            agent_id,
            now_ms,
            lease_ms,
            require_triaged,
            runner_name,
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

    /// Ends the run in `waiting`, releases the lock, and returns the event to the queue.
    ///
    /// The deferred run moves to `stage = triage`: no CLI runner executed, so it
    /// does not count toward the per-entity cooldown or retry limit. The
    /// `completion.event_status` is ignored: the event always returns as
    /// `pending` with the new `available_at`.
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

    /// Aggregates runs by agent and stage since `since_ms`.
    ///
    /// `agent_id` optionally filters a single agent. Rows are ordered by agent
    /// and stage for a deterministic table.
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
        self.request(|reply| DbCommand::FireDueSchedules { now_ms, reply })
            .await
    }

    pub async fn record_tool_audit(&self, audit: NewToolAudit) -> Result<String, DbError> {
        self.request(|reply| DbCommand::RecordToolAudit { audit, reply })
            .await
    }

    pub async fn cancel_tool_audit_reservation(
        &self,
        id: String,
        decision: ToolDecision,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::CancelToolAuditReservation {
            id,
            decision,
            reply,
        })
        .await
    }

    pub async fn create_approval(&self, approval: NewApproval) -> Result<String, DbError> {
        self.request(|reply| DbCommand::CreateApproval { approval, reply })
            .await
    }

    pub async fn get_approval(&self, id: String) -> Result<Option<ApprovalRecord>, DbError> {
        self.request(|reply| DbCommand::GetApproval { id, reply })
            .await
    }

    pub async fn list_approvals(
        &self,
        agent_id: Option<String>,
        status: Option<ApprovalStatus>,
        limit: usize,
    ) -> Result<Vec<ApprovalRecord>, DbError> {
        self.request(|reply| DbCommand::ListApprovals {
            agent_id,
            status,
            limit,
            reply,
        })
        .await
    }

    pub async fn claim_approval_for_execution(
        &self,
        id: String,
        now_ms: i64,
    ) -> Result<ApprovalRecord, DbError> {
        self.request(|reply| DbCommand::ClaimApprovalForExecution { id, now_ms, reply })
            .await
    }

    pub async fn mark_approval_executed(
        &self,
        id: String,
        result_json: String,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::MarkApprovalExecuted {
            id,
            result_json,
            reply,
        })
        .await
    }

    pub async fn reject_approval(
        &self,
        id: String,
        reason: String,
        now_ms: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::RejectApproval {
            id,
            reason,
            now_ms,
            reply,
        })
        .await
    }

    pub async fn mark_approval_rejected_from_approved(
        &self,
        id: String,
        reason: String,
        now_ms: i64,
    ) -> Result<bool, DbError> {
        self.request(|reply| DbCommand::MarkApprovalRejectedFromApproved {
            id,
            reason,
            now_ms,
            reply,
        })
        .await
    }

    /// Atomically reserves an `allow` call for a rule with a rate limit.
    ///
    /// Counts existing reservations for the same rule within the window and, if
    /// the quota was not reached, inserts the audit row with a null `exit_code`.
    /// Returns `Ok(None)` when the limit was reached.
    pub async fn reserve_tool_call(
        &self,
        audit: NewToolAudit,
        rule_cmd: String,
        max_calls: u64,
        since_ms: i64,
    ) -> Result<Option<String>, DbError> {
        self.request(|reply| DbCommand::ReserveToolCall {
            audit,
            rule_cmd,
            max_calls,
            since_ms,
            reply,
        })
        .await
    }

    pub async fn finish_tool_audit(
        &self,
        id: String,
        exit_code: Option<i32>,
        duration_ms: i64,
    ) -> Result<(), DbError> {
        self.request(|reply| DbCommand::FinishToolAudit {
            id,
            exit_code,
            duration_ms,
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
        reply: oneshot::Sender<Result<Option<(ClaimedEvent, bool)>, DbError>>,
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
        reply: oneshot::Sender<Result<usize, DbError>>,
    },
    RecordToolAudit {
        audit: NewToolAudit,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    CancelToolAuditReservation {
        id: String,
        decision: ToolDecision,
        reply: oneshot::Sender<Result<(), DbError>>,
    },
    CreateApproval {
        approval: NewApproval,
        reply: oneshot::Sender<Result<String, DbError>>,
    },
    GetApproval {
        id: String,
        reply: oneshot::Sender<Result<Option<ApprovalRecord>, DbError>>,
    },
    ListApprovals {
        agent_id: Option<String>,
        status: Option<ApprovalStatus>,
        limit: usize,
        reply: oneshot::Sender<Result<Vec<ApprovalRecord>, DbError>>,
    },
    ClaimApprovalForExecution {
        id: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<ApprovalRecord, DbError>>,
    },
    MarkApprovalExecuted {
        id: String,
        result_json: String,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    RejectApproval {
        id: String,
        reason: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    MarkApprovalRejectedFromApproved {
        id: String,
        reason: String,
        now_ms: i64,
        reply: oneshot::Sender<Result<bool, DbError>>,
    },
    ReserveToolCall {
        audit: NewToolAudit,
        rule_cmd: String,
        max_calls: u64,
        since_ms: i64,
        reply: oneshot::Sender<Result<Option<String>, DbError>>,
    },
    FinishToolAudit {
        id: String,
        exit_code: Option<i32>,
        duration_ms: i64,
        reply: oneshot::Sender<Result<(), DbError>>,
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
                reply,
            } => {
                let result = claim_session_event_sync(
                    &mut connection,
                    &agent_id,
                    now_ms,
                    lease_ms,
                    require_triaged,
                    &runner_name,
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
            DbCommand::FireDueSchedules { now_ms, reply } => {
                let result = fire_due_schedules_sync(&mut connection, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::RecordToolAudit { audit, reply } => {
                let _ = reply.send(record_tool_audit_sync(&connection, &audit));
            }
            DbCommand::CancelToolAuditReservation {
                id,
                decision,
                reply,
            } => {
                let result = cancel_tool_audit_reservation_sync(&connection, &id, decision);
                let _ = reply.send(result);
            }
            DbCommand::CreateApproval { approval, reply } => {
                let _ = reply.send(create_approval_sync(&connection, &approval));
            }
            DbCommand::GetApproval { id, reply } => {
                let result = get_approval_sync(&connection, &id);
                let _ = reply.send(result);
            }
            DbCommand::ListApprovals {
                agent_id,
                status,
                limit,
                reply,
            } => {
                let result = list_approvals_sync(&connection, agent_id.as_deref(), status, limit);
                let _ = reply.send(result);
            }
            DbCommand::ClaimApprovalForExecution { id, now_ms, reply } => {
                let result = claim_approval_for_execution_sync(&mut connection, &id, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::MarkApprovalExecuted {
                id,
                result_json,
                reply,
            } => {
                let result = mark_approval_executed_sync(&connection, &id, &result_json);
                let _ = reply.send(result);
            }
            DbCommand::RejectApproval {
                id,
                reason,
                now_ms,
                reply,
            } => {
                let result = reject_approval_sync(&mut connection, &id, &reason, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::MarkApprovalRejectedFromApproved {
                id,
                reason,
                now_ms,
                reply,
            } => {
                let result =
                    mark_approval_rejected_from_approved_sync(&connection, &id, &reason, now_ms);
                let _ = reply.send(result);
            }
            DbCommand::ReserveToolCall {
                audit,
                rule_cmd,
                max_calls,
                since_ms,
                reply,
            } => {
                let result =
                    reserve_tool_call_sync(&mut connection, &audit, &rule_cmd, max_calls, since_ms);
                let _ = reply.send(result);
            }
            DbCommand::FinishToolAudit {
                id,
                exit_code,
                duration_ms,
                reply,
            } => {
                let result = finish_tool_audit_sync(&connection, &id, exit_code, duration_ms);
                let _ = reply.send(result);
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
        .unwrap_or_else(|| "unknown".to_string());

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
             SET status = ?2
             WHERE id = (SELECT event_id FROM runs WHERE id = ?1)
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
    Ok(Some((
        ClaimedEvent {
            event,
            run_id,
            lock_key,
        },
        was_triaged,
    )))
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
            "UPDATE events SET status = ?2 WHERE id = ?1 AND status = ?3",
            params![
                event_id,
                completion.event_status.as_str(),
                EventStatus::Processing.as_str(),
            ],
        )?;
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
         SET status = ?2, available_at = ?3
         WHERE id = ?1 AND status = ?4",
        params![
            event_id,
            EventStatus::Pending.as_str(),
            new_available_at,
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

fn add_schedule_sync(connection: &Connection, schedule: &NewSchedule) -> Result<String, DbError> {
    let id = new_schedule_id();
    connection.execute(
        "INSERT INTO schedules (
            id, agent_id, entity_id, cron_expr, next_run_at, event_type,
            payload_json, wakeup_depth, enabled, created_by_run
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, 1, ?9)",
        params![
            id,
            schedule.agent_id,
            schedule.entity_id,
            schedule.cron_expr,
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

        let existing: Option<(Option<String>, bool, i64)> = tx
            .query_row(
                "SELECT cron_expr, enabled, next_run_at FROM schedules WHERE id = ?1",
                params![schedule.id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .optional()?;

        let next_run_at = match &existing {
            Some((existing_cron, existing_enabled, existing_next_run_at))
                if existing_cron.as_deref() == Some(schedule.cron_expr.as_str())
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
                 SET entity_id = ?2, cron_expr = ?3, next_run_at = ?4, event_type = ?5,
                     payload_json = ?6, wakeup_depth = 0, enabled = ?7
                 WHERE id = ?1",
                params![
                    schedule.id,
                    schedule.entity_id,
                    schedule.cron_expr,
                    next_run_at,
                    schedule.event_type,
                    schedule.payload_json,
                    schedule.enabled,
                ],
            )?;
        } else {
            tx.execute(
                "INSERT INTO schedules (
                    id, agent_id, entity_id, cron_expr, next_run_at, event_type,
                    payload_json, wakeup_depth, enabled, created_by_run
                 ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, 0, ?8, NULL)",
                params![
                    schedule.id,
                    agent_id,
                    schedule.entity_id,
                    schedule.cron_expr,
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

fn fire_due_schedules_sync(connection: &mut Connection, now_ms: i64) -> Result<usize, DbError> {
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

        match schedule.cron_expr.as_deref() {
            Some(expr) => match next_cron_epoch_ms(expr, now_ms) {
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
            },
            None => {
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

fn sql_limit(limit: usize) -> Result<i64, DbError> {
    i64::try_from(limit).map_err(|_| DbError::InvalidData("limit exceeds i64::MAX".to_string()))
}

fn record_tool_audit_sync(
    connection: &Connection,
    audit: &NewToolAudit,
) -> Result<String, DbError> {
    let id = new_audit_id();
    let created_at = now_epoch_ms();
    connection.execute(
        "INSERT INTO tool_audit (
            id, agent_id, run_id, tool_name, argv_json, decision, exit_code,
            duration_ms, created_at, rule_cmd
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            id,
            audit.agent_id,
            audit.run_id,
            audit.tool_name,
            audit.argv_json,
            audit.decision.as_str(),
            audit.exit_code,
            audit.duration_ms,
            created_at,
            audit.rule_cmd,
        ],
    )?;
    Ok(id)
}

fn cancel_tool_audit_reservation_sync(
    connection: &Connection,
    id: &str,
    decision: ToolDecision,
) -> Result<(), DbError> {
    connection.execute(
        "UPDATE tool_audit SET decision = ?2 WHERE id = ?1",
        params![id, decision.as_str()],
    )?;
    Ok(())
}

fn reserve_tool_call_sync(
    connection: &mut Connection,
    audit: &NewToolAudit,
    rule_cmd: &str,
    max_calls: u64,
    since_ms: i64,
) -> Result<Option<String>, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let count: i64 = tx.query_row(
        "SELECT COUNT(*)
         FROM tool_audit
         WHERE agent_id = ?1 AND tool_name = ?2 AND rule_cmd = ?3
           AND decision = ?4 AND created_at >= ?5",
        params![
            audit.agent_id,
            audit.tool_name,
            rule_cmd,
            ToolDecision::Allow.as_str(),
            since_ms,
        ],
        |row| row.get(0),
    )?;
    let count = u64::try_from(count)
        .map_err(|_| DbError::InvalidData("negative call count".to_string()))?;

    if count >= max_calls {
        tx.commit()?;
        return Ok(None);
    }

    let id = new_audit_id();
    tx.execute(
        "INSERT INTO tool_audit (
            id, agent_id, run_id, tool_name, argv_json, decision, exit_code,
            duration_ms, created_at, rule_cmd
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, NULL, 0, ?7, ?8)",
        params![
            id,
            audit.agent_id,
            audit.run_id,
            audit.tool_name,
            audit.argv_json,
            ToolDecision::Allow.as_str(),
            now_epoch_ms(),
            rule_cmd,
        ],
    )?;
    tx.commit()?;

    Ok(Some(id))
}

fn finish_tool_audit_sync(
    connection: &Connection,
    id: &str,
    exit_code: Option<i32>,
    duration_ms: i64,
) -> Result<(), DbError> {
    connection.execute(
        "UPDATE tool_audit SET exit_code = ?2, duration_ms = ?3 WHERE id = ?1",
        params![id, exit_code, duration_ms],
    )?;
    Ok(())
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

fn create_approval_sync(
    connection: &Connection,
    approval: &NewApproval,
) -> Result<String, DbError> {
    let id = new_approval_id();
    let created_at = now_epoch_ms();
    connection.execute(
        "INSERT INTO approvals (
            id, agent_id, run_id, tool_name, argv_json, payload_hash, summary,
            risk_level, status, result_json, expires_at, created_at, decided_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, NULL, ?10, ?11, NULL)",
        params![
            id,
            approval.agent_id,
            approval.run_id,
            approval.tool_name,
            approval.argv_json,
            approval.payload_hash,
            approval.summary,
            approval.risk_level.as_str(),
            ApprovalStatus::Pending.as_str(),
            approval.expires_at,
            created_at,
        ],
    )?;
    Ok(id)
}

fn get_approval_sync(connection: &Connection, id: &str) -> Result<Option<ApprovalRecord>, DbError> {
    let mut statement = connection.prepare(&format!(
        "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE id = ?1"
    ))?;
    let mut rows = statement.query(params![id])?;

    match rows.next()? {
        Some(row) => Ok(Some(approval_from_row(row)?)),
        None => Ok(None),
    }
}

fn list_approvals_sync(
    connection: &Connection,
    agent_id: Option<&str>,
    status: Option<ApprovalStatus>,
    limit: usize,
) -> Result<Vec<ApprovalRecord>, DbError> {
    let limit = sql_limit(limit)?;
    let status = status.map(|status| status.as_str());

    let mut statement = connection.prepare(&format!(
        "SELECT {APPROVAL_COLUMNS}
         FROM approvals
         WHERE (?1 IS NULL OR agent_id = ?1)
           AND (?2 IS NULL OR status = ?2)
         ORDER BY created_at DESC, id DESC
         LIMIT ?3"
    ))?;
    let rows = statement.query_map(params![agent_id, status, limit], approval_from_row)?;

    let mut approvals = Vec::new();
    for row in rows {
        approvals.push(row?);
    }
    Ok(approvals)
}

fn claim_approval_for_execution_sync(
    connection: &mut Connection,
    id: &str,
    now_ms: i64,
) -> Result<ApprovalRecord, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;

    let approval = {
        let mut statement = tx.prepare(&format!(
            "SELECT {APPROVAL_COLUMNS} FROM approvals WHERE id = ?1"
        ))?;
        let mut rows = statement.query(params![id])?;
        match rows.next()? {
            Some(row) => Some(approval_from_row(row)?),
            None => None,
        }
    };

    let Some(mut approval) = approval else {
        tx.commit()?;
        return Err(DbError::ApprovalNotFound { id: id.to_string() });
    };

    if approval.status != ApprovalStatus::Pending {
        tx.commit()?;
        return Err(DbError::ApprovalNotPending {
            id: id.to_string(),
            status: approval.status.as_str().to_string(),
        });
    }

    if approval
        .expires_at
        .is_some_and(|expires_at| expires_at <= now_ms)
    {
        tx.execute(
            "UPDATE approvals SET status = ?2, decided_at = ?3 WHERE id = ?1",
            params![id, ApprovalStatus::Expired.as_str(), now_ms],
        )?;
        tx.commit()?;
        return Err(DbError::ApprovalExpired { id: id.to_string() });
    }

    tx.execute(
        "UPDATE approvals SET status = ?2, decided_at = ?3 WHERE id = ?1",
        params![id, ApprovalStatus::Approved.as_str(), now_ms],
    )?;
    tx.commit()?;

    approval.status = ApprovalStatus::Approved;
    approval.decided_at = Some(now_ms);
    Ok(approval)
}

fn mark_approval_executed_sync(
    connection: &Connection,
    id: &str,
    result_json: &str,
) -> Result<bool, DbError> {
    let updated = connection.execute(
        "UPDATE approvals
         SET status = ?2, result_json = ?3
         WHERE id = ?1 AND status = ?4",
        params![
            id,
            ApprovalStatus::Executed.as_str(),
            result_json,
            ApprovalStatus::Approved.as_str(),
        ],
    )?;
    Ok(updated > 0)
}

fn reject_approval_sync(
    connection: &mut Connection,
    id: &str,
    reason: &str,
    now_ms: i64,
) -> Result<bool, DbError> {
    let tx = connection.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let result_json = approval_reason_json(reason);
    let updated = tx.execute(
        "UPDATE approvals
         SET status = ?2, result_json = ?3, decided_at = ?4
         WHERE id = ?1 AND status = ?5",
        params![
            id,
            ApprovalStatus::Rejected.as_str(),
            result_json,
            now_ms,
            ApprovalStatus::Pending.as_str(),
        ],
    )?;
    tx.commit()?;
    Ok(updated > 0)
}

fn mark_approval_rejected_from_approved_sync(
    connection: &Connection,
    id: &str,
    reason: &str,
    now_ms: i64,
) -> Result<bool, DbError> {
    let result_json = approval_reason_json(reason);
    let updated = connection.execute(
        "UPDATE approvals
         SET status = ?2, result_json = ?3, decided_at = ?4
         WHERE id = ?1 AND status = ?5",
        params![
            id,
            ApprovalStatus::Rejected.as_str(),
            result_json,
            now_ms,
            ApprovalStatus::Approved.as_str(),
        ],
    )?;
    Ok(updated > 0)
}

fn approval_reason_json(reason: &str) -> String {
    let mut json = String::with_capacity(reason.len() + 14);
    json.push_str("{\"reason\":\"");
    for character in reason.chars() {
        match character {
            '"' => json.push_str("\\\""),
            '\\' => json.push_str("\\\\"),
            '\n' => json.push_str("\\n"),
            '\r' => json.push_str("\\r"),
            '\t' => json.push_str("\\t"),
            control if (control as u32) < 0x20 => {
                json.push_str(&format!("\\u{:04x}", control as u32));
            }
            other => json.push(other),
        }
    }
    json.push_str("\"}");
    json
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
        next_run_at: row.get("next_run_at")?,
        event_type: row.get("event_type")?,
        payload_json: row.get("payload_json")?,
        wakeup_depth: row.get("wakeup_depth")?,
        enabled: row.get("enabled")?,
        created_by_run: row.get("created_by_run")?,
    })
}

fn approval_from_row(row: &Row<'_>) -> rusqlite::Result<ApprovalRecord> {
    Ok(ApprovalRecord {
        id: row.get("id")?,
        agent_id: row.get("agent_id")?,
        run_id: row.get("run_id")?,
        tool_name: row.get("tool_name")?,
        argv_json: row.get("argv_json")?,
        payload_hash: row.get("payload_hash")?,
        summary: row.get("summary")?,
        risk_level: row.get::<_, DbEnum<RiskLevel>>("risk_level")?.0,
        status: row.get::<_, DbEnum<ApprovalStatus>>("status")?.0,
        result_json: row.get("result_json")?,
        expires_at: row.get("expires_at")?,
        created_at: row.get("created_at")?,
        decided_at: row.get("decided_at")?,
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

        let applied_v2: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM schema_migrations WHERE version = 2",
                [],
                |row| row.get(0),
            )
            .expect("recorded v2 migration");
        assert_eq!(applied_v2, 1);

        let applied_v3: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM schema_migrations WHERE version = 3",
                [],
                |row| row.get(0),
            )
            .expect("recorded v3 migration");
        assert_eq!(applied_v3, 1);

        let triaged_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = 'triaged'",
                [],
                |row| row.get(0),
            )
            .expect("triaged column");
        assert_eq!(triaged_column, 1);

        let ready_index: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'index' AND name = 'idx_events_ready'",
                [],
                |row| row.get(0),
            )
            .expect("ready index");
        assert_eq!(ready_index, 1);

        let rule_cmd_column: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('tool_audit') WHERE name = 'rule_cmd'",
                [],
                |row| row.get(0),
            )
            .expect("rule_cmd column");
        assert_eq!(rule_cmd_column, 1);

        let tables: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master
                 WHERE type = 'table' AND name IN (
                    'events', 'entity_locks', 'runs', 'memories', 'memories_fts',
                    'schedules', 'approvals', 'tool_audit', 'agent_overrides',
                    'schema_migrations'
                 )",
                [],
                |row| row.get(0),
            )
            .expect("created tables");
        assert_eq!(tables, 10);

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
        assert_eq!(synchronous, 1); // NORMAL
        assert_eq!(busy_timeout, 5000);
        assert_eq!(foreign_keys, 1);
        assert_eq!(temp_store, 2); // MEMORY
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

        // The lock was released: another event for the same entity can be claimed.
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
            .set_agent_mode("agent-a".to_string(), AgentMode::Autonomous, 100)
            .await
            .expect("set mode a");
        handle
            .set_agent_mode("agent-b".to_string(), AgentMode::Paused, 200)
            .await
            .expect("set mode b");

        let modes = handle.get_agent_modes().await.expect("read modes");
        assert_eq!(modes.len(), 2);
        assert_eq!(modes.get("agent-a"), Some(&AgentMode::Autonomous));
        assert_eq!(modes.get("agent-b"), Some(&AgentMode::Paused));

        handle
            .set_agent_mode("agent-a".to_string(), AgentMode::Observe, 300)
            .await
            .expect("update mode a");

        let modes = handle.get_agent_modes().await.expect("re-read modes");
        assert_eq!(modes.get("agent-a"), Some(&AgentMode::Observe));
        assert_eq!(modes.len(), 2);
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

    fn new_schedule(agent_id: &str, cron_expr: Option<&str>, next_run_at: i64) -> NewSchedule {
        NewSchedule {
            agent_id: agent_id.to_string(),
            entity_id: Some("entity-1".to_string()),
            cron_expr: cron_expr.map(ToString::to_string),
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
            cron_expr: cron.to_string(),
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
        let now = 1_704_067_200_000; // 2024-01-01T00:00:00Z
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

    fn new_audit(agent_id: &str, tool_name: &str, decision: ToolDecision) -> NewToolAudit {
        NewToolAudit {
            agent_id: agent_id.to_string(),
            run_id: None,
            tool_name: tool_name.to_string(),
            argv_json: r#"["status"]"#.to_string(),
            decision,
            exit_code: Some(0),
            duration_ms: 12,
            rule_cmd: None,
        }
    }

    fn new_approval(agent_id: &str, expires_at: Option<i64>) -> NewApproval {
        NewApproval {
            agent_id: agent_id.to_string(),
            run_id: None,
            tool_name: "git".to_string(),
            argv_json: r#"["push","origin","main"]"#.to_string(),
            payload_hash: "hash-sha256".to_string(),
            summary: "git push origin main".to_string(),
            risk_level: RiskLevel::Medium,
            expires_at,
        }
    }

    #[tokio::test]
    async fn reserve_tool_call_enforces_the_limit_per_rule() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let since_ms = now_epoch_ms() - 60_000;

        let mut audit = new_audit("agent-a", "git", ToolDecision::Allow);
        audit.rule_cmd = Some("git push *".to_string());

        let first = handle
            .reserve_tool_call(audit.clone(), "git push *".to_string(), 1, since_ms)
            .await
            .expect("first reservation")
            .expect("first call reserved");
        handle
            .finish_tool_audit(first.clone(), Some(7), 42)
            .await
            .expect("finish audit");

        let connection = Connection::open(&path).expect("open sqlite directly");
        let (exit_code, duration_ms, rule_cmd): (Option<i32>, i64, Option<String>) = connection
            .query_row(
                "SELECT exit_code, duration_ms, rule_cmd FROM tool_audit WHERE id = ?1",
                params![first],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("audit finished");
        assert_eq!(exit_code, Some(7));
        assert_eq!(duration_ms, 42);
        assert_eq!(rule_cmd.as_deref(), Some("git push *"));
        drop(connection);

        let second = handle
            .reserve_tool_call(audit, "git push *".to_string(), 1, since_ms)
            .await
            .expect("second reservation");

        assert!(second.is_none(), "per-rule limit must be respected");
    }

    #[tokio::test]
    async fn reserve_tool_call_isolates_quotas_between_rules_of_the_same_tool() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;
        let since_ms = now_epoch_ms() - 60_000;

        let mut push_audit = new_audit("agent-a", "git", ToolDecision::Allow);
        push_audit.rule_cmd = Some("git push *".to_string());
        let mut clean_audit = new_audit("agent-a", "git", ToolDecision::Allow);
        clean_audit.rule_cmd = Some("git clean *".to_string());

        assert!(handle
            .reserve_tool_call(push_audit.clone(), "git push *".to_string(), 1, since_ms)
            .await
            .expect("push reservation")
            .is_some());
        assert!(handle
            .reserve_tool_call(clean_audit, "git clean *".to_string(), 1, since_ms)
            .await
            .expect("clean reservation")
            .is_some());
        assert!(handle
            .reserve_tool_call(push_audit, "git push *".to_string(), 1, since_ms)
            .await
            .expect("second push reservation")
            .is_none());
    }

    #[tokio::test]
    async fn approval_lifecycle_claims_once_then_marks_executed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let id = handle
            .create_approval(new_approval("agent-a", None))
            .await
            .expect("create approval");
        assert!(id.starts_with("apr_"));

        let stored = handle
            .get_approval(id.clone())
            .await
            .expect("fetch approval")
            .expect("approval exists");
        assert_eq!(stored.status, ApprovalStatus::Pending);
        assert_eq!(stored.agent_id, "agent-a");
        assert_eq!(stored.risk_level, RiskLevel::Medium);
        assert_eq!(stored.summary, "git push origin main");
        assert_eq!(stored.payload_hash, "hash-sha256");
        assert!(stored.created_at > 0);
        assert_eq!(stored.decided_at, None);

        let pending = handle
            .list_approvals(
                Some("agent-a".to_string()),
                Some(ApprovalStatus::Pending),
                10,
            )
            .await
            .expect("list pending");
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].id, id);

        let claimed = handle
            .claim_approval_for_execution(id.clone(), 5_000)
            .await
            .expect("claim");
        assert_eq!(claimed.status, ApprovalStatus::Approved);
        assert_eq!(claimed.decided_at, Some(5_000));

        let second = handle.claim_approval_for_execution(id.clone(), 5_001).await;
        assert!(matches!(
            second,
            Err(DbError::ApprovalNotPending { ref status, .. }) if status == "approved"
        ));

        assert!(handle
            .mark_approval_executed(id.clone(), r#"{"exit_code":0}"#.to_string())
            .await
            .expect("mark executed"));

        let executed = handle
            .get_approval(id.clone())
            .await
            .expect("fetch executed")
            .expect("approval exists");
        assert_eq!(executed.status, ApprovalStatus::Executed);
        assert_eq!(executed.result_json.as_deref(), Some(r#"{"exit_code":0}"#));
        assert!(!handle
            .mark_approval_executed(id, "{}".to_string())
            .await
            .expect("second execution"));
    }

    #[tokio::test]
    async fn reject_approval_stores_escaped_reason_and_prevents_claim() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let id = handle
            .create_approval(new_approval("agent-a", None))
            .await
            .expect("create approval");

        assert!(handle
            .reject_approval(
                id.clone(),
                "high risk: \"production\"\n\u{1}".to_string(),
                2_000,
            )
            .await
            .expect("reject"));

        let rejected = handle
            .get_approval(id.clone())
            .await
            .expect("fetch rejected")
            .expect("approval exists");
        assert_eq!(rejected.status, ApprovalStatus::Rejected);
        assert_eq!(rejected.decided_at, Some(2_000));
        assert_eq!(
            rejected.result_json.as_deref(),
            Some(r#"{"reason":"high risk: \"production\"\n\u0001"}"#)
        );

        assert!(!handle
            .reject_approval(id.clone(), "again".to_string(), 3_000)
            .await
            .expect("second rejection"));
        assert!(matches!(
            handle.claim_approval_for_execution(id, 4_000).await,
            Err(DbError::ApprovalNotPending { ref status, .. }) if status == "rejected"
        ));
    }

    #[tokio::test]
    async fn expired_approval_transitions_to_expired_and_cannot_be_claimed() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let id = handle
            .create_approval(new_approval("agent-a", Some(1_000)))
            .await
            .expect("create approval");

        let result = handle.claim_approval_for_execution(id.clone(), 1_000).await;
        assert!(matches!(
            result,
            Err(DbError::ApprovalExpired { id: ref expired }) if expired == &id
        ));

        let expired = handle
            .get_approval(id.clone())
            .await
            .expect("fetch expired")
            .expect("approval exists");
        assert_eq!(expired.status, ApprovalStatus::Expired);
        assert_eq!(expired.decided_at, Some(1_000));

        assert!(matches!(
            handle.claim_approval_for_execution(id, 1_001).await,
            Err(DbError::ApprovalNotPending { ref status, .. }) if status == "expired"
        ));
        assert!(matches!(
            handle
                .claim_approval_for_execution("apr_missing".to_string(), 1)
                .await,
            Err(DbError::ApprovalNotFound { .. })
        ));
    }

    #[tokio::test]
    async fn list_approvals_filters_and_orders_newest_first() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let first = handle
            .create_approval(new_approval("agent-a", None))
            .await
            .expect("first");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let second = handle
            .create_approval(new_approval("agent-a", None))
            .await
            .expect("second");
        handle
            .reject_approval(second.clone(), "no".to_string(), 9_000)
            .await
            .expect("reject second");
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        let third = handle
            .create_approval(new_approval("agent-b", None))
            .await
            .expect("third");

        let all = handle
            .list_approvals(None, None, 10)
            .await
            .expect("list all");
        let ids: Vec<&str> = all.iter().map(|approval| approval.id.as_str()).collect();
        assert_eq!(ids, vec![third.as_str(), second.as_str(), first.as_str()]);

        let pending_a = handle
            .list_approvals(
                Some("agent-a".to_string()),
                Some(ApprovalStatus::Pending),
                10,
            )
            .await
            .expect("pending for agent-a");
        assert_eq!(pending_a.len(), 1);
        assert_eq!(pending_a[0].id, first);

        let rejected = handle
            .list_approvals(None, Some(ApprovalStatus::Rejected), 10)
            .await
            .expect("rejected");
        assert_eq!(rejected.len(), 1);
        assert_eq!(rejected[0].id, second);

        let limited = handle
            .list_approvals(None, None, 1)
            .await
            .expect("limit one");
        assert_eq!(limited.len(), 1);
        assert_eq!(limited[0].id, third);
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
    async fn cancelled_reservation_does_not_consume_the_rate_limit_quota() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, path) = open_db(&dir).await;
        let since_ms = now_epoch_ms() - 60_000;

        let mut audit = new_audit("agent-a", "git", ToolDecision::Allow);
        audit.exit_code = None;
        audit.duration_ms = 0;
        audit.rule_cmd = Some("git push *".to_string());

        let reserved = handle
            .reserve_tool_call(audit.clone(), "git push *".to_string(), 1, since_ms)
            .await
            .expect("first reservation")
            .expect("quota free");
        assert!(handle
            .reserve_tool_call(audit.clone(), "git push *".to_string(), 1, since_ms)
            .await
            .expect("second reservation")
            .is_none());

        handle
            .cancel_tool_audit_reservation(reserved.clone(), ToolDecision::Deny)
            .await
            .expect("cancel reservation");

        let connection = Connection::open(&path).expect("open sqlite directly");
        let (decision, exit_code): (String, Option<i32>) = connection
            .query_row(
                "SELECT decision, exit_code FROM tool_audit WHERE id = ?1",
                params![reserved],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("cancelled reservation exists");
        drop(connection);
        assert_eq!(decision, ToolDecision::Deny.as_str());
        assert_eq!(exit_code, None);

        let renewed = handle
            .reserve_tool_call(audit, "git push *".to_string(), 1, since_ms)
            .await
            .expect("reservation after cancellation")
            .expect("the quota should become free again");
        assert_ne!(renewed, reserved);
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

    #[tokio::test]
    async fn approval_rejected_after_claim_never_stays_approved() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (handle, _path) = open_db(&dir).await;

        let id = handle
            .create_approval(new_approval("agent-a", None))
            .await
            .expect("create approval");

        assert!(
            !handle
                .mark_approval_rejected_from_approved(
                    id.clone(),
                    "not claimed yet".to_string(),
                    1_000,
                )
                .await
                .expect("invalid transition is simply ignored"),
            "a pending approval does not transition without a claim"
        );

        handle
            .claim_approval_for_execution(id.clone(), 2_000)
            .await
            .expect("claim");

        assert!(handle
            .mark_approval_rejected_from_approved(
                id.clone(),
                "invalid payload_hash after claim".to_string(),
                3_000,
            )
            .await
            .expect("reject after claim"));

        let approval = handle
            .get_approval(id.clone())
            .await
            .expect("fetch approval")
            .expect("approval exists");
        assert_eq!(approval.status, ApprovalStatus::Rejected);
        assert_eq!(approval.decided_at, Some(3_000));
        assert!(approval
            .result_json
            .as_deref()
            .is_some_and(|json| json.contains("invalid payload_hash after claim")));

        assert!(!handle
            .mark_approval_rejected_from_approved(id.clone(), "again".to_string(), 4_000)
            .await
            .expect("second transition"));
        assert!(matches!(
            handle.claim_approval_for_execution(id, 5_000).await,
            Err(DbError::ApprovalNotPending { ref status, .. }) if status == "rejected"
        ));
    }
}
