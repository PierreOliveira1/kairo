//! Daemon IPC handler: memories, schedules, session claims, and run completion.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use kairo_core::{
    compute_approval_hash, evaluate_policy, next_cron_epoch_ms, now_epoch_ms, parse_rate_limit,
    utc_start_of_day_ms, AgentConfig, AgentMode, EventStatus, KairoPaths, PolicyOutcome, RiskLevel,
    RunCompletion, RunStatus, SessionDelivery, ToolDecision,
};
use kairo_db::{
    ClaimedEvent, DbError, DbHandle, NewApproval, NewMemory, NewSchedule, NewToolAudit,
};
use kairo_ipc::{
    IpcFuture, IpcHandler, IpcRequest, IpcResponse, EXEC_TOOL_MAX_SECS, MAX_WAIT_SECS,
};
use serde_json::json;
use tokio::sync::{watch, Notify};

use crate::hooks::{dispatch_hook_best_effort, HookEvent};
use crate::prompt;
use crate::tools::{execute_real_tool, open_vault_if_needed, truncate_tool_output};

const MAX_MEMORY_CONTENT_CHARS: usize = 4096;
const MAX_SUMMARY_CHARS: usize = 300;
const MAX_SCHEDULE_PAYLOAD_BYTES: usize = 16 * 1024;
const DEFAULT_CONFIDENCE: f64 = 0.8;
const MAX_MEMORY_QUERY_LIMIT: usize = 50;
const APPROVAL_TTL_MS: i64 = 86_400_000;
const MAX_EXPIRED_TOKENS: usize = 1024;
const MAX_SESSION_EVENT_RETRIES: u64 = 3;
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub struct RunFinishHandoff {
    pub status: RunStatus,
    pub summary: String,
}

#[derive(Debug, Clone)]
pub struct ActiveRunState {
    pub run_id: String,
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub wakeup_depth: i64,
    pub max_wakeups_chain: u32,
    pub finish_handoff: Option<RunFinishHandoff>,
    pub is_session: bool,
    pub event_id: Option<String>,
    pub lock_key: Option<String>,
    pub lease_ms: i64,
    pub leased_until: i64,
}

#[derive(Debug, Default)]
struct ExpiredTokenCache {
    order: VecDeque<String>,
    set: HashSet<String>,
}

impl ExpiredTokenCache {
    fn insert(&mut self, token: String) {
        if self.set.insert(token.clone()) {
            self.order.push_back(token);
            while self.order.len() > MAX_EXPIRED_TOKENS {
                if let Some(evicted) = self.order.pop_front() {
                    self.set.remove(&evicted);
                }
            }
        }
    }

    fn contains(&self, token: &str) -> bool {
        self.set.contains(token)
    }
}

#[derive(Debug, Clone, Default)]
pub struct ActiveRunRegistry {
    inner: Arc<RwLock<HashMap<String, ActiveRunState>>>,
    expired: Arc<RwLock<ExpiredTokenCache>>,
}

impl ActiveRunRegistry {
    pub fn register(&self, token: String, state: ActiveRunState) {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.insert(token, state);
    }

    pub fn get(&self, token: &str) -> Option<ActiveRunState> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.get(token).cloned()
    }

    pub fn record_finish(&self, token: &str, handoff: RunFinishHandoff) -> bool {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(state) = guard.get_mut(token) {
            state.finish_handoff = Some(handoff);
            true
        } else {
            false
        }
    }

    pub fn revoke(&self, token: &str) -> Option<ActiveRunState> {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.remove(token)
    }

    pub fn update_leased_until(&self, token: &str, leased_until: i64) -> bool {
        let mut guard = self
            .inner
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(state) = guard.get_mut(token) {
            state.leased_until = leased_until;
            true
        } else {
            false
        }
    }

    pub fn has_active_session_for_agent(&self, agent_id: &str, now_ms: i64) -> bool {
        let mut expired_tokens = Vec::new();
        let active = {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.retain(|token, state| {
                if state.is_session && state.leased_until <= now_ms {
                    expired_tokens.push(token.clone());
                    false
                } else {
                    true
                }
            });
            guard.values().any(|state| {
                state.is_session && state.agent_id == agent_id && state.leased_until > now_ms
            })
        };

        if !expired_tokens.is_empty() {
            let mut cache = self
                .expired
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            for token in expired_tokens {
                cache.insert(token);
            }
        }

        active
    }

    pub fn mark_expired(&self, token: &str) {
        let mut cache = self
            .expired
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.insert(token.to_string());
    }

    pub fn is_expired(&self, token: &str) -> bool {
        let cache = self
            .expired
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        cache.contains(token)
    }
}

pub struct RevokeTokenOnDrop {
    registry: ActiveRunRegistry,
    token: String,
}

impl RevokeTokenOnDrop {
    pub fn new(registry: ActiveRunRegistry, token: String) -> Self {
        Self { registry, token }
    }
}

impl Drop for RevokeTokenOnDrop {
    fn drop(&mut self) {
        self.registry.revoke(&self.token);
    }
}

struct HandlerContext {
    db: DbHandle,
    registry: ActiveRunRegistry,
    paths: KairoPaths,
    agents: Arc<HashMap<String, AgentConfig>>,
    max_tool_output_bytes: usize,
    ready_notify: Arc<Notify>,
    shutdown_rx: watch::Receiver<bool>,
}

pub struct DaemonIpcHandler {
    context: Arc<HandlerContext>,
}

impl DaemonIpcHandler {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        db: DbHandle,
        registry: ActiveRunRegistry,
        paths: KairoPaths,
        agents: Arc<HashMap<String, AgentConfig>>,
        max_tool_output_bytes: usize,
        ready_notify: Arc<Notify>,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            context: Arc::new(HandlerContext {
                db,
                registry,
                paths,
                agents,
                max_tool_output_bytes,
                ready_notify,
                shutdown_rx,
            }),
        }
    }
}

impl HandlerContext {
    async fn handle_request(&self, req: IpcRequest) -> IpcResponse {
        match req {
            IpcRequest::Ping => IpcResponse::ok(json!({"pong": true})),
            IpcRequest::MemQuery {
                run_token,
                query,
                entity_id,
                limit,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };
                let limit = limit.clamp(1, MAX_MEMORY_QUERY_LIMIT);

                match self
                    .db
                    .query_memories(state.agent_id, query, entity_id, limit, now_epoch_ms())
                    .await
                {
                    Ok(memories) => IpcResponse::ok(json!({"memories": memories})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::MemPut {
                run_token,
                entity_id,
                kind,
                content,
                ttl_secs,
                confidence,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                if content.trim().is_empty() {
                    return IpcResponse::err("invalid_content", "content is empty");
                }
                if content.chars().count() > MAX_MEMORY_CONTENT_CHARS {
                    return IpcResponse::err(
                        "invalid_content",
                        format!("content exceeds {MAX_MEMORY_CONTENT_CHARS} characters"),
                    );
                }

                let confidence = confidence.unwrap_or(DEFAULT_CONFIDENCE);
                if !confidence.is_finite() || !(0.0..=1.0).contains(&confidence) {
                    return IpcResponse::err(
                        "invalid_confidence",
                        "confidence must be finite and within [0, 1]",
                    );
                }

                let now_ms = now_epoch_ms();
                let expires_at = match ttl_expiry(ttl_secs, now_ms) {
                    Ok(expires_at) => expires_at,
                    Err(message) => return IpcResponse::err("invalid_ttl", message),
                };

                let entity_id = entity_id.or(state.entity_id);

                let memory = NewMemory {
                    agent_id: state.agent_id,
                    entity_id,
                    kind,
                    content,
                    confidence,
                    source_run_id: Some(state.run_id),
                    expires_at,
                };

                match self.db.put_memory(memory).await {
                    Ok(id) => IpcResponse::ok(json!({"id": id})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ScheduleAdd {
                run_token,
                delay_secs,
                cron_expr,
                entity_id,
                event_type,
                reason,
                payload_json,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                let new_depth = state.wakeup_depth.saturating_add(1);
                if new_depth > i64::from(state.max_wakeups_chain) {
                    return IpcResponse::err(
                        "wakeup_limit_exceeded",
                        format!(
                            "wakeup_depth {new_depth} exceeds the limit {}",
                            state.max_wakeups_chain
                        ),
                    );
                }

                let now_ms = now_epoch_ms();
                let (next_run_at, cron_expr) = match (delay_secs, cron_expr) {
                    (Some(delay), None) if delay > 0 => {
                        let Some(next_run_at) = delay_to_epoch_ms(delay, now_ms) else {
                            return IpcResponse::err(
                                "invalid_delay",
                                "delay exceeds the timestamp limit",
                            );
                        };
                        (next_run_at, None)
                    }
                    (None, Some(expr)) if !expr.trim().is_empty() => {
                        let next_run_at = match next_cron_epoch_ms(&expr, now_ms) {
                            Ok(next_run_at) => next_run_at,
                            Err(error) => {
                                return IpcResponse::err("invalid_cron", error.to_string());
                            }
                        };
                        (next_run_at, Some(expr))
                    }
                    _ => {
                        return IpcResponse::err(
                            "invalid_schedule",
                            "provide exactly one of delay_secs (> 0) or cron_expr",
                        );
                    }
                };

                let payload_json = match build_schedule_payload(payload_json, &reason) {
                    Ok(payload_json) => payload_json,
                    Err(response) => return response,
                };

                let entity_id = entity_id.or(state.entity_id);

                let schedule = NewSchedule {
                    agent_id: state.agent_id,
                    entity_id,
                    cron_expr,
                    next_run_at,
                    event_type,
                    payload_json,
                    wakeup_depth: new_depth,
                    created_by_run: Some(state.run_id),
                };

                match self.db.add_schedule(schedule).await {
                    Ok(id) => IpcResponse::ok(json!({"id": id, "next_run_at": next_run_at})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ScheduleCancel {
                run_token,
                schedule_id,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                if schedule_id.starts_with("cfg:") {
                    return IpcResponse::err(
                        "forbidden",
                        "operator-configured schedules cannot be cancelled by an agent",
                    );
                }

                match self
                    .db
                    .cancel_schedule(Some(state.agent_id), schedule_id.clone())
                    .await
                {
                    Ok(true) => IpcResponse::ok(json!({"id": schedule_id, "cancelled": true})),
                    Ok(false) => {
                        IpcResponse::err("not_found", format!("schedule '{schedule_id}' not found"))
                    }
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ScheduleList { run_token } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                match self.db.list_schedules(Some(state.agent_id), true).await {
                    Ok(schedules) => IpcResponse::ok(json!({"schedules": schedules})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ClaimWork {
                agent_id,
                wait_secs,
                previous_token,
            } => {
                self.handle_claim_work(agent_id, wait_secs, previous_token)
                    .await
            }
            IpcRequest::RunHeartbeat { run_token } => {
                let Some(state) = self.registry.get(&run_token) else {
                    return missing_token_error(&self.registry, &run_token);
                };

                if state.is_session {
                    match renew_session_lease(self, &run_token, &state).await {
                        Ok(leased_until) => IpcResponse::ok(json!({
                            "run_id": state.run_id,
                            "leased_until": leased_until,
                        })),
                        Err(response) => response,
                    }
                } else {
                    IpcResponse::ok(json!({"run_id": state.run_id, "renewed": true}))
                }
            }
            IpcRequest::RunFinish {
                run_token,
                status,
                summary,
            } => self.handle_run_finish(run_token, status, summary).await,
            IpcRequest::ExecTool {
                run_token,
                tool,
                argv,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };
                handle_exec_tool(
                    &self.db,
                    &self.paths,
                    &self.agents,
                    self.max_tool_output_bytes,
                    state,
                    tool,
                    argv,
                )
                .await
            }
        }
    }

    async fn handle_claim_work(
        &self,
        agent_id: String,
        wait_secs: u64,
        previous_token: Option<String>,
    ) -> IpcResponse {
        let Some(agent) = self.agents.get(&agent_id) else {
            return IpcResponse::err(
                "unknown_agent",
                format!("agent '{agent_id}' is not configured"),
            );
        };

        if agent.effective_delivery() == SessionDelivery::Cli {
            return IpcResponse::err(
                "delivery_mismatch",
                format!("agent \"{}\" uses delivery = \"cli\"", agent.agent.id),
            );
        }

        let wait_secs = wait_secs.min(MAX_WAIT_SECS);

        if let Some(previous) = previous_token.as_deref() {
            if let Some(previous_state) = self.registry.get(previous) {
                match previous_run_active(self, &previous_state).await {
                    Ok(true) => {
                        return IpcResponse::err(
                            "active_run_exists",
                            "previous session run is still active",
                        );
                    }
                    Ok(false) => {
                        self.registry.revoke(previous);
                    }
                    Err(response) => return response,
                }
            }
        }

        let session = agent.effective_session();
        let lease_ms = i64::try_from(session.lease_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
        let require_triaged = agent.triage.is_some();
        let deadline = Instant::now() + Duration::from_secs(wait_secs);
        let mut shutdown_rx = self.shutdown_rx.clone();

        loop {
            let now_ms = now_epoch_ms();
            let mode = match effective_agent_mode(self, agent).await {
                Ok(mode) => mode,
                Err(response) => return response,
            };

            if mode == AgentMode::Paused {
                if wait_secs == 0 {
                    return IpcResponse::ok(json!({"claimed": false, "reason": "paused"}));
                }
                if Instant::now() >= deadline || *shutdown_rx.borrow() {
                    return IpcResponse::ok(json!({"claimed": false}));
                }
                if !wait_for_change(&self.ready_notify, &mut shutdown_rx, wait_slice(deadline))
                    .await
                {
                    return IpcResponse::ok(json!({"claimed": false}));
                }
                continue;
            }

            match self
                .db
                .claim_session_event(
                    agent_id.clone(),
                    now_ms,
                    lease_ms,
                    require_triaged,
                    "session".to_string(),
                )
                .await
            {
                Ok(Some((claimed, was_triaged))) => {
                    let failed_runs = match self
                        .db
                        .count_event_failed_runs(claimed.event.id.clone())
                        .await
                    {
                        Ok(count) => count,
                        Err(error) => return db_error(error),
                    };
                    if failed_runs >= MAX_SESSION_EVENT_RETRIES {
                        let message =
                            format!("event exceeded the {MAX_SESSION_EVENT_RETRIES} attempt limit");
                        if let Err(response) = fail_claimed_run(self, &claimed, &message).await {
                            return response;
                        }
                        continue;
                    }

                    if !was_triaged {
                        match self.handle_untriaged_claim(agent, &claimed).await {
                            Ok(true) => {}
                            Ok(false) => continue,
                            Err(response) => return response,
                        }
                    }

                    let memories = match self
                        .db
                        .recent_memories(
                            agent_id.clone(),
                            claimed.event.entity_id.clone(),
                            5,
                            now_epoch_ms(),
                        )
                        .await
                    {
                        Ok(memories) => memories,
                        Err(error) => {
                            tracing::warn!(%error, agent_id, "failed to load recent memories");
                            Vec::new()
                        }
                    };
                    let prompt =
                        prompt::build_run_prompt(&self.paths, agent, &claimed.event, &memories);
                    let run_token = kairo_core::new_run_token();
                    self.registry.register(
                        run_token.clone(),
                        ActiveRunState {
                            run_id: claimed.run_id.clone(),
                            agent_id: claimed.event.agent_id.clone(),
                            entity_id: claimed.event.entity_id.clone(),
                            wakeup_depth: claimed.event.wakeup_depth,
                            max_wakeups_chain: agent.budget.max_wakeups_chain,
                            finish_handoff: None,
                            is_session: true,
                            event_id: Some(claimed.event.id.clone()),
                            lock_key: Some(claimed.lock_key.clone()),
                            lease_ms,
                            leased_until: now_ms.saturating_add(lease_ms),
                        },
                    );

                    return IpcResponse::ok(json!({
                        "claimed": true,
                        "run_id": claimed.run_id,
                        "run_token": run_token,
                        "agent_id": claimed.event.agent_id,
                        "event_id": claimed.event.id,
                        "event_type": claimed.event.event_type,
                        "entity_id": claimed.event.entity_id,
                        "wakeup_depth": claimed.event.wakeup_depth,
                        "lease_secs": session.lease_secs,
                        "prompt": prompt,
                        "recent_memories": memories,
                        "payload_json": claimed.event.payload_json,
                    }));
                }
                Ok(None) => {
                    if wait_secs == 0 || Instant::now() >= deadline || *shutdown_rx.borrow() {
                        return IpcResponse::ok(json!({"claimed": false}));
                    }
                    if !wait_for_change(&self.ready_notify, &mut shutdown_rx, wait_slice(deadline))
                        .await
                    {
                        return IpcResponse::ok(json!({"claimed": false}));
                    }
                }
                Err(error) => return db_error(error),
            }
        }
    }

    async fn handle_untriaged_claim(
        &self,
        agent: &AgentConfig,
        claimed: &ClaimedEvent,
    ) -> Result<bool, IpcResponse> {
        if claimed.event.wakeup_depth > i64::from(agent.budget.max_wakeups_chain) {
            let message = format!(
                "wakeup_depth {} exceeds max_wakeups_chain {}",
                claimed.event.wakeup_depth, agent.budget.max_wakeups_chain
            );
            fail_claimed_run(self, claimed, &message).await?;
            dispatch_hook_best_effort(
                agent.hooks.on_escalation.as_deref(),
                HookEvent::Escalation,
                json!({
                    "agent_id": &claimed.event.agent_id,
                    "run_id": &claimed.run_id,
                    "reason": message,
                }),
            )
            .await;
            return Ok(false);
        }

        let now_ms = now_epoch_ms();
        let spent_today = self
            .db
            .sum_agent_cost_since(claimed.event.agent_id.clone(), utc_start_of_day_ms(now_ms))
            .await
            .map_err(db_error)?;
        if spent_today >= agent.budget.max_usd_per_day {
            dispatch_hook_best_effort(
                agent.hooks.on_budget_exceeded.as_deref(),
                HookEvent::BudgetExceeded,
                json!({
                    "agent_id": &claimed.event.agent_id,
                    "run_id": &claimed.run_id,
                    "scope": "daily",
                    "spent_usd": spent_today,
                    "limit_usd": agent.budget.max_usd_per_day,
                }),
            )
            .await;

            let next_day_ms = utc_start_of_day_ms(now_ms).saturating_add(86_400_000);
            defer_claimed_run(self, claimed, next_day_ms, "daily budget exceeded").await?;
            return Ok(false);
        }

        if agent.budget.cooldown_secs > 0 {
            let cooldown_ms =
                i64::try_from(agent.budget.cooldown_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
            let last = self
                .db
                .last_entity_run_started_at(
                    claimed.event.agent_id.clone(),
                    claimed.event.entity_id.clone(),
                    Some(claimed.run_id.clone()),
                )
                .await
                .map_err(db_error)?;

            if let Some(last_ms) = last {
                let available_at = last_ms.saturating_add(cooldown_ms);
                if available_at > now_ms {
                    defer_claimed_run(self, claimed, available_at, "cooldown active").await?;
                    return Ok(false);
                }
            }
        }

        Ok(true)
    }

    async fn handle_run_finish(
        &self,
        run_token: String,
        status: RunStatus,
        summary: String,
    ) -> IpcResponse {
        let Some(state) = self.registry.get(&run_token) else {
            return missing_token_error(&self.registry, &run_token);
        };
        if !matches!(
            status,
            RunStatus::Done | RunStatus::Waiting | RunStatus::Escalated
        ) {
            return IpcResponse::err(
                "invalid_status",
                "run finish accepts only done, waiting, or escalated",
            );
        }

        let summary = clean_summary(&summary);

        if !state.is_session {
            let handoff = RunFinishHandoff { status, summary };
            return if self.registry.record_finish(&run_token, handoff) {
                IpcResponse::ok(json!({"recorded": true}))
            } else {
                unauthorized()
            };
        }

        let Some(lock_key) = state.lock_key.clone() else {
            self.registry.revoke(&run_token);
            return IpcResponse::err("lease_expired", "session run lease expired");
        };

        let completion = RunCompletion {
            status,
            event_status: EventStatus::Done,
            tokens_in: 0,
            tokens_cached: 0,
            tokens_out: 0,
            cost_usd: 0.0,
            summary: Some(summary.clone()),
            error_text: None,
            finished_at: now_epoch_ms(),
        };

        match self
            .db
            .complete_run(
                state.run_id.clone(),
                state.event_id.clone(),
                lock_key,
                completion,
            )
            .await
        {
            Ok(()) => {}
            Err(DbError::LeaseLost { .. }) => {
                self.registry.revoke(&run_token);
                self.registry.mark_expired(&run_token);
                return IpcResponse::err("lease_expired", "session run lease expired");
            }
            Err(error) => return db_error(error),
        }

        self.registry.revoke(&run_token);

        let agent = self.agents.get(&state.agent_id);
        if status == RunStatus::Escalated {
            if let Some(agent) = agent {
                dispatch_hook_best_effort(
                    agent.hooks.on_escalation.as_deref(),
                    HookEvent::Escalation,
                    json!({
                        "agent_id": &state.agent_id,
                        "run_id": &state.run_id,
                        "status": status,
                        "summary": &summary,
                    }),
                )
                .await;
            }
        }

        let include_untriaged = agent.is_some_and(|agent| agent.triage.is_none());
        let more_events = match self
            .db
            .count_ready_events(state.agent_id.clone(), now_epoch_ms(), include_untriaged)
            .await
        {
            Ok(count) => count,
            Err(error) => return db_error(error),
        };

        IpcResponse::ok(json!({
            "completed": true,
            "run_id": state.run_id,
            "status": status,
            "more_events": more_events,
        }))
    }
}

impl IpcHandler for DaemonIpcHandler {
    fn handle(&self, req: IpcRequest) -> IpcFuture {
        let context = Arc::clone(&self.context);
        Box::pin(async move { context.handle_request(req).await })
    }
}

fn missing_token_error(registry: &ActiveRunRegistry, run_token: &str) -> IpcResponse {
    if registry.is_expired(run_token) {
        IpcResponse::err("lease_expired", "session run lease expired")
    } else {
        unauthorized()
    }
}

async fn authorize_run(
    context: &HandlerContext,
    run_token: &str,
) -> Result<ActiveRunState, IpcResponse> {
    let Some(state) = context.registry.get(run_token) else {
        return Err(missing_token_error(&context.registry, run_token));
    };
    if state.is_session {
        renew_session_lease(context, run_token, &state).await?;
    }
    Ok(state)
}

async fn renew_session_lease(
    context: &HandlerContext,
    run_token: &str,
    state: &ActiveRunState,
) -> Result<i64, IpcResponse> {
    let Some(lock_key) = state.lock_key.as_deref() else {
        context.registry.revoke(run_token);
        context.registry.mark_expired(run_token);
        return Err(IpcResponse::err(
            "lease_expired",
            "session run lease expired",
        ));
    };

    let leased_until = now_epoch_ms().saturating_add(state.lease_ms);
    match context
        .db
        .renew_lease(lock_key.to_string(), state.run_id.clone(), leased_until)
        .await
    {
        Ok(true) => {
            context
                .registry
                .update_leased_until(run_token, leased_until);
            Ok(leased_until)
        }
        Ok(false) => {
            context.registry.revoke(run_token);
            context.registry.mark_expired(run_token);
            Err(IpcResponse::err(
                "lease_expired",
                "session run lease expired",
            ))
        }
        Err(error) => Err(db_error(error)),
    }
}

async fn previous_run_active(
    context: &HandlerContext,
    state: &ActiveRunState,
) -> Result<bool, IpcResponse> {
    let run = context
        .db
        .get_run(state.run_id.clone())
        .await
        .map_err(db_error)?;
    if !run.is_some_and(|run| run.status == RunStatus::Running) {
        return Ok(false);
    }
    let Some(lock_key) = state.lock_key.as_deref() else {
        return Ok(false);
    };
    context
        .db
        .lease_is_live(lock_key.to_string(), state.run_id.clone(), now_epoch_ms())
        .await
        .map_err(db_error)
}

async fn effective_agent_mode(
    context: &HandlerContext,
    agent: &AgentConfig,
) -> Result<AgentMode, IpcResponse> {
    let modes = context.db.get_agent_modes().await.map_err(db_error)?;
    Ok(modes
        .get(&agent.agent.id)
        .copied()
        .unwrap_or(agent.agent.mode))
}

async fn fail_claimed_run(
    context: &HandlerContext,
    claimed: &ClaimedEvent,
    message: &str,
) -> Result<(), IpcResponse> {
    let completion = RunCompletion {
        status: RunStatus::Failed,
        event_status: EventStatus::Failed,
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 0.0,
        summary: None,
        error_text: Some(message.to_string()),
        finished_at: now_epoch_ms(),
    };

    match context
        .db
        .complete_run(
            claimed.run_id.clone(),
            Some(claimed.event.id.clone()),
            claimed.lock_key.clone(),
            completion,
        )
        .await
    {
        Ok(()) => Ok(()),
        Err(DbError::LeaseLost { run_id }) => {
            tracing::warn!(%run_id, "lease lost while failing a session claim");
            Ok(())
        }
        Err(error) => Err(db_error(error)),
    }
}

async fn defer_claimed_run(
    context: &HandlerContext,
    claimed: &ClaimedEvent,
    available_at: i64,
    summary: &str,
) -> Result<(), IpcResponse> {
    let completion = RunCompletion {
        status: RunStatus::Waiting,
        event_status: EventStatus::Pending,
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 0.0,
        summary: Some(summary.to_string()),
        error_text: None,
        finished_at: now_epoch_ms(),
    };

    match context
        .db
        .defer_event(
            claimed.run_id.clone(),
            claimed.event.id.clone(),
            claimed.lock_key.clone(),
            available_at,
            completion,
        )
        .await
    {
        Ok(()) => Ok(()),
        Err(DbError::LeaseLost { run_id }) => {
            tracing::warn!(%run_id, "lease lost while deferring a session claim");
            Ok(())
        }
        Err(error) => Err(db_error(error)),
    }
}

async fn wait_for_change(
    ready_notify: &Notify,
    shutdown_rx: &mut watch::Receiver<bool>,
    duration: Duration,
) -> bool {
    tokio::select! {
        _ = ready_notify.notified() => true,
        changed = shutdown_rx.changed() => changed.is_ok() && !*shutdown_rx.borrow(),
        _ = tokio::time::sleep(duration) => true,
    }
}

fn wait_slice(deadline: Instant) -> Duration {
    deadline
        .saturating_duration_since(Instant::now())
        .min(WAIT_POLL_INTERVAL)
        .max(Duration::from_millis(1))
}

struct ToolCall<'a> {
    tool: &'a str,
    argv: &'a [String],
    argv_json: &'a str,
}

async fn handle_exec_tool(
    db: &DbHandle,
    paths: &KairoPaths,
    agents: &HashMap<String, AgentConfig>,
    max_tool_output_bytes: usize,
    state: ActiveRunState,
    tool: String,
    argv: Vec<String>,
) -> IpcResponse {
    let Some(agent) = agents.get(&state.agent_id) else {
        return policy_denied("agent is not configured");
    };

    let effective_mode = match db.get_agent_modes().await {
        Ok(modes) => modes
            .get(&state.agent_id)
            .copied()
            .unwrap_or(agent.agent.mode),
        Err(_) => return policy_denied("failed to read the agent mode"),
    };

    let argv_json = match serde_json::to_string(&argv) {
        Ok(argv_json) => argv_json,
        Err(_) => return policy_denied("failed to serialize argv"),
    };
    let call = ToolCall {
        tool: &tool,
        argv: &argv,
        argv_json: &argv_json,
    };

    let outcome = match evaluate_policy(effective_mode, agent, &tool, &argv, |_| Ok::<u64, ()>(0)) {
        Ok(outcome) => outcome,
        Err(()) => return policy_denied("policy evaluation failed"),
    };

    match outcome {
        PolicyOutcome::Deny { reason } => {
            record_tool_audit(db, &state, &call, ToolDecision::Deny, None, 0, None).await;
            policy_denied(&reason)
        }
        PolicyOutcome::Ask { .. } => {
            create_approval_for_ask(db, agent, &state, &call, outcome).await
        }
        PolicyOutcome::Allow { rule_cmd } => {
            let Some(rule) = agent.policy.iter().find(|rule| rule.cmd == rule_cmd) else {
                record_tool_audit(db, &state, &call, ToolDecision::Deny, None, 0, None).await;
                return policy_denied("policy rule mismatch");
            };

            let Some(raw_limit) = rule.rate_limit.as_deref() else {
                return execute_allowed_tool(
                    db,
                    paths,
                    agent,
                    &state,
                    &call,
                    &rule_cmd,
                    None,
                    max_tool_output_bytes,
                )
                .await;
            };

            let spec = match parse_rate_limit(raw_limit) {
                Ok(spec) => spec,
                Err(_) => return policy_denied("invalid rate limit"),
            };
            let window_ms = match spec
                .window_secs
                .checked_mul(1_000)
                .and_then(|value| i64::try_from(value).ok())
            {
                Some(window_ms) => window_ms,
                None => return policy_denied("invalid rate limit window"),
            };
            let since_ms = now_epoch_ms().saturating_sub(window_ms);

            let reservation = NewToolAudit {
                agent_id: state.agent_id.clone(),
                run_id: Some(state.run_id.clone()),
                tool_name: tool.clone(),
                argv_json: argv_json.clone(),
                decision: ToolDecision::Allow,
                exit_code: None,
                duration_ms: 0,
                rule_cmd: Some(rule_cmd.clone()),
            };

            match db
                .reserve_tool_call(reservation, rule_cmd.clone(), spec.max_calls, since_ms)
                .await
            {
                Ok(Some(audit_id)) => {
                    execute_allowed_tool(
                        db,
                        paths,
                        agent,
                        &state,
                        &call,
                        &rule_cmd,
                        Some(audit_id),
                        max_tool_output_bytes,
                    )
                    .await
                }
                Ok(None) => {
                    let ask = PolicyOutcome::Ask {
                        rule_cmd: rule_cmd.clone(),
                        risk: RiskLevel::Medium,
                        rate_limited: true,
                        reason: format!("rate limit exceeded ({}/{raw_limit})", spec.max_calls),
                    };
                    create_approval_for_ask(db, agent, &state, &call, ask).await
                }
                Err(_) => policy_denied("failed to reserve the rate limit call"),
            }
        }
    }
}

async fn create_approval_for_ask(
    db: &DbHandle,
    agent: &AgentConfig,
    state: &ActiveRunState,
    call: &ToolCall<'_>,
    outcome: PolicyOutcome,
) -> IpcResponse {
    let PolicyOutcome::Ask {
        rule_cmd,
        risk,
        rate_limited,
        reason,
    } = outcome
    else {
        return policy_denied("unexpected policy decision");
    };

    let payload_hash = compute_approval_hash(&state.agent_id, call.tool, call.argv_json);
    let expires_at = now_epoch_ms().saturating_add(APPROVAL_TTL_MS);
    let approval_id = match db
        .create_approval(NewApproval {
            agent_id: state.agent_id.clone(),
            run_id: Some(state.run_id.clone()),
            tool_name: call.tool.to_string(),
            argv_json: call.argv_json.to_string(),
            payload_hash: payload_hash.clone(),
            summary: format!("{} {}", call.tool, call.argv.join(" ")),
            risk_level: risk,
            expires_at: Some(expires_at),
        })
        .await
    {
        Ok(id) => id,
        Err(error) => return db_error(error),
    };

    let decision = if rate_limited {
        ToolDecision::RateLimited
    } else {
        ToolDecision::Ask
    };
    record_tool_audit(db, state, call, decision, None, 0, Some(&rule_cmd)).await;

    dispatch_hook_best_effort(
        agent.hooks.on_approval_needed.as_deref(),
        HookEvent::ApprovalNeeded,
        json!({
            "approval_id": &approval_id,
            "agent_id": &state.agent_id,
            "run_id": &state.run_id,
            "tool": call.tool,
            "argv": call.argv,
            "risk": risk,
            "reason": &reason,
            "payload_hash": &payload_hash,
        }),
    )
    .await;

    IpcResponse::ok(json!({
        "outcome": "approval_pending",
        "approval_id": approval_id,
        "reason": reason,
    }))
}

#[allow(clippy::too_many_arguments)]
async fn execute_allowed_tool(
    db: &DbHandle,
    paths: &KairoPaths,
    agent: &AgentConfig,
    state: &ActiveRunState,
    call: &ToolCall<'_>,
    rule_cmd: &str,
    reserved_audit_id: Option<String>,
    max_tool_output_bytes: usize,
) -> IpcResponse {
    let Some(tool_cfg) = agent.tools.get(call.tool) else {
        deny_tool_call(db, state, call, rule_cmd, reserved_audit_id).await;
        return policy_denied("tool is not declared for the agent");
    };

    let vault = match open_vault_if_needed(paths, &tool_cfg.env_from_vault) {
        Ok(vault) => vault,
        Err(error) => {
            tracing::warn!(
                %error,
                tool = %call.tool,
                "failed to open the vault while executing the tool"
            );
            deny_tool_call(db, state, call, rule_cmd, reserved_audit_id).await;
            return policy_denied("secrets vault unavailable");
        }
    };

    let workspace = crate::daemon::resolve_workspace(paths.home(), &agent.agent.workspace);
    if tokio::fs::create_dir_all(&workspace).await.is_err() {
        deny_tool_call(db, state, call, rule_cmd, reserved_audit_id).await;
        return policy_denied("agent workspace unavailable");
    }

    match execute_real_tool(
        tool_cfg,
        call.argv,
        &workspace,
        vault.as_ref(),
        agent.budget.timeout_secs.min(EXEC_TOOL_MAX_SECS),
    )
    .await
    {
        Ok(result) => {
            let duration_ms = i64::try_from(result.duration_ms).unwrap_or(i64::MAX);
            match reserved_audit_id {
                Some(audit_id) => {
                    if let Err(error) = db
                        .finish_tool_audit(audit_id, Some(result.exit_code), duration_ms)
                        .await
                    {
                        tracing::warn!(
                            %error,
                            tool = %call.tool,
                            "failed to finish the reserved audit"
                        );
                    }
                }
                None => {
                    record_tool_audit(
                        db,
                        state,
                        call,
                        ToolDecision::Allow,
                        Some(result.exit_code),
                        duration_ms,
                        Some(rule_cmd),
                    )
                    .await;
                }
            }

            let output_dir = workspace.join(".kairo-output");
            let (stdout, stdout_truncated) =
                truncate_tool_output(&result.stdout, max_tool_output_bytes, &output_dir, "stdout");
            let (stderr, stderr_truncated) =
                truncate_tool_output(&result.stderr, max_tool_output_bytes, &output_dir, "stderr");

            IpcResponse::ok(json!({
                "outcome": "executed",
                "exit_code": result.exit_code,
                "stdout": stdout,
                "stderr": stderr,
                "timed_out": result.timed_out,
                "truncated": stdout_truncated || stderr_truncated,
            }))
        }
        Err(error) => {
            tracing::warn!(
                %error,
                tool = %call.tool,
                "failed to execute the tool"
            );
            deny_tool_call(db, state, call, rule_cmd, reserved_audit_id).await;
            policy_denied("failed to execute the tool")
        }
    }
}

/// Records the denial without consuming quota: an `allow` reservation becomes a
/// `deny` on the same row instead of leaving a phantom `allow` in the table.
async fn deny_tool_call(
    db: &DbHandle,
    state: &ActiveRunState,
    call: &ToolCall<'_>,
    rule_cmd: &str,
    reserved_audit_id: Option<String>,
) {
    match reserved_audit_id {
        Some(audit_id) => {
            if let Err(error) = db
                .cancel_tool_audit_reservation(audit_id, ToolDecision::Deny)
                .await
            {
                tracing::warn!(
                    %error,
                    tool = %call.tool,
                    "failed to cancel the rate limit reservation"
                );
            }
        }
        None => {
            record_tool_audit(db, state, call, ToolDecision::Deny, None, 0, Some(rule_cmd)).await;
        }
    }
}

async fn record_tool_audit(
    db: &DbHandle,
    state: &ActiveRunState,
    call: &ToolCall<'_>,
    decision: ToolDecision,
    exit_code: Option<i32>,
    duration_ms: i64,
    rule_cmd: Option<&str>,
) {
    let audit = NewToolAudit {
        agent_id: state.agent_id.clone(),
        run_id: Some(state.run_id.clone()),
        tool_name: call.tool.to_string(),
        argv_json: call.argv_json.to_string(),
        decision,
        exit_code,
        duration_ms,
        rule_cmd: rule_cmd.map(ToString::to_string),
    };

    if let Err(error) = db.record_tool_audit(audit).await {
        tracing::warn!(
            %error,
            tool = call.tool,
            "failed to record the tool audit"
        );
    }
}

fn policy_denied(reason: &str) -> IpcResponse {
    IpcResponse::ok(json!({"outcome": "policy_denied", "reason": reason}))
}

fn unauthorized() -> IpcResponse {
    IpcResponse::err("unauthorized", "invalid or expired run_token")
}

fn db_error(error: DbError) -> IpcResponse {
    IpcResponse::err("db_error", error.to_string())
}

fn build_schedule_payload(
    payload_json: Option<String>,
    reason: &str,
) -> Result<String, IpcResponse> {
    let payload = match payload_json {
        Some(raw) => {
            if raw.len() > MAX_SCHEDULE_PAYLOAD_BYTES {
                return Err(invalid_payload_size());
            }
            let value: serde_json::Value = serde_json::from_str(&raw).map_err(|error| {
                IpcResponse::err("invalid_payload", format!("invalid JSON payload: {error}"))
            })?;
            match value {
                serde_json::Value::Object(mut map) => {
                    if !reason.trim().is_empty() && !map.contains_key("reason") {
                        map.insert("reason".to_string(), json!(reason));
                    }
                    serde_json::Value::Object(map).to_string()
                }
                other => other.to_string(),
            }
        }
        None => json!({"reason": reason}).to_string(),
    };

    if payload.len() > MAX_SCHEDULE_PAYLOAD_BYTES {
        return Err(invalid_payload_size());
    }
    Ok(payload)
}

fn invalid_payload_size() -> IpcResponse {
    IpcResponse::err(
        "invalid_payload",
        format!("payload exceeds {MAX_SCHEDULE_PAYLOAD_BYTES} bytes"),
    )
}

fn ttl_expiry(ttl_secs: Option<u64>, now_ms: i64) -> Result<Option<i64>, &'static str> {
    let Some(ttl_secs) = ttl_secs else {
        return Ok(None);
    };
    let delta_ms = ttl_secs
        .checked_mul(1_000)
        .and_then(|value| i64::try_from(value).ok())
        .ok_or("ttl exceeds the limit")?;
    let expires_at = now_ms
        .checked_add(delta_ms)
        .ok_or("ttl exceeds the timestamp")?;
    Ok(Some(expires_at))
}

fn delay_to_epoch_ms(delay_secs: u64, now_ms: i64) -> Option<i64> {
    let delta_ms = delay_secs
        .checked_mul(1_000)
        .and_then(|value| i64::try_from(value).ok())?;
    now_ms.checked_add(delta_ms)
}

fn clean_summary(summary: &str) -> String {
    summary
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .chars()
        .take(MAX_SUMMARY_CHARS)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{HashMap, HashSet};

    use kairo_core::NewEvent;

    fn state() -> ActiveRunState {
        ActiveRunState {
            run_id: "run_1".to_string(),
            agent_id: "agent-a".to_string(),
            entity_id: Some("lead:1".to_string()),
            wakeup_depth: 0,
            max_wakeups_chain: 2,
            finish_handoff: None,
            is_session: false,
            event_id: None,
            lock_key: None,
            lease_ms: 60_000,
            leased_until: 0,
        }
    }

    fn state_for(agent_id: &str, run_id: &str) -> ActiveRunState {
        ActiveRunState {
            run_id: run_id.to_string(),
            agent_id: agent_id.to_string(),
            entity_id: None,
            wakeup_depth: 0,
            max_wakeups_chain: 3,
            finish_handoff: None,
            is_session: false,
            event_id: None,
            lock_key: None,
            lease_ms: 60_000,
            leased_until: 0,
        }
    }

    fn ok_data(response: IpcResponse) -> serde_json::Value {
        match response {
            IpcResponse::Ok { data } => data,
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn error_code(response: IpcResponse) -> String {
        match response {
            IpcResponse::Err { code, .. } => code,
            other => panic!("unexpected response: {other:?}"),
        }
    }

    fn handler(
        db: DbHandle,
        registry: ActiveRunRegistry,
        paths: KairoPaths,
        agents: Arc<HashMap<String, AgentConfig>>,
    ) -> DaemonIpcHandler {
        let (_shutdown_tx, shutdown_rx) = watch::channel(false);
        DaemonIpcHandler::new(
            db,
            registry,
            paths,
            agents,
            4096,
            Arc::new(Notify::new()),
            shutdown_rx,
        )
    }

    #[test]
    fn registry_registers_reads_finishes_and_revokes() {
        let registry = ActiveRunRegistry::default();
        registry.register("rt_1".to_string(), state());

        let loaded = registry.get("rt_1").expect("registered run");
        assert_eq!(loaded.run_id, "run_1");
        assert!(loaded.finish_handoff.is_none());

        assert!(registry.record_finish(
            "rt_1",
            RunFinishHandoff {
                status: RunStatus::Waiting,
                summary: "waiting".to_string(),
            }
        ));
        let loaded = registry.get("rt_1").expect("registered run");
        assert_eq!(
            loaded
                .finish_handoff
                .as_ref()
                .map(|handoff| &handoff.status),
            Some(&RunStatus::Waiting)
        );

        assert!(!registry.record_finish(
            "rt_missing",
            RunFinishHandoff {
                status: RunStatus::Done,
                summary: "x".to_string(),
            }
        ));

        let revoked = registry.revoke("rt_1").expect("revoked token");
        assert_eq!(revoked.run_id, "run_1");
        assert!(registry.get("rt_1").is_none());
        assert!(registry.revoke("rt_1").is_none());
    }

    #[test]
    fn registry_has_active_session_per_agent() {
        let registry = ActiveRunRegistry::default();
        let mut session_state = state();
        session_state.is_session = true;
        session_state.leased_until = 1_000;
        registry.register("rt_1".to_string(), session_state);

        assert!(registry.has_active_session_for_agent("agent-a", 999));
        assert!(!registry.has_active_session_for_agent("agent-b", 999));
        assert!(!registry.has_active_session_for_agent("agent-a", 1_000));
        assert!(
            registry.get("rt_1").is_none(),
            "expired session must be pruned"
        );
    }

    #[test]
    fn revoke_token_on_drop_cleans_registry() {
        let registry = ActiveRunRegistry::default();
        registry.register("rt_2".to_string(), state());

        {
            let _guard = RevokeTokenOnDrop::new(registry.clone(), "rt_2".to_string());
            assert!(registry.get("rt_2").is_some());
        }

        assert!(registry.get("rt_2").is_none());
    }

    #[test]
    fn summary_is_cleaned_and_limited() {
        let long = format!("  line   with\nspaces {}  ", "x".repeat(400));
        let summary = clean_summary(&long);

        assert_eq!(summary.chars().count(), MAX_SUMMARY_CHARS);
        assert!(!summary.contains("  "));
        assert!(!summary.contains('\n'));
    }

    #[test]
    fn schedule_payload_merges_reason_and_enforces_limit() {
        let payload = build_schedule_payload(None, "reason").expect("payload with reason");
        let value: serde_json::Value = serde_json::from_str(&payload).expect("json");
        assert_eq!(value["reason"], json!("reason"));

        let payload = build_schedule_payload(Some(r#"{"type":"x"}"#.to_string()), "reason")
            .expect("object payload");
        let value: serde_json::Value = serde_json::from_str(&payload).expect("json");
        assert_eq!(value["type"], json!("x"));
        assert_eq!(value["reason"], json!("reason"));

        let payload = build_schedule_payload(Some(r#"{"reason":"original"}"#.to_string()), "new")
            .expect("payload with existing reason");
        let value: serde_json::Value = serde_json::from_str(&payload).expect("json");
        assert_eq!(value["reason"], json!("original"));

        let too_large = format!(
            "{{\"data\":\"{}\"}}",
            "x".repeat(MAX_SCHEDULE_PAYLOAD_BYTES)
        );
        let error =
            build_schedule_payload(Some(too_large), "reason").expect_err("large payload must fail");
        assert_eq!(error_code(error), "invalid_payload");
    }

    #[tokio::test]
    async fn agent_isolation_for_memories_and_schedules() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("k.db"))
            .await
            .expect("open database");
        let now = now_epoch_ms();

        for (agent_id, dedup, entity_id) in [
            ("agent-a", "isolation-a", "entity-a"),
            ("agent-b", "isolation-b", "entity-b"),
        ] {
            db.emit_event(NewEvent {
                agent_id: agent_id.to_string(),
                event_type: "message".to_string(),
                entity_id: Some(entity_id.to_string()),
                dedup_key: Some(dedup.to_string()),
                payload_json: "{}".to_string(),
                priority: 50,
                wakeup_depth: 0,
                available_at: now,
            })
            .await
            .expect("emit isolation event");
        }

        let claimed_a = db
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim a")
            .expect("event a");
        let claimed_b = db
            .claim_next_event(now, 60_000, HashSet::new(), HashMap::new())
            .await
            .expect("claim b")
            .expect("event b");

        let registry = ActiveRunRegistry::default();
        registry.register("rt-a".to_string(), state_for("agent-a", &claimed_a.run_id));
        registry.register("rt-b".to_string(), state_for("agent-b", &claimed_b.run_id));
        let handler = handler(
            db,
            registry,
            KairoPaths::from_home(dir.path().join("home")),
            Arc::new(HashMap::new()),
        );

        let put = handler
            .handle(IpcRequest::MemPut {
                run_token: "rt-a".to_string(),
                entity_id: None,
                kind: kairo_core::MemoryKind::Fact,
                content: "agent a secret".to_string(),
                ttl_secs: None,
                confidence: None,
            })
            .await;
        let put_data = ok_data(put);
        assert!(put_data["id"]
            .as_str()
            .is_some_and(|id| id.starts_with("mem_")));

        let query_b = handler
            .handle(IpcRequest::MemQuery {
                run_token: "rt-b".to_string(),
                query: "secret".to_string(),
                entity_id: None,
                limit: 5,
            })
            .await;
        let query_data = ok_data(query_b);
        assert!(query_data["memories"].as_array().is_some_and(Vec::is_empty));

        let schedule_add = handler
            .handle(IpcRequest::ScheduleAdd {
                run_token: "rt-a".to_string(),
                delay_secs: Some(60),
                cron_expr: None,
                entity_id: None,
                event_type: "followup".to_string(),
                reason: "test".to_string(),
                payload_json: None,
            })
            .await;
        let schedule_data = ok_data(schedule_add);
        let schedule_id = schedule_data["id"]
            .as_str()
            .expect("schedule id")
            .to_string();

        let list_b = handler
            .handle(IpcRequest::ScheduleList {
                run_token: "rt-b".to_string(),
            })
            .await;
        let list_data = ok_data(list_b);
        assert!(list_data["schedules"].as_array().is_some_and(Vec::is_empty));

        let cancel_b = handler
            .handle(IpcRequest::ScheduleCancel {
                run_token: "rt-b".to_string(),
                schedule_id,
            })
            .await;
        assert_eq!(error_code(cancel_b), "not_found");
    }

    #[tokio::test]
    async fn schedule_cancel_rejects_operator_config_schedules() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("k.db"))
            .await
            .expect("open database");
        let registry = ActiveRunRegistry::default();
        registry.register("rt_1".to_string(), state());
        let handler = handler(
            db,
            registry,
            KairoPaths::from_home(dir.path().join("home")),
            Arc::new(HashMap::new()),
        );

        let response = handler
            .handle(IpcRequest::ScheduleCancel {
                run_token: "rt_1".to_string(),
                schedule_id: "cfg:agent-a:pulse".to_string(),
            })
            .await;

        assert_eq!(error_code(response), "forbidden");
    }

    fn agent_without_tools() -> AgentConfig {
        AgentConfig {
            agent: kairo_core::AgentIdentityConfig {
                id: "agent-a".to_string(),
                mode: kairo_core::AgentMode::Autonomous,
                workspace: std::path::PathBuf::from("/tmp/kairo-workspace"),
                skills: Vec::new(),
            },
            budget: kairo_core::BudgetConfig {
                max_usd_per_run: 1.0,
                max_usd_per_day: 10.0,
                max_wakeups_chain: 5,
                timeout_secs: 30,
                cooldown_secs: 0,
            },
            triage: None,
            session: None,
            runner: Some(kairo_core::AgentRunnerConfig {
                default: "cheap".to_string(),
                fallback: None,
                max_turns: 1,
            }),
            tools: HashMap::new(),
            policy: Vec::new(),
            hooks: kairo_core::HooksConfig::default(),
            schedules: Vec::new(),
        }
    }

    #[test]
    fn pruned_expired_session_token_reports_lease_expired() {
        let registry = ActiveRunRegistry::default();
        let mut expired = state();
        expired.is_session = true;
        expired.leased_until = 100;
        registry.register("rt_expired".to_string(), expired);

        assert!(!registry.has_active_session_for_agent("agent-a", 100));
        assert!(registry.get("rt_expired").is_none());
        assert!(registry.is_expired("rt_expired"));

        match missing_token_error(&registry, "rt_expired") {
            IpcResponse::Err { code, .. } => assert_eq!(code, "lease_expired"),
            other => panic!("expected lease_expired, got {other:?}"),
        }
        match missing_token_error(&registry, "rt_unknown") {
            IpcResponse::Err { code, .. } => assert_eq!(code, "unauthorized"),
            other => panic!("expected unauthorized, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn failed_tool_call_releases_the_reserved_rate_limit_quota() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("k.db");
        let db = DbHandle::open(&db_path).await.expect("open database");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        let state = state();
        let agent = agent_without_tools();
        let argv = vec!["ping".to_string()];
        let argv_json = r#"["ping"]"#.to_string();
        let call = ToolCall {
            tool: "my-tool",
            argv: &argv,
            argv_json: &argv_json,
        };

        let reservation = NewToolAudit {
            agent_id: state.agent_id.clone(),
            run_id: Some(state.run_id.clone()),
            tool_name: "my-tool".to_string(),
            argv_json: argv_json.clone(),
            decision: ToolDecision::Allow,
            exit_code: None,
            duration_ms: 0,
            rule_cmd: Some("my-tool *".to_string()),
        };
        let since_ms = now_epoch_ms() - 60_000;
        let audit_id = db
            .reserve_tool_call(reservation.clone(), "my-tool *".to_string(), 1, since_ms)
            .await
            .expect("reserve call")
            .expect("free quota");

        let response = execute_allowed_tool(
            &db,
            &paths,
            &agent,
            &state,
            &call,
            "my-tool *",
            Some(audit_id.clone()),
            4096,
        )
        .await;

        assert_eq!(ok_data(response)["outcome"], "policy_denied");

        let connection = rusqlite::Connection::open(&db_path).expect("open sqlite directly");
        let (decision, exit_code, rows): (String, Option<i32>, i64) = connection
            .query_row(
                "SELECT decision, exit_code, (SELECT COUNT(*) FROM tool_audit)
                 FROM tool_audit WHERE id = ?1",
                rusqlite::params![audit_id],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .expect("cancelled reservation exists");
        drop(connection);

        assert_eq!(decision, ToolDecision::Deny.as_str());
        assert_eq!(exit_code, None);
        assert_eq!(rows, 1, "the failure must not create a phantom allow");

        assert!(
            db.reserve_tool_call(reservation, "my-tool *".to_string(), 1, since_ms)
                .await
                .expect("reserve again")
                .is_some(),
            "the cancelled reservation must not consume the rule quota"
        );
    }
}
