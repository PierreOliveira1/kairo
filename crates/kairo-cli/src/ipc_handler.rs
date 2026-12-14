use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use kairo_core::{
    load_global_config, next_cron_epoch_ms, next_spec_epoch_ms, now_epoch_ms, utc_start_of_day_ms,
    AgentConfig, AgentMode, EventStatus, KairoPaths, RunCompletion, RunStatus, ScheduleSpec,
    ThreadStatus, DEFAULT_COALESCE_MAX_EVENTS,
};
use kairo_db::{
    ClaimedEvent, DbError, DbHandle, NewMemory, NewSchedule, NewThread, SessionAttachment,
    ThreadUpdate,
};
use kairo_ipc::{IpcFuture, IpcHandler, IpcRequest, IpcResponse, MAX_WAIT_SECS};
use serde_json::json;
use tokio::sync::{watch, Notify};

use crate::daemon::{reload_agents_into, sync_all_config_sources, SharedAgents};
use crate::hooks::{dispatch_hook_best_effort, HookEvent};
use crate::prompt;

const MAX_MEMORY_CONTENT_CHARS: usize = 4096;
const MAX_SUMMARY_CHARS: usize = 300;
const MAX_SCHEDULE_PAYLOAD_BYTES: usize = 16 * 1024;
const DEFAULT_CONFIDENCE: f64 = 0.8;
const MAX_MEMORY_QUERY_LIMIT: usize = 50;
const MAX_EXPIRED_TOKENS: usize = 1024;
const MAX_SESSION_EVENT_RETRIES: u64 = 3;
const WAIT_POLL_INTERVAL: Duration = Duration::from_millis(200);

#[derive(Debug, Clone)]
pub struct ActiveRunState {
    pub run_id: String,
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub wakeup_depth: i64,
    pub max_wakeups_chain: u32,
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

    pub fn runs_needing_renewal(&self, now_ms: i64) -> Vec<(String, ActiveRunState)> {
        let guard = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard
            .iter()
            .filter(|(_, state)| {
                state.leased_until > now_ms
                    && state.leased_until.saturating_sub(now_ms) <= state.lease_ms / 2
            })
            .map(|(token, state)| (token.clone(), state.clone()))
            .collect()
    }

    pub fn active_run_id_for_agent(&self, agent_id: &str, now_ms: i64) -> Option<String> {
        let mut expired_tokens = Vec::new();
        let active = {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.retain(|token, state| {
                if state.leased_until <= now_ms {
                    expired_tokens.push(token.clone());
                    false
                } else {
                    true
                }
            });
            guard
                .values()
                .find(|state| state.agent_id == agent_id && state.leased_until > now_ms)
                .map(|state| state.run_id.clone())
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

    pub fn has_active_session_for_agent(&self, agent_id: &str, now_ms: i64) -> bool {
        let mut expired_tokens = Vec::new();
        let active = {
            let mut guard = self
                .inner
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            guard.retain(|token, state| {
                if state.leased_until <= now_ms {
                    expired_tokens.push(token.clone());
                    false
                } else {
                    true
                }
            });
            guard
                .values()
                .any(|state| state.agent_id == agent_id && state.leased_until > now_ms)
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

struct HandlerContext {
    db: DbHandle,
    registry: ActiveRunRegistry,
    paths: KairoPaths,
    agents: SharedAgents,
    ready_notify: Arc<Notify>,
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
}

pub struct DaemonIpcHandler {
    context: Arc<HandlerContext>,
}

impl DaemonIpcHandler {
    pub fn new(
        db: DbHandle,
        registry: ActiveRunRegistry,
        paths: KairoPaths,
        agents: SharedAgents,
        ready_notify: Arc<Notify>,
        shutdown_tx: watch::Sender<bool>,
    ) -> Self {
        let shutdown_rx = shutdown_tx.subscribe();
        Self {
            context: Arc::new(HandlerContext {
                db,
                registry,
                paths,
                agents,
                ready_notify,
                shutdown_tx,
                shutdown_rx,
            }),
        }
    }
}

impl HandlerContext {
    async fn handle_request(&self, req: IpcRequest) -> IpcResponse {
        match req {
            IpcRequest::Ping => IpcResponse::ok(json!({"pong": true})),
            IpcRequest::ReloadAgents => {
                let global = match load_global_config(&self.paths.config_file()) {
                    Ok(global) => global,
                    Err(error) => {
                        tracing::warn!(%error, "config.toml reload failed");
                        return IpcResponse::err("reload_failed", error.to_string());
                    }
                };
                match reload_agents_into(&self.paths, &self.db, &self.agents).await {
                    Ok(count) => match sync_all_config_sources(&self.db, &global.sources).await {
                        Ok(()) => IpcResponse::ok(json!({"reloaded": count})),
                        Err(error) => IpcResponse::err("reload_failed", error.to_string()),
                    },
                    Err(error) => IpcResponse::err("reload_failed", error.to_string()),
                }
            }
            IpcRequest::Shutdown => {
                let _ = self.shutdown_tx.send(true);
                IpcResponse::ok(json!({"stopping": true}))
            }
            IpcRequest::AttachSession {
                agent_id,
                session_pid,
                wake_cmd,
            } => {
                self.handle_attach_session(agent_id, session_pid, wake_cmd)
                    .await
            }
            IpcRequest::DetachSession { agent_id } => {
                match self.db.detach_session(agent_id.clone()).await {
                    Ok(removed) => IpcResponse::ok(json!({
                        "detached": removed,
                        "agent_id": agent_id,
                    })),
                    Err(error) => db_error(error),
                }
            }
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
                spec_json,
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

                let provided = usize::from(delay_secs.is_some())
                    + usize::from(cron_expr.is_some())
                    + usize::from(spec_json.is_some());
                if provided != 1 {
                    return IpcResponse::err(
                        "invalid_schedule",
                        "provide exactly one of delay_secs (> 0), cron_expr, or spec_json",
                    );
                }

                let now_ms = now_epoch_ms();
                let (next_run_at, cron_expr, spec_json) = match (delay_secs, cron_expr, spec_json) {
                    (Some(delay), None, None) if delay > 0 => {
                        let Some(next_run_at) = delay_to_epoch_ms(delay, now_ms) else {
                            return IpcResponse::err(
                                "invalid_delay",
                                "delay exceeds the timestamp limit",
                            );
                        };
                        (next_run_at, None, None)
                    }
                    (None, Some(expr), None) if !expr.trim().is_empty() => {
                        let next_run_at = match next_cron_epoch_ms(&expr, now_ms) {
                            Ok(next_run_at) => next_run_at,
                            Err(error) => {
                                return IpcResponse::err("invalid_cron", error.to_string());
                            }
                        };
                        (next_run_at, Some(expr), None)
                    }
                    (None, None, Some(raw)) => {
                        let spec: ScheduleSpec = match serde_json::from_str(&raw) {
                            Ok(spec) => spec,
                            Err(error) => {
                                return IpcResponse::err(
                                    "invalid_spec",
                                    format!("invalid schedule spec: {error}"),
                                );
                            }
                        };
                        let next_run_at = match next_spec_epoch_ms(&spec, now_ms) {
                            Ok(next_run_at) => next_run_at,
                            Err(error) => {
                                return IpcResponse::err("invalid_spec", error.to_string());
                            }
                        };
                        (next_run_at, None, Some(raw))
                    }
                    _ => {
                        return IpcResponse::err(
                            "invalid_schedule",
                            "provide exactly one of delay_secs (> 0), cron_expr, or spec_json",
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
                    spec_json,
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
            IpcRequest::ThreadAdd {
                run_token,
                title,
                priority,
                entity_id,
                next_step,
                notes,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };
                if title.trim().is_empty() {
                    return IpcResponse::err("invalid_title", "title is empty");
                }

                let thread = NewThread {
                    agent_id: state.agent_id,
                    title,
                    priority,
                    entity_id: entity_id.or(state.entity_id),
                    next_step,
                    notes,
                    now_ms: now_epoch_ms(),
                };

                match self.db.add_thread(thread).await {
                    Ok(id) => IpcResponse::ok(json!({"id": id})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ThreadUpdate {
                run_token,
                thread_id,
                title,
                status,
                priority,
                entity_id,
                next_step,
                notes,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                let update = ThreadUpdate {
                    agent_id: state.agent_id,
                    id: thread_id.clone(),
                    title,
                    status,
                    priority,
                    entity_id,
                    next_step,
                    notes,
                    now_ms: now_epoch_ms(),
                };

                match self.db.update_thread(update).await {
                    Ok(true) => IpcResponse::ok(json!({"id": thread_id, "updated": true})),
                    Ok(false) => {
                        IpcResponse::err("not_found", format!("thread '{thread_id}' not found"))
                    }
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ThreadClose {
                run_token,
                thread_id,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                match self
                    .db
                    .close_thread(state.agent_id, thread_id.clone(), now_epoch_ms())
                    .await
                {
                    Ok(true) => IpcResponse::ok(json!({"id": thread_id, "closed": true})),
                    Ok(false) => IpcResponse::err(
                        "not_found",
                        format!("thread '{thread_id}' not found or already closed"),
                    ),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::ThreadList {
                run_token,
                status,
                limit,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };
                let limit = limit.clamp(1, 100);

                match self
                    .db
                    .list_threads(Some(state.agent_id), status, limit)
                    .await
                {
                    Ok(threads) => IpcResponse::ok(json!({"threads": threads})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::WatchList {
                run_token,
                only_enabled,
            } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                match self
                    .db
                    .list_watchers(Some(state.agent_id), only_enabled)
                    .await
                {
                    Ok(watchers) => IpcResponse::ok(json!({"watchers": watchers})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::SourceList {
                run_token,
                only_enabled,
            } => {
                let _state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };

                match self.db.list_sources(only_enabled).await {
                    Ok(sources) => IpcResponse::ok(json!({"sources": sources})),
                    Err(error) => db_error(error),
                }
            }
            IpcRequest::DrainInbox { run_token } => {
                let state = match authorize_run(self, &run_token).await {
                    Ok(state) => state,
                    Err(response) => return response,
                };
                let max_events = self
                    .agents
                    .read()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get(&state.agent_id)
                    .map(|agent| agent.session.coalesce_max_events)
                    .unwrap_or(DEFAULT_COALESCE_MAX_EVENTS);

                match self
                    .db
                    .drain_inbox_events(
                        state.agent_id,
                        state.run_id,
                        state.entity_id,
                        max_events,
                        now_epoch_ms(),
                    )
                    .await
                {
                    Ok(events) => {
                        let count = events.len();
                        let text = prompt::format_inbox_events(&events);
                        let mut sanitized = events;
                        for event in &mut sanitized {
                            event.payload_json =
                                prompt::escape_untrusted_delimiters(&event.payload_json);
                            event.event_type = prompt::sanitize_inline(&event.event_type);
                            if let Some(entity_id) = event.entity_id.as_deref() {
                                event.entity_id = Some(prompt::sanitize_inline(entity_id));
                            }
                        }
                        IpcResponse::ok(json!({
                            "count": count,
                            "events": sanitized,
                            "text": text,
                        }))
                    }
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

                match renew_session_lease(self, &run_token, &state).await {
                    Ok(leased_until) => IpcResponse::ok(json!({
                        "run_id": state.run_id,
                        "leased_until": leased_until,
                    })),
                    Err(response) => response,
                }
            }
            IpcRequest::RunFinish {
                run_token,
                status,
                summary,
            } => self.handle_run_finish(run_token, status, summary).await,
        }
    }

    async fn handle_attach_session(
        &self,
        agent_id: String,
        session_pid: Option<i64>,
        wake_cmd: Option<String>,
    ) -> IpcResponse {
        let exists = self
            .agents
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .contains_key(&agent_id);
        let exists = if exists {
            true
        } else {
            let _ = reload_agents_into(&self.paths, &self.db, &self.agents).await;
            self.agents
                .read()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains_key(&agent_id)
        };
        if !exists {
            return IpcResponse::err(
                "unknown_agent",
                format!("agent '{agent_id}' is not configured"),
            );
        }

        let now_ms = now_epoch_ms();
        let attachment = SessionAttachment {
            agent_id: agent_id.clone(),
            session_pid,
            wake_cmd: wake_cmd.filter(|cmd| !cmd.trim().is_empty()),
            attached_at: now_ms,
            last_seen_at: now_ms,
        };
        match self.db.attach_session(attachment).await {
            Ok(()) => {
                self.ready_notify.notify_waiters();
                IpcResponse::ok(json!({
                    "attached": true,
                    "agent_id": agent_id,
                }))
            }
            Err(error) => db_error(error),
        }
    }

    async fn handle_claim_work(
        &self,
        agent_id: String,
        wait_secs: u64,
        previous_token: Option<String>,
    ) -> IpcResponse {
        let agent = self
            .agents
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&agent_id)
            .cloned();
        let Some(agent) = agent else {
            return IpcResponse::err(
                "unknown_agent",
                format!("agent '{agent_id}' is not configured"),
            );
        };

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
        let require_triaged = triage_enabled(&agent);
        let deadline = Instant::now() + Duration::from_secs(wait_secs);
        let mut shutdown_rx = self.shutdown_rx.clone();

        loop {
            let now_ms = now_epoch_ms();
            let mode = match effective_agent_mode(self, &agent).await {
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
                    agent.session.coalesce_max_events,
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
                        match self.handle_untriaged_claim(&agent, &claimed).await {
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
                    let open_threads =
                        match self.db.list_threads(Some(agent_id.clone()), None, 50).await {
                            Ok(threads) => threads
                                .into_iter()
                                .filter(|thread| thread.status != ThreadStatus::Done)
                                .take(20)
                                .collect(),
                            Err(error) => {
                                tracing::warn!(%error, agent_id, "failed to load open threads");
                                Vec::new()
                            }
                        };
                    let active_watchers =
                        match self.db.list_watchers(Some(agent_id.clone()), true).await {
                            Ok(watchers) => watchers,
                            Err(error) => {
                                tracing::warn!(%error, agent_id, "failed to load active watchers");
                                Vec::new()
                            }
                        };
                    let active_schedules =
                        match self.db.list_schedules(Some(agent_id.clone()), true).await {
                            Ok(schedules) => schedules,
                            Err(error) => {
                                tracing::warn!(%error, agent_id, "failed to load active schedules");
                                Vec::new()
                            }
                        };
                    let prompt = prompt::build_run_prompt(
                        &self.paths,
                        &agent,
                        &claimed.event,
                        &claimed.coalesced,
                        &memories,
                        &open_threads,
                        &active_watchers,
                        &active_schedules,
                    );
                    let coalesced_ids = claimed
                        .coalesced
                        .iter()
                        .map(|event| event.id.clone())
                        .collect::<Vec<_>>();
                    let coalesced_count = claimed.coalesced.len();
                    let run_token = kairo_core::new_run_token();
                    self.registry.register(
                        run_token.clone(),
                        ActiveRunState {
                            run_id: claimed.run_id.clone(),
                            agent_id: claimed.event.agent_id.clone(),
                            entity_id: claimed.event.entity_id.clone(),
                            wakeup_depth: claimed.event.wakeup_depth,
                            max_wakeups_chain: agent.budget.max_wakeups_chain,
                            event_id: Some(claimed.event.id.clone()),
                            lock_key: Some(claimed.lock_key.clone()),
                            lease_ms,
                            leased_until: now_ms.saturating_add(lease_ms),
                        },
                    );

                    let _ = self
                        .db
                        .touch_session_attachment(agent_id.clone(), now_ms)
                        .await;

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
                        "coalesced_event_ids": coalesced_ids,
                        "coalesced_count": coalesced_count,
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

        let workspace = crate::daemon::resolve_workspace(self.paths.home(), &agent.agent.workspace);
        if crate::daemon::workspace_exposes_kairo_internals(&workspace, &self.paths) {
            let message = format!(
                "workspace {} must not expose the Kairo home, sessions, or agents",
                workspace.display()
            );
            fail_claimed_run(self, claimed, &message).await?;
            dispatch_hook_best_effort(
                agent.hooks.on_run_failed.as_deref(),
                HookEvent::RunFailed,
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

        let agent = self
            .agents
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&state.agent_id)
            .cloned();
        if status == RunStatus::Escalated {
            if let Some(agent) = agent.as_ref() {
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

        let include_untriaged = agent.as_ref().is_some_and(|agent| !triage_enabled(agent));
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

fn triage_enabled(agent: &AgentConfig) -> bool {
    agent.triage.as_ref().is_some_and(|triage| triage.enabled)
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
    renew_session_lease(context, run_token, &state).await?;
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

    fn state() -> ActiveRunState {
        ActiveRunState {
            run_id: "run_1".to_string(),
            agent_id: "agent-a".to_string(),
            entity_id: Some("lead:1".to_string()),
            wakeup_depth: 0,
            max_wakeups_chain: 2,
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

    #[test]
    fn registry_registers_reads_and_revokes() {
        let registry = ActiveRunRegistry::default();
        registry.register("rt_1".to_string(), state());

        let loaded = registry.get("rt_1").expect("registered run");
        assert_eq!(loaded.run_id, "run_1");

        let revoked = registry.revoke("rt_1").expect("revoked token");
        assert_eq!(revoked.run_id, "run_1");
        assert!(registry.get("rt_1").is_none());
        assert!(registry.revoke("rt_1").is_none());
    }

    #[test]
    fn registry_reports_only_runs_in_the_renewal_window() {
        let registry = ActiveRunRegistry::default();
        let mut active = state();
        active.lease_ms = 1_000;
        active.leased_until = 1_100;
        registry.register("rt_active".to_string(), active);

        assert!(registry.runs_needing_renewal(100).is_empty());
        let renewals = registry.runs_needing_renewal(600);
        assert_eq!(renewals.len(), 1);
        assert_eq!(renewals[0].0, "rt_active");
        assert!(registry.runs_needing_renewal(1_100).is_empty());
    }

    #[test]
    fn registry_returns_the_active_run_for_an_agent() {
        let registry = ActiveRunRegistry::default();
        let mut active = state();
        active.leased_until = 1_000;
        registry.register("rt_active".to_string(), active);

        assert_eq!(
            registry.active_run_id_for_agent("agent-a", 999).as_deref(),
            Some("run_1")
        );
        assert_eq!(registry.active_run_id_for_agent("agent-a", 1_000), None);
        assert_eq!(registry.active_run_id_for_agent("agent-b", 999), None);
    }

    #[test]
    fn registry_prunes_expired_sessions_and_reports_lease_expired() {
        let registry = ActiveRunRegistry::default();
        let mut expired = state();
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
    async fn schedule_cancel_rejects_operator_config_schedules() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("k.db"))
            .await
            .expect("open database");
        let connection = rusqlite::Connection::open(dir.path().join("k.db")).expect("open sqlite");
        connection
            .execute(
                "INSERT INTO entity_locks (lock_key, holder_run_id, leased_until)
                 VALUES ('agent-a', 'run_1', ?1)",
                rusqlite::params![now_epoch_ms().saturating_add(60_000)],
            )
            .expect("seed session lock");
        drop(connection);
        let registry = ActiveRunRegistry::default();
        let mut session = state();
        session.lock_key = Some("agent-a".to_string());
        registry.register("rt_1".to_string(), session);
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let handler = DaemonIpcHandler::new(
            db,
            registry,
            KairoPaths::from_home(dir.path().join("home")),
            Arc::new(std::sync::RwLock::new(HashMap::new())),
            Arc::new(Notify::new()),
            shutdown_tx,
        );

        let response = handler
            .handle(IpcRequest::ScheduleCancel {
                run_token: "rt_1".to_string(),
                schedule_id: "cfg:agent-a:pulse".to_string(),
            })
            .await;

        assert_eq!(error_code(response), "forbidden");
    }

    #[tokio::test]
    async fn ping_returns_pong_without_a_token() {
        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("k.db"))
            .await
            .expect("open database");
        let (shutdown_tx, _shutdown_rx) = watch::channel(false);
        let handler = DaemonIpcHandler::new(
            db,
            ActiveRunRegistry::default(),
            KairoPaths::from_home(dir.path().join("home")),
            Arc::new(std::sync::RwLock::new(HashMap::new())),
            Arc::new(Notify::new()),
            shutdown_tx,
        );

        let response = handler.handle(IpcRequest::Ping).await;
        assert_eq!(ok_data(response)["pong"], json!(true));
    }
}
