//! Daemon loop: event claims, concurrent execution, and lease heartbeats.

use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    load_all_agents, load_global_config, load_runners_config, new_run_token, next_cron_epoch_ms,
    now_epoch_ms, utc_start_of_day_ms, AgentConfig, AgentMode, AgentRunnerConfig,
    AgentScheduleConfig, EventStatus, GlobalConfig, KairoPaths, RunCompletion, RunStatus,
    RunnerSpec, RunnersConfig, SessionDelivery,
};
use kairo_db::{ClaimedEvent, ConfigScheduleSync, DbError, DbHandle};
use kairo_ipc::IpcServer;
use kairo_runners::{execute_cli_runner, RunOutput, RunRequest};
use kairo_sandbox::{LandlockPolicy, RunSandbox};
use serde_json::json;
use tokio::sync::{watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::Instrument;

use crate::hooks::{dispatch_hook_best_effort, HookEvent};
use crate::hygiene::run_memory_hygiene;
use crate::ipc_handler::{ActiveRunRegistry, ActiveRunState, DaemonIpcHandler, RevokeTokenOnDrop};
use crate::prompt;
use crate::session;
use crate::triage::{run_triage, TriageOutcome};

const MAX_BACKOFF: Duration = Duration::from_secs(10);
const MAX_EVENT_RETRIES: u64 = 3;

struct AbortOnDrop(tokio::task::AbortHandle);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub struct Daemon {
    paths: KairoPaths,
    db: DbHandle,
    global: GlobalConfig,
    runners: RunnersConfig,
    agents: HashMap<String, AgentConfig>,
    registry: ActiveRunRegistry,
    kairo_bin: PathBuf,
    ready_notify: Arc<Notify>,
    last_wake_at: Arc<Mutex<HashMap<String, i64>>>,
    in_flight_wakes: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl Daemon {
    pub async fn load(paths: KairoPaths) -> anyhow::Result<Self> {
        let absolute_home = std::path::absolute(paths.home())
            .with_context(|| format!("resolve absolute home {}", paths.home().display()))?;
        let paths = KairoPaths::from_home(absolute_home);

        let global = load_global_config(&paths.config_file())
            .with_context(|| format!("load {}", paths.config_file().display()))?;
        let runners = load_runners_config(&paths.runners_file())
            .with_context(|| format!("load {}", paths.runners_file().display()))?;
        let agent_list = load_all_agents(&paths.agents_dir()).context("load agents")?;

        let mut agents = HashMap::new();
        for agent in agent_list {
            let id = agent.agent.id.clone();
            if agents.insert(id.clone(), agent).is_some() {
                bail!("duplicate agent id: {id}");
            }
        }

        let db = DbHandle::open(&paths.db_file())
            .await
            .context("open the Kairo database")?;
        let kairo_bin = default_kairo_bin()?;

        Ok(Self {
            paths,
            db,
            global,
            runners,
            agents,
            registry: ActiveRunRegistry::default(),
            kairo_bin,
            ready_notify: Arc::new(Notify::new()),
            last_wake_at: Arc::new(Mutex::new(HashMap::new())),
            in_flight_wakes: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    pub fn with_kairo_bin(mut self, bin: PathBuf) -> Self {
        self.kairo_bin = bin;
        self
    }

    pub async fn run_once(&self) -> anyhow::Result<usize> {
        let (shutdown, server) = self.start_ipc_server()?;
        let result = self.run_once_with_ipc().await;
        let _ = shutdown.send(true);
        if let Err(error) = server.await {
            tracing::error!(%error, "IPC server task failed");
        }
        result
    }

    async fn run_once_with_ipc(&self) -> anyhow::Result<usize> {
        self.sync_all_config_schedules().await?;
        self.db
            .fire_due_schedules(now_epoch_ms())
            .await
            .context("fire due schedules")?;

        let context = Arc::new(self.execution_context());
        let semaphore = Arc::new(Semaphore::new(self.max_concurrency()));
        let paused_agents = self.paused_agents().await?;
        let runner_by_agent = self.runner_by_agent();
        let mut workers = JoinSet::new();
        let mut executed = 0;

        loop {
            let permit = Arc::clone(&semaphore)
                .acquire_owned()
                .await
                .context("daemon semaphore unavailable")?;

            let claimed = self
                .db
                .claim_next_event(
                    now_epoch_ms(),
                    lease_millis(&self.global),
                    paused_agents.clone(),
                    runner_by_agent.clone(),
                )
                .await
                .context("claim event")?;

            let Some(claimed) = claimed else {
                break;
            };
            executed += 1;
            let _ = workers.spawn(run_claimed(Arc::clone(&context), claimed, permit));
        }

        self.wake_ready_agents(&paused_agents).await;

        while let Some(result) = workers.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error, "daemon worker failed");
            }
        }
        self.drain_in_flight_wakes().await;

        Ok(executed)
    }

    fn start_ipc_server(&self) -> anyhow::Result<(watch::Sender<bool>, JoinHandle<()>)> {
        let socket_path = self.paths.socket_file();
        let server = IpcServer::bind(&socket_path)
            .with_context(|| format!("bind IPC socket {}", socket_path.display()))?;
        let (shutdown, shutdown_rx) = watch::channel(false);
        let handler = Arc::new(DaemonIpcHandler::new(
            self.db.clone(),
            self.registry.clone(),
            self.paths.clone(),
            Arc::new(self.agents.clone()),
            self.global.daemon.max_tool_output_bytes,
            Arc::clone(&self.ready_notify),
            shutdown_rx.clone(),
        ));
        let handle = tokio::spawn(async move {
            if let Err(error) = server.serve(handler, shutdown_rx).await {
                tracing::error!(%error, "IPC server stopped with an error");
            }
        });
        Ok((shutdown, handle))
    }

    pub async fn run_forever(&self) -> anyhow::Result<()> {
        self.sync_all_config_schedules().await?;
        let (shutdown_ipc, ipc_server) = self.start_ipc_server()?;
        let context = Arc::new(self.execution_context());
        let semaphore = Arc::new(Semaphore::new(self.max_concurrency()));
        let base_interval = Duration::from_millis(self.global.daemon.poll_interval_ms.max(1));
        let mut next_sleep = base_interval;
        let mut next_hygiene_at = self.next_hygiene_at();
        let mut hygiene_task: Option<JoinHandle<()>> = None;
        let mut shutdown = Box::pin(shutdown_signal());
        let mut workers = JoinSet::new();

        loop {
            tokio::select! {
                _ = &mut shutdown => {
                    tracing::info!("shutdown signal received");
                    break;
                }
                _ = tokio::time::sleep(next_sleep) => {}
            }

            let mut cycle_ok = true;

            if let Err(error) = self.db.fire_due_schedules(now_epoch_ms()).await {
                tracing::error!(%error, "failed to fire schedules; retrying");
                cycle_ok = false;
            }

            let paused_agents = match self.paused_agents().await {
                Ok(paused_agents) => Some(paused_agents),
                Err(error) => {
                    tracing::error!(%error, "failed to read agent modes; retrying");
                    cycle_ok = false;
                    None
                }
            };

            if let Some(due_at) = next_hygiene_at {
                if now_epoch_ms() >= due_at {
                    let mut free = true;
                    if let Some(task) = hygiene_task.take() {
                        if task.is_finished() {
                            if let Err(error) = task.await {
                                tracing::warn!(%error, "previous hygiene task failed");
                            }
                        } else {
                            tracing::warn!(
                                "previous hygiene cycle is still running; skipping this trigger"
                            );
                            hygiene_task = Some(task);
                            free = false;
                        }
                    }

                    if free {
                        if let Some(paused) = paused_agents.as_ref() {
                            hygiene_task = Some(tokio::spawn(run_hygiene_cycle(
                                self.paths.clone(),
                                self.db.clone(),
                                self.global.clone(),
                                self.runners.clone(),
                                Arc::new(self.agents.clone()),
                                paused.clone(),
                            )));
                        }
                    }

                    next_hygiene_at = self.next_hygiene_at();
                }
            }

            if let Some(paused_agents) = paused_agents {
                let runner_by_agent = self.runner_by_agent();

                loop {
                    let Ok(permit) = Arc::clone(&semaphore).try_acquire_owned() else {
                        break;
                    };

                    match self
                        .db
                        .claim_next_event(
                            now_epoch_ms(),
                            lease_millis(&self.global),
                            paused_agents.clone(),
                            runner_by_agent.clone(),
                        )
                        .await
                    {
                        Ok(Some(claimed)) => {
                            let _ =
                                workers.spawn(run_claimed(Arc::clone(&context), claimed, permit));
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tracing::error!(%error, "failed to claim event; retrying");
                            cycle_ok = false;
                            break;
                        }
                    }
                }

                self.wake_ready_agents(&paused_agents).await;
            }

            while let Some(result) = workers.try_join_next() {
                if let Err(error) = result {
                    tracing::error!(%error, "daemon worker failed");
                }
            }

            next_sleep = if cycle_ok {
                base_interval
            } else {
                next_sleep.saturating_mul(2).min(MAX_BACKOFF)
            };
        }

        while let Some(result) = workers.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error, "daemon worker failed");
            }
        }
        self.abort_in_flight_wakes().await;

        if let Some(task) = hygiene_task.take() {
            if let Err(error) = task.await {
                tracing::warn!(%error, "hygiene task failed during shutdown");
            }
        }

        let _ = shutdown_ipc.send(true);
        if let Err(error) = ipc_server.await {
            tracing::error!(%error, "IPC server task failed");
        }

        Ok(())
    }

    async fn sync_all_config_schedules(&self) -> anyhow::Result<()> {
        let now_ms = now_epoch_ms();
        for (agent_id, agent) in &self.agents {
            let mut schedules = Vec::with_capacity(agent.schedules.len());
            for schedule in &agent.schedules {
                let next_run_at =
                    next_cron_epoch_ms(&schedule.cron, now_ms).with_context(|| {
                        format!(
                            "compute the next run for schedule '{}' of agent '{agent_id}'",
                            schedule.id
                        )
                    })?;
                let payload_json = config_schedule_payload(schedule).with_context(|| {
                    format!(
                        "build the payload for schedule '{}' of agent '{agent_id}'",
                        schedule.id
                    )
                })?;
                schedules.push(ConfigScheduleSync {
                    id: format!("cfg:{agent_id}:{}", schedule.id),
                    entity_id: schedule.entity.clone(),
                    cron_expr: schedule.cron.clone(),
                    next_run_at,
                    event_type: schedule.event_type.clone(),
                    payload_json,
                    enabled: schedule.enabled,
                });
            }
            self.db
                .sync_config_schedules(agent_id.clone(), schedules, now_ms)
                .await
                .with_context(|| format!("sync config schedules for agent '{agent_id}'"))?;
        }

        let active_agents: HashSet<String> = self.agents.keys().cloned().collect();
        self.db
            .disable_orphan_config_schedules(active_agents)
            .await
            .context("disable config schedules for removed agents")?;
        Ok(())
    }

    fn execution_context(&self) -> ExecutionContext {
        ExecutionContext {
            paths: self.paths.clone(),
            db: self.db.clone(),
            global: self.global.clone(),
            runners: self.runners.clone(),
            agents: Arc::new(self.agents.clone()),
            registry: self.registry.clone(),
            kairo_bin: self.kairo_bin.clone(),
            ready_notify: Arc::clone(&self.ready_notify),
            last_wake_at: Arc::clone(&self.last_wake_at),
            in_flight_wakes: Arc::clone(&self.in_flight_wakes),
        }
    }

    fn next_hygiene_at(&self) -> Option<i64> {
        let expr = self.global.daemon.hygiene_cron.as_deref()?;
        match next_cron_epoch_ms(expr, now_epoch_ms()) {
            Ok(next) => Some(next),
            Err(error) => {
                tracing::warn!(%error, "invalid hygiene cron; routine disabled");
                None
            }
        }
    }

    async fn paused_agents(&self) -> anyhow::Result<HashSet<String>> {
        let overrides = self
            .db
            .get_agent_modes()
            .await
            .context("read agent modes")?;

        let mut paused = HashSet::new();
        for (agent_id, config) in &self.agents {
            let mode = overrides
                .get(agent_id)
                .copied()
                .unwrap_or(config.agent.mode);
            if mode == AgentMode::Paused {
                paused.insert(agent_id.clone());
            }
        }
        for (agent_id, mode) in overrides {
            if mode == AgentMode::Paused {
                paused.insert(agent_id);
            }
        }
        Ok(paused)
    }

    fn runner_by_agent(&self) -> HashMap<String, String> {
        self.agents
            .iter()
            .map(|(agent_id, config)| (agent_id.clone(), runner_name_for_agent(config)))
            .collect()
    }

    fn max_concurrency(&self) -> usize {
        self.global.daemon.max_concurrent_runs.max(1)
    }

    async fn wake_ready_agents(&self, paused_agents: &HashSet<String>) {
        let now_ms = now_epoch_ms();
        for (agent_id, agent) in &self.agents {
            if paused_agents.contains(agent_id)
                || agent.effective_delivery() != SessionDelivery::Wake
            {
                continue;
            }
            maybe_wake_agent(
                &self.paths,
                &self.db,
                &self.registry,
                &self.last_wake_at,
                &self.in_flight_wakes,
                agent_id,
                agent,
                now_ms,
            )
            .await;
        }
    }

    async fn drain_in_flight_wakes(&self) {
        let handles = {
            let mut guard = self.in_flight_wakes.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in handles {
            let _ = handle.await;
        }
    }

    async fn abort_in_flight_wakes(&self) {
        let handles = {
            let mut guard = self.in_flight_wakes.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }
    }
}

#[derive(Clone)]
struct ExecutionContext {
    paths: KairoPaths,
    db: DbHandle,
    global: GlobalConfig,
    runners: RunnersConfig,
    agents: Arc<HashMap<String, AgentConfig>>,
    registry: ActiveRunRegistry,
    kairo_bin: PathBuf,
    ready_notify: Arc<Notify>,
    last_wake_at: Arc<Mutex<HashMap<String, i64>>>,
    in_flight_wakes: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl ExecutionContext {
    async fn execute(&self, claimed: ClaimedEvent) -> anyhow::Result<()> {
        let run_id = claimed.run_id.clone();
        let agent_id = claimed.event.agent_id.clone();
        let span = tracing::info_span!("kairo_run", run_id = %run_id, agent_id = %agent_id);
        self.execute_inner(claimed).instrument(span).await
    }

    async fn execute_inner(&self, claimed: ClaimedEvent) -> anyhow::Result<()> {
        let ClaimedEvent {
            event,
            run_id,
            lock_key,
        } = claimed;

        let Some(agent) = self.agents.get(&event.agent_id) else {
            let message = format!("agent '{}' is not configured", event.agent_id);
            return self
                .fail_run(&run_id, &event.id, &lock_key, None, message)
                .await;
        };

        let run_token = new_run_token();
        self.registry.register(
            run_token.clone(),
            ActiveRunState {
                run_id: run_id.clone(),
                agent_id: event.agent_id.clone(),
                entity_id: event.entity_id.clone(),
                wakeup_depth: event.wakeup_depth,
                max_wakeups_chain: agent.budget.max_wakeups_chain,
                finish_handoff: None,
                is_session: false,
                event_id: Some(event.id.clone()),
                lock_key: Some(lock_key.clone()),
                lease_ms: lease_millis(&self.global),
                leased_until: 0,
            },
        );
        let _token_guard = RevokeTokenOnDrop::new(self.registry.clone(), run_token.clone());

        if event.wakeup_depth > i64::from(agent.budget.max_wakeups_chain) {
            let message = format!(
                "wakeup_depth {} exceeds max_wakeups_chain {}",
                event.wakeup_depth, agent.budget.max_wakeups_chain
            );
            self.fail_run(&run_id, &event.id, &lock_key, Some(agent), message.clone())
                .await?;
            dispatch_hook_best_effort(
                agent.hooks.on_escalation.as_deref(),
                HookEvent::Escalation,
                json!({
                    "agent_id": &event.agent_id,
                    "run_id": &run_id,
                    "reason": message,
                }),
            )
            .await;
            return Ok(());
        }

        let failed_runs = self
            .db
            .count_event_failed_runs(event.id.clone())
            .await
            .context("count event failures")?;
        if failed_runs >= MAX_EVENT_RETRIES {
            let message = format!("event exceeded the {MAX_EVENT_RETRIES} attempt limit");
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        }

        let now_ms = now_epoch_ms();
        let spent_today = self
            .db
            .sum_agent_cost_since(event.agent_id.clone(), utc_start_of_day_ms(now_ms))
            .await
            .context("sum the agent daily cost")?;
        if spent_today >= agent.budget.max_usd_per_day {
            dispatch_hook_best_effort(
                agent.hooks.on_budget_exceeded.as_deref(),
                HookEvent::BudgetExceeded,
                json!({
                    "agent_id": &event.agent_id,
                    "run_id": &run_id,
                    "scope": "daily",
                    "spent_usd": spent_today,
                    "limit_usd": agent.budget.max_usd_per_day,
                }),
            )
            .await;

            let next_day_ms = utc_start_of_day_ms(now_ms).saturating_add(86_400_000);
            let completion = completion_for_triage(
                RunStatus::Waiting,
                EventStatus::Pending,
                "daily budget exceeded".to_string(),
                now_ms,
            );
            return self
                .defer_claimed(run_id, event.id, lock_key, next_day_ms, completion)
                .await;
        }

        let workspace = resolve_workspace(self.paths.home(), &agent.agent.workspace);
        if let Err(error) = tokio::fs::create_dir_all(&workspace).await {
            let message = format!(
                "failed to create workspace {}: {error}",
                workspace.display()
            );
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        }

        if workspace_exposes_kairo_internals(&workspace, &self.paths) {
            let message = format!(
                "workspace {} must not be the Kairo home, a parent directory, sessions, or agents",
                workspace.display()
            );
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        }

        if agent.budget.cooldown_secs > 0 {
            let cooldown_ms =
                i64::try_from(agent.budget.cooldown_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
            let last = self
                .db
                .last_entity_run_started_at(
                    event.agent_id.clone(),
                    event.entity_id.clone(),
                    Some(run_id.clone()),
                )
                .await
                .context("read the entity cooldown")?;

            if let Some(last_ms) = last {
                let available_at = last_ms.saturating_add(cooldown_ms);
                if available_at > now_ms {
                    let completion = completion_for_triage(
                        RunStatus::Waiting,
                        EventStatus::Pending,
                        "cooldown active".to_string(),
                        now_ms,
                    );
                    return self
                        .defer_claimed(run_id, event.id, lock_key, available_at, completion)
                        .await;
                }
            }
        }

        let mut heartbeat = tokio::spawn(heartbeat_loop(
            self.db.clone(),
            lock_key.clone(),
            run_id.clone(),
            Duration::from_secs(self.global.daemon.heartbeat_secs.max(1)),
            lease_millis(&self.global),
        ));
        let _heartbeat_guard = AbortOnDrop(heartbeat.abort_handle());

        let triage_outcome = tokio::select! {
            result = run_triage(
                &self.paths,
                &self.db,
                &self.runners,
                agent,
                &event,
                &workspace,
            ) => result.context("run event triage")?,
            _ = &mut heartbeat => {
                tracing::warn!(%run_id, "lease lost during triage; aborting worker");
                return Ok(());
            }
        };

        let delivery = agent.effective_delivery();
        let mut suggested_runner: Option<String> = None;
        match triage_outcome {
            Some(TriageOutcome::Ignore { reason }) => {
                let completion = completion_for_triage(
                    RunStatus::Done,
                    EventStatus::Ignored,
                    reason,
                    now_epoch_ms(),
                );
                self.persist_completion(run_id, Some(event.id), lock_key, completion)
                    .await?;
                return Ok(());
            }
            Some(TriageOutcome::Defer {
                defer_minutes,
                reason,
            }) => {
                let now = now_epoch_ms();
                let delta = i64::try_from(defer_minutes)
                    .unwrap_or(1_440)
                    .saturating_mul(60_000);
                let completion =
                    completion_for_triage(RunStatus::Waiting, EventStatus::Pending, reason, now);
                return self
                    .defer_claimed(
                        run_id,
                        event.id,
                        lock_key,
                        now.saturating_add(delta),
                        completion,
                    )
                    .await;
            }
            Some(TriageOutcome::ExecuteFast { summary }) => {
                let completion = completion_for_triage(
                    RunStatus::Done,
                    EventStatus::Done,
                    summary,
                    now_epoch_ms(),
                );
                self.persist_completion(run_id, Some(event.id), lock_key, completion)
                    .await?;
                return Ok(());
            }
            Some(TriageOutcome::Escalate {
                runner_name: suggested,
                ..
            }) => {
                suggested_runner = Some(suggested);
            }
            None => {}
        }

        if delivery != SessionDelivery::Cli {
            match self
                .db
                .mark_event_ready_for_session(
                    run_id.clone(),
                    event.id.clone(),
                    lock_key.clone(),
                    now_epoch_ms(),
                    "ready for session".to_string(),
                )
                .await
            {
                Ok(()) => {}
                Err(DbError::LeaseLost { run_id }) => {
                    tracing::warn!(%run_id, "lease lost while marking the event ready");
                }
                Err(error) => {
                    return Err(anyhow::Error::new(error)).context("mark event ready for session");
                }
            }

            self.ready_notify.notify_waiters();

            if delivery == SessionDelivery::Wake {
                maybe_wake_agent(
                    &self.paths,
                    &self.db,
                    &self.registry,
                    &self.last_wake_at,
                    &self.in_flight_wakes,
                    &event.agent_id,
                    agent,
                    now_epoch_ms(),
                )
                .await;
            }

            return Ok(());
        }

        let Some(runner_cfg) = agent.runner.as_ref() else {
            let message = "session delivery cli requires a [runner] block".to_string();
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        };
        let runner_name = suggested_runner
            .as_deref()
            .map(|suggested| authorized_runner_name(runner_cfg, suggested))
            .unwrap_or_else(|| runner_cfg.default.clone());

        let Some(RunnerSpec::Cli {
            command,
            args,
            usage_parser,
            env_passthrough,
        }) = self.runners.runners.get(&runner_name)
        else {
            let message = format!("runner '{runner_name}' was not found or is not a cli runner");
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        };

        let runner_command = match RunSandbox::resolve_command_path(command) {
            Ok(path) => path,
            Err(error) => {
                let message = format!("runner '{runner_name}' was not found: {error}");
                return self
                    .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                    .await;
            }
        };
        let Some(runner_command) = runner_command.to_str() else {
            let message = format!("runner path '{runner_name}' is not UTF-8");
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                .await;
        };

        let tool_names: Vec<String> = agent.tools.keys().cloned().collect();
        let sandbox = match RunSandbox::prepare(
            &self.paths.run_tmp_dir(&run_id),
            &self.kairo_bin,
            &tool_names,
            &workspace,
        ) {
            Ok(sandbox) => sandbox,
            Err(error) => {
                let message = format!("failed to prepare the run sandbox: {error}");
                return self
                    .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                    .await;
            }
        };

        let recent_memories = match self
            .db
            .recent_memories(
                event.agent_id.clone(),
                event.entity_id.clone(),
                5,
                now_epoch_ms(),
            )
            .await
        {
            Ok(memories) => memories,
            Err(error) => {
                tracing::warn!(%error, %run_id, "failed to load recent memories");
                Vec::new()
            }
        };

        let landlock_policy = LandlockPolicy::for_agent(
            &workspace,
            sandbox.run_tmp_dir(),
            &landlock_extra_read_paths(&self.paths, agent, runner_command, &self.kairo_bin),
        );

        let request = RunRequest {
            run_id: run_id.clone(),
            agent_id: event.agent_id.clone(),
            prompt: prompt::build_run_prompt(&self.paths, agent, &event, &recent_memories),
            working_dir: workspace,
            env: sandbox.build_agent_env(
                &event.agent_id,
                &run_id,
                &run_token,
                &self.paths.socket_file(),
            ),
            env_clear: true,
            max_turns: runner_cfg.max_turns,
            timeout_secs: agent.budget.timeout_secs,
            landlock_policy: Some(landlock_policy),
        };

        let output = tokio::select! {
            result = execute_cli_runner(runner_command, args, *usage_parser, env_passthrough, &request) => {
                heartbeat.abort();
                let _ = heartbeat.await;
                result
            }
            _ = &mut heartbeat => {
                tracing::warn!(%run_id, "lease lost during execution; aborting runner");
                return Ok(());
            }
        };

        let output = match output {
            Ok(output) => output,
            Err(error) => {
                let message = format!("runner failed: {error}");
                return self
                    .fail_run(&run_id, &event.id, &lock_key, Some(agent), message)
                    .await;
            }
        };

        let handoff = self
            .registry
            .revoke(&run_token)
            .and_then(|state| state.finish_handoff);

        let mut completion = completion_from_output(&output, now_epoch_ms());
        if !output.timed_out && output.exit_code == Some(0) {
            if let Some(handoff) = handoff {
                completion.status = handoff.status;
                completion.summary = Some(handoff.summary);
                completion.event_status = EventStatus::Done;
            }
        }

        let hooks_run_id = run_id.clone();
        let hook_completion = completion.clone();
        self.persist_completion(run_id, Some(event.id), lock_key, completion)
            .await?;
        self.dispatch_lifecycle_hooks(agent, &event.agent_id, &hooks_run_id, &hook_completion)
            .await;

        if output.usage.cost_usd > agent.budget.max_usd_per_run {
            tracing::warn!(
                run_id = %hooks_run_id,
                cost_usd = output.usage.cost_usd,
                limit_usd = agent.budget.max_usd_per_run,
                "run exceeded the per-run budget"
            );
            dispatch_hook_best_effort(
                agent.hooks.on_budget_exceeded.as_deref(),
                HookEvent::BudgetExceeded,
                json!({
                    "agent_id": &event.agent_id,
                    "run_id": &hooks_run_id,
                    "scope": "per_run",
                    "cost_usd": output.usage.cost_usd,
                    "limit_usd": agent.budget.max_usd_per_run,
                }),
            )
            .await;
        }

        Ok(())
    }

    async fn defer_claimed(
        &self,
        run_id: String,
        event_id: String,
        lock_key: String,
        available_at: i64,
        completion: RunCompletion,
    ) -> anyhow::Result<()> {
        match self
            .db
            .defer_event(run_id, event_id, lock_key, available_at, completion)
            .await
        {
            Ok(()) => Ok(()),
            Err(DbError::LeaseLost { run_id }) => {
                tracing::warn!(%run_id, "lease lost while deferring event");
                Ok(())
            }
            Err(error) => Err(anyhow::Error::new(error)).context("defer event"),
        }
    }

    async fn dispatch_lifecycle_hooks(
        &self,
        agent: &AgentConfig,
        agent_id: &str,
        run_id: &str,
        completion: &RunCompletion,
    ) {
        let payload = json!({
            "agent_id": agent_id,
            "run_id": run_id,
            "status": completion.status,
            "summary": &completion.summary,
            "error_text": &completion.error_text,
            "finished_at": completion.finished_at,
        });

        match completion.status {
            RunStatus::Escalated => {
                dispatch_hook_best_effort(
                    agent.hooks.on_escalation.as_deref(),
                    HookEvent::Escalation,
                    payload,
                )
                .await;
            }
            RunStatus::Failed | RunStatus::Timeout => {
                dispatch_hook_best_effort(
                    agent.hooks.on_run_failed.as_deref(),
                    HookEvent::RunFailed,
                    payload,
                )
                .await;
            }
            _ => {}
        }
    }

    async fn persist_completion(
        &self,
        run_id: String,
        event_id: Option<String>,
        lock_key: String,
        completion: RunCompletion,
    ) -> anyhow::Result<()> {
        match self
            .db
            .complete_run(run_id, event_id, lock_key, completion)
            .await
        {
            Ok(()) => Ok(()),
            Err(DbError::LeaseLost { run_id }) => {
                tracing::warn!(%run_id, "lease lost; completion discarded");
                Ok(())
            }
            Err(error) => Err(anyhow::Error::new(error)).context("complete run"),
        }
    }

    async fn fail_run(
        &self,
        run_id: &str,
        event_id: &str,
        lock_key: &str,
        agent: Option<&AgentConfig>,
        message: String,
    ) -> anyhow::Result<()> {
        tracing::warn!(run_id, error = %message, "run failed");

        let completion = RunCompletion {
            status: RunStatus::Failed,
            event_status: EventStatus::Failed,
            tokens_in: 0,
            tokens_cached: 0,
            tokens_out: 0,
            cost_usd: 0.0,
            summary: None,
            error_text: Some(message),
            finished_at: now_epoch_ms(),
        };

        let hook_completion = completion.clone();
        self.persist_completion(
            run_id.to_string(),
            Some(event_id.to_string()),
            lock_key.to_string(),
            completion,
        )
        .await?;

        if let Some(agent) = agent {
            self.dispatch_lifecycle_hooks(agent, &agent.agent.id, run_id, &hook_completion)
                .await;
        }

        Ok(())
    }
}

async fn run_claimed(
    context: Arc<ExecutionContext>,
    claimed: ClaimedEvent,
    _permit: OwnedSemaphorePermit,
) {
    if let Err(error) = context.execute(claimed).await {
        tracing::error!(%error, "daemon worker failed");
    }
}

#[allow(clippy::too_many_arguments)]
async fn maybe_wake_agent(
    paths: &KairoPaths,
    db: &DbHandle,
    registry: &ActiveRunRegistry,
    last_wake_at: &Mutex<HashMap<String, i64>>,
    in_flight_wakes: &Mutex<HashMap<String, JoinHandle<()>>>,
    agent_id: &str,
    agent: &AgentConfig,
    now_ms: i64,
) {
    if agent.effective_delivery() != SessionDelivery::Wake {
        return;
    }

    {
        let mut guard = in_flight_wakes.lock().await;
        guard.retain(|_, handle| !handle.is_finished());
        if guard.contains_key(agent_id) {
            return;
        }
    }

    if registry.has_active_session_for_agent(agent_id, now_ms) {
        return;
    }

    let session = agent.effective_session();
    let Some(wake_cmd) = session
        .wake_cmd
        .as_deref()
        .filter(|cmd| !cmd.trim().is_empty())
    else {
        tracing::warn!(agent_id, "wake delivery has no wake_cmd");
        return;
    };

    let cooldown_ms =
        i64::try_from(session.wake_cooldown_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);

    {
        let guard = last_wake_at.lock().await;
        if let Some(last) = guard.get(agent_id) {
            if now_ms.saturating_sub(*last) < cooldown_ms {
                return;
            }
        }
    }

    match db
        .peek_ready_event_for_wake(agent_id.to_string(), now_ms)
        .await
    {
        Ok(Some((event, pending_count))) => {
            let should_wake = {
                let mut guard = last_wake_at.lock().await;
                match guard.get(agent_id) {
                    Some(last) if now_ms.saturating_sub(*last) < cooldown_ms => false,
                    _ => {
                        guard.insert(agent_id.to_string(), now_ms);
                        true
                    }
                }
            };

            if should_wake {
                let wake_cmd = wake_cmd.to_string();
                let agent_id = agent_id.to_string();
                let wake_agent_id = agent_id.clone();
                let paths = paths.clone();
                let handle = tokio::spawn(async move {
                    session::dispatch_wake_cmd(
                        &wake_cmd,
                        &wake_agent_id,
                        &event,
                        pending_count,
                        &paths,
                    )
                    .await;
                });
                in_flight_wakes.lock().await.insert(agent_id, handle);
            }
        }
        Ok(None) => {}
        Err(error) => {
            tracing::warn!(%error, agent_id, "failed to peek ready events for wake");
        }
    }
}

async fn run_hygiene_cycle(
    paths: KairoPaths,
    db: DbHandle,
    global: GlobalConfig,
    runners: RunnersConfig,
    agents: Arc<HashMap<String, AgentConfig>>,
    paused: HashSet<String>,
) {
    let now_ms = now_epoch_ms();
    let mut active: Vec<&AgentConfig> = agents
        .values()
        .filter(|agent| !paused.contains(&agent.agent.id))
        .collect();
    active.sort_by(|left, right| left.agent.id.cmp(&right.agent.id));

    for agent in active {
        match run_memory_hygiene(&paths, &db, &global, &runners, agent, now_ms).await {
            Ok(report) => tracing::info!(
                agent_id = %report.agent_id,
                expired = report.expired_archived,
                archived = report.consolidated_archived,
                merged = report.merged_created,
                cost_usd = report.cost_usd,
                "memory hygiene completed"
            ),
            Err(error) => tracing::warn!(
                %error,
                agent_id = %agent.agent.id,
                "memory hygiene failed"
            ),
        }
    }
}

async fn heartbeat_loop(
    db: DbHandle,
    lock_key: String,
    holder_run_id: String,
    interval: Duration,
    lease_ms: i64,
) {
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticker.tick().await;

    loop {
        ticker.tick().await;
        let result = db
            .renew_lease(
                lock_key.clone(),
                holder_run_id.clone(),
                now_epoch_ms() + lease_ms,
            )
            .await;

        match result {
            Ok(true) => {}
            Ok(false) => {
                tracing::warn!(%holder_run_id, "lease no longer belongs to the run");
                break;
            }
            Err(error) => {
                tracing::warn!(%error, %holder_run_id, "failed to renew lease");
                break;
            }
        }
    }
}

fn completion_for_triage(
    status: RunStatus,
    event_status: EventStatus,
    summary: String,
    finished_at: i64,
) -> RunCompletion {
    RunCompletion {
        status,
        event_status,
        tokens_in: 0,
        tokens_cached: 0,
        tokens_out: 0,
        cost_usd: 0.0,
        summary: Some(summary),
        error_text: None,
        finished_at,
    }
}

fn config_schedule_payload(schedule: &AgentScheduleConfig) -> anyhow::Result<String> {
    let Some(raw) = schedule.payload_json.as_deref() else {
        return Ok(match &schedule.reason {
            Some(reason) => json!({"reason": reason}).to_string(),
            None => "{}".to_string(),
        });
    };

    let value: serde_json::Value =
        serde_json::from_str(raw).context("parse the config schedule payload")?;
    match value {
        serde_json::Value::Object(mut map) => {
            if let Some(reason) = &schedule.reason {
                map.entry("reason".to_string())
                    .or_insert_with(|| json!(reason));
            }
            Ok(serde_json::Value::Object(map).to_string())
        }
        other => Ok(other.to_string()),
    }
}

fn runner_name_for_agent(config: &AgentConfig) -> String {
    config
        .runner
        .as_ref()
        .map(|runner| runner.default.clone())
        .unwrap_or_else(|| "session".to_string())
}

fn authorized_runner_name(runner: &AgentRunnerConfig, suggested: &str) -> String {
    if suggested == runner.default || runner.fallback.as_deref() == Some(suggested) {
        suggested.to_string()
    } else {
        tracing::warn!(
            runner = %suggested,
            default = %runner.default,
            "runner suggested by triage is not authorized; using the agent default"
        );
        runner.default.clone()
    }
}

fn completion_from_output(output: &RunOutput, finished_at: i64) -> RunCompletion {
    let (status, event_status, summary, error_text) = if output.timed_out {
        (
            RunStatus::Timeout,
            EventStatus::Failed,
            None,
            Some(if output.stderr.trim().is_empty() {
                "timeout".to_string()
            } else {
                output.stderr.trim().to_string()
            }),
        )
    } else if output.exit_code == Some(0) {
        (
            RunStatus::Done,
            EventStatus::Done,
            clean_summary(&output.stdout),
            None,
        )
    } else {
        (
            RunStatus::Failed,
            EventStatus::Failed,
            None,
            Some(failure_text(output)),
        )
    };

    RunCompletion {
        status,
        event_status,
        tokens_in: output.usage.tokens_in,
        tokens_cached: output.usage.tokens_cached,
        tokens_out: output.usage.tokens_out,
        cost_usd: output.usage.cost_usd,
        summary,
        error_text,
        finished_at,
    }
}

fn clean_summary(stdout: &str) -> Option<String> {
    let normalized = stdout.split_whitespace().collect::<Vec<_>>().join(" ");
    if normalized.is_empty() {
        None
    } else {
        Some(normalized.chars().take(300).collect())
    }
}

fn failure_text(output: &RunOutput) -> String {
    let stderr = output.stderr.trim();
    if stderr.is_empty() {
        format!("runner exited with code {:?}", output.exit_code)
    } else {
        stderr.to_string()
    }
}

fn default_kairo_bin() -> anyhow::Result<PathBuf> {
    if let Some(bin) = std::env::var_os("KAIRO_BIN").filter(|value| !value.is_empty()) {
        return Ok(PathBuf::from(bin));
    }
    std::env::current_exe().context("resolve the current Kairo binary")
}

pub(crate) fn resolve_workspace(home: &Path, workspace: &Path) -> PathBuf {
    if workspace.is_absolute() {
        workspace.to_path_buf()
    } else {
        home.join(workspace)
    }
}

/// Directories and files the agent must read beyond `/usr`/`/bin`: runner and
/// Kairo binaries, the home skills directory, and each agent skill resolved by
/// the same rule as the prompt catalog.
fn landlock_extra_read_paths(
    paths: &KairoPaths,
    agent: &AgentConfig,
    runner_command: &str,
    kairo_bin: &Path,
) -> Vec<PathBuf> {
    let mut extra = Vec::new();
    for candidate in [Path::new(runner_command), kairo_bin] {
        if let Some(parent) = candidate.parent() {
            extra.push(parent.to_path_buf());
        }
        if let Ok(canonical) = std::fs::canonicalize(candidate) {
            if let Some(parent) = canonical.parent() {
                extra.push(parent.to_path_buf());
            }
        }
    }

    // Never the whole home: only the skills directory and the agent skills.
    extra.push(paths.skills_dir());
    for skill in &agent.agent.skills {
        if skill.is_absolute() {
            extra.push(skill.clone());
        } else {
            extra.push(paths.home().join(skill));
        }
    }

    extra
}

/// True when the workspace overlaps the Kairo home, sessions, or agents.
///
/// The workspace is writable under Landlock, so accepting the home (or a
/// parent) would expose `kairo.db`, `vault.enc`, and the key file; accepting
/// sessions or agents would expose session tokens and agent definitions.
fn workspace_exposes_kairo_internals(workspace: &Path, paths: &KairoPaths) -> bool {
    let workspace = resolve_for_containment(workspace);
    let home = resolve_for_containment(paths.home());
    let sessions = resolve_for_containment(&paths.sessions_dir());
    let agents = resolve_for_containment(&paths.agents_dir());

    home.starts_with(&workspace)
        || workspace.starts_with(&sessions)
        || workspace.starts_with(&agents)
}

/// Canonicalizes `path` (resolving symlinks and `..`) or, when the leaf does
/// not exist yet, canonicalizes the deepest existing ancestor and lexically
/// normalizes the remaining components.
fn resolve_for_containment(path: &Path) -> PathBuf {
    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    if let Ok(canonical) = std::fs::canonicalize(&absolute) {
        return canonical;
    }

    let normalized = lexical_normalize(&absolute);
    let mut existing = normalized.as_path();
    let mut tail = Vec::new();
    while !existing.exists() {
        let Some(name) = existing.file_name() else {
            break;
        };
        tail.push(name.to_os_string());
        let Some(parent) = existing.parent() else {
            break;
        };
        existing = parent;
    }

    let mut base = std::fs::canonicalize(existing).unwrap_or_else(|_| existing.to_path_buf());
    for part in tail.into_iter().rev() {
        base.push(part);
    }
    lexical_normalize(&base)
}

fn lexical_normalize(path: &Path) -> PathBuf {
    use std::path::Component;

    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

fn lease_millis(global: &GlobalConfig) -> i64 {
    i64::try_from(global.daemon.lease_secs.max(1).saturating_mul(1_000)).unwrap_or(i64::MAX)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sigterm) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = sigterm.recv() => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "SIGTERM unavailable; waiting for Ctrl-C");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use kairo_core::{AgentIdentityConfig, BudgetConfig, HooksConfig};

    fn agent_with_skills(skills: Vec<PathBuf>) -> AgentConfig {
        AgentConfig {
            agent: AgentIdentityConfig {
                id: "agent-a".to_string(),
                mode: AgentMode::Supervised,
                workspace: PathBuf::from("workspaces/agent-a"),
                skills,
            },
            budget: BudgetConfig {
                max_usd_per_run: 1.0,
                max_usd_per_day: 5.0,
                max_wakeups_chain: 3,
                timeout_secs: 60,
                cooldown_secs: 0,
            },
            triage: None,
            session: None,
            runner: Some(AgentRunnerConfig {
                default: "mock".to_string(),
                fallback: None,
                max_turns: 5,
            }),
            tools: HashMap::new(),
            policy: Vec::new(),
            hooks: HooksConfig::default(),
            schedules: Vec::new(),
        }
    }

    #[test]
    fn workspace_cannot_overlap_home_sessions_or_agents() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("h"));
        let valid = paths.home().join("workspaces/example");
        std::fs::create_dir_all(&valid).expect("create valid workspace");

        assert!(!workspace_exposes_kairo_internals(&valid, &paths));
        assert!(workspace_exposes_kairo_internals(paths.home(), &paths));
        assert!(workspace_exposes_kairo_internals(dir.path(), &paths));
        assert!(workspace_exposes_kairo_internals(
            &paths.sessions_dir(),
            &paths
        ));
        assert!(workspace_exposes_kairo_internals(
            &paths.sessions_dir().join("sub"),
            &paths
        ));
        assert!(workspace_exposes_kairo_internals(
            &paths.agents_dir().join("example"),
            &paths
        ));
        assert!(workspace_exposes_kairo_internals(
            &paths.home().join(".."),
            &paths
        ));
        assert!(workspace_exposes_kairo_internals(
            &paths.home().join("workspaces/../sessions"),
            &paths
        ));
        assert!(workspace_exposes_kairo_internals(
            &paths.home().join("workspaces/../../h"),
            &paths
        ));

        #[cfg(unix)]
        {
            use std::os::unix::fs::symlink;

            std::fs::create_dir_all(paths.sessions_dir()).expect("create sessions dir");
            let link_home = paths.workspaces_dir().join("link-home");
            symlink(paths.home(), &link_home).expect("symlink to home");
            assert!(workspace_exposes_kairo_internals(&link_home, &paths));

            let link_sessions = paths.workspaces_dir().join("link-sessions");
            symlink(paths.sessions_dir(), &link_sessions).expect("symlink to sessions");
            assert!(workspace_exposes_kairo_internals(&link_sessions, &paths));
        }
    }

    #[test]
    fn landlock_reads_skills_but_never_the_whole_home() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("h"));
        std::fs::create_dir_all(paths.skills_dir()).expect("create home skills");

        let external_skill = dir.path().join("external/skill.md");
        let agent = agent_with_skills(vec![
            PathBuf::from("skills/growth-ops.md"),
            external_skill.clone(),
        ]);

        let extras = landlock_extra_read_paths(
            &paths,
            &agent,
            "/usr/local/bin/runner",
            Path::new("/usr/local/bin/kairo"),
        );

        assert!(extras.contains(&paths.skills_dir()));
        assert!(extras.contains(&paths.home().join("skills/growth-ops.md")));
        assert!(extras.contains(&external_skill));
        assert!(
            !extras.contains(&paths.home().to_path_buf()),
            "the whole home must never be exposed to the agent"
        );
    }

    #[test]
    fn config_schedule_payload_merges_reason_into_objects() {
        let schedule = |payload_json: Option<&str>, reason: Option<&str>| AgentScheduleConfig {
            id: "pulse".to_string(),
            cron: "* * * * *".to_string(),
            event_type: "timer".to_string(),
            entity: None,
            reason: reason.map(ToString::to_string),
            payload_json: payload_json.map(ToString::to_string),
            enabled: true,
        };

        assert_eq!(
            config_schedule_payload(&schedule(None, None)).expect("empty payload"),
            "{}"
        );
        assert_eq!(
            config_schedule_payload(&schedule(None, Some("check"))).expect("reason payload"),
            r#"{"reason":"check"}"#
        );
        assert_eq!(
            config_schedule_payload(&schedule(Some(r#"{"kind":"pulse"}"#), Some("check")))
                .expect("merged payload"),
            r#"{"kind":"pulse","reason":"check"}"#
        );
        assert_eq!(
            config_schedule_payload(&schedule(Some(r#"{"reason":"original"}"#), Some("check")))
                .expect("existing reason payload"),
            r#"{"reason":"original"}"#
        );
        assert_eq!(
            config_schedule_payload(&schedule(Some(r#"["a","b"]"#), Some("check")))
                .expect("array payload"),
            r#"["a","b"]"#
        );
    }

    #[test]
    fn runner_name_falls_back_to_session_for_pull_agents() {
        let mut config = agent_with_skills(Vec::new());
        config.runner = None;
        config.session = Some(kairo_core::SessionConfig::default());
        assert_eq!(runner_name_for_agent(&config), "session");

        config.runner = Some(AgentRunnerConfig {
            default: "mock".to_string(),
            fallback: None,
            max_turns: 5,
        });
        assert_eq!(runner_name_for_agent(&config), "mock");
    }
}
