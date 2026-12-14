use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    load_all_agents, load_global_config, next_cron_epoch_ms, next_spec_epoch_ms, now_epoch_ms,
    parse_duration_secs, parse_timezone, utc_start_of_day_ms, AgentConfig, AgentMode,
    AgentScheduleConfig, EventStatus, GlobalConfig, KairoPaths, RunCompletion, RunStatus,
    ScheduleTimezone, SourceConfig,
};
use kairo_db::{
    ClaimedEvent, ConfigScheduleSync, ConfigSourceSync, ConfigWatcherSync, DbError, DbHandle,
    SessionAttachment,
};
use kairo_ipc::IpcServer;
use serde_json::json;
use tokio::sync::{watch, Mutex, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tracing::Instrument;

use crate::agent_mgmt;
use crate::hooks::{dispatch_hook_best_effort, HookEvent};
use crate::hygiene::run_memory_hygiene;
use crate::ipc_handler::{ActiveRunRegistry, DaemonIpcHandler};
use crate::session::{self, WakeMode};
use crate::triage::{run_triage, TriageOutcome};

pub(crate) type SharedAgents = Arc<RwLock<HashMap<String, AgentConfig>>>;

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
    agents: SharedAgents,
    registry: ActiveRunRegistry,
    ready_notify: Arc<Notify>,
    last_wake_at: Arc<Mutex<HashMap<String, i64>>>,
    in_flight_wakes: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
    in_flight_watchers: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
    in_flight_sources: Arc<Mutex<HashMap<String, JoinHandle<()>>>>,
}

impl Daemon {
    pub async fn load(paths: KairoPaths) -> anyhow::Result<Self> {
        let absolute_home = std::path::absolute(paths.home())
            .with_context(|| format!("resolve absolute home {}", paths.home().display()))?;
        let paths = KairoPaths::from_home(absolute_home);

        let global = load_global_config(&paths.config_file())
            .with_context(|| format!("load {}", paths.config_file().display()))?;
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

        Ok(Self {
            paths,
            db,
            global,
            agents: Arc::new(RwLock::new(agents)),
            registry: ActiveRunRegistry::default(),
            ready_notify: Arc::new(Notify::new()),
            last_wake_at: Arc::new(Mutex::new(HashMap::new())),
            in_flight_wakes: Arc::new(Mutex::new(HashMap::new())),
            in_flight_watchers: Arc::new(Mutex::new(HashMap::new())),
            in_flight_sources: Arc::new(Mutex::new(HashMap::new())),
        })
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
        self.sync_all_config_sources().await?;
        let live_attachments = self.prune_dead_attachments().await?;
        let paused_agents = self.paused_agents().await?;
        let offline_agents = self.offline_agents(&live_attachments);
        let mut skip_agents = paused_agents.clone();
        skip_agents.extend(offline_agents.iter().cloned());

        self.renew_live_session_leases(&live_attachments).await;
        self.dispatch_due_watchers(&skip_agents).await;
        self.dispatch_due_sources().await;

        self.db
            .fire_due_schedules_with_skip(now_epoch_ms(), skip_agents)
            .await
            .context("fire due schedules")?;

        let context = Arc::new(self.execution_context());
        let semaphore = Arc::new(Semaphore::new(self.max_concurrency()));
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
                    HashMap::new(),
                )
                .await
                .context("claim event")?;

            let Some(claimed) = claimed else {
                break;
            };
            executed += 1;
            let _ = workers.spawn(run_claimed(Arc::clone(&context), claimed, permit));
        }

        while let Some(result) = workers.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error, "daemon worker failed");
            }
        }

        self.wake_ready_agents(&paused_agents, &offline_agents, &live_attachments)
            .await;
        self.drain_in_flight_wakes().await;
        self.drain_in_flight_watchers().await;
        self.drain_in_flight_sources().await;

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
            Arc::clone(&self.agents),
            Arc::clone(&self.ready_notify),
            shutdown.clone(),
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
        self.sync_all_config_sources().await?;
        let (shutdown_ipc, ipc_server) = self.start_ipc_server()?;
        let mut ipc_shutdown = shutdown_ipc.subscribe();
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
                _ = ipc_shutdown.changed() => {
                    tracing::info!("shutdown requested over IPC");
                    break;
                }
                _ = tokio::time::sleep(next_sleep) => {}
            }

            let mut cycle_ok = true;

            let paused_agents = match self.paused_agents().await {
                Ok(paused_agents) => Some(paused_agents),
                Err(error) => {
                    tracing::error!(%error, "failed to read agent modes; retrying");
                    cycle_ok = false;
                    None
                }
            };
            let live_attachments = match self.prune_dead_attachments().await {
                Ok(live) => Some(live),
                Err(error) => {
                    tracing::error!(%error, "failed to read live attachments; retrying");
                    cycle_ok = false;
                    None
                }
            };

            let (offline_agents, skip_agents) =
                match (paused_agents.as_ref(), live_attachments.as_ref()) {
                    (Some(paused), Some(live)) => {
                        let offline = self.offline_agents(live);
                        let mut skip = paused.clone();
                        skip.extend(offline.iter().cloned());
                        (Some(offline), Some(skip))
                    }
                    _ => (None, None),
                };

            if let Some(live) = live_attachments.as_ref() {
                self.renew_live_session_leases(live).await;
            }

            if let Some(skip_agents) = skip_agents.as_ref() {
                self.dispatch_due_watchers(skip_agents).await;
                self.dispatch_due_sources().await;
                if let Err(error) = self
                    .db
                    .fire_due_schedules_with_skip(now_epoch_ms(), skip_agents.clone())
                    .await
                {
                    tracing::error!(%error, "failed to fire schedules; retrying");
                    cycle_ok = false;
                }
            }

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
                        if let Some(skip_agents) = skip_agents.clone() {
                            hygiene_task = Some(tokio::spawn(run_hygiene_cycle(
                                self.paths.clone(),
                                self.db.clone(),
                                self.global.clone(),
                                Arc::new(self.agents_snapshot()),
                                skip_agents,
                            )));
                        }
                    }

                    next_hygiene_at = self.next_hygiene_at();
                }
            }

            if let Some(paused_agents) = paused_agents {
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
                            HashMap::new(),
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

                if let (Some(offline), Some(live)) =
                    (offline_agents.as_ref(), live_attachments.as_ref())
                {
                    self.wake_ready_agents(&paused_agents, offline, live).await;
                }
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
        self.abort_in_flight_watchers().await;
        self.abort_in_flight_sources().await;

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
        sync_config_schedules(&self.db, &self.agents_snapshot()).await
    }

    async fn sync_all_config_sources(&self) -> anyhow::Result<()> {
        let global = load_global_config(&self.paths.config_file())
            .with_context(|| format!("load {}", self.paths.config_file().display()))?;
        sync_all_config_sources(&self.db, &global.sources).await
    }

    fn agents_snapshot(&self) -> HashMap<String, AgentConfig> {
        self.agents
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    async fn prune_dead_attachments(&self) -> anyhow::Result<HashMap<String, SessionAttachment>> {
        let attachments = self
            .db
            .list_session_attachments()
            .await
            .context("list live session attachments")?;
        let mut live = HashMap::new();
        for attachment in attachments {
            if let Some(pid) = attachment.session_pid {
                if !agent_mgmt::is_pid_alive(pid) {
                    tracing::info!(
                        agent_id = %attachment.agent_id,
                        pid,
                        "live session closed; dropping attachment"
                    );
                    self.db
                        .detach_session(attachment.agent_id.clone())
                        .await
                        .with_context(|| {
                            format!("detach closed session for '{}'", attachment.agent_id)
                        })?;
                    continue;
                }
            }
            live.insert(attachment.agent_id.clone(), attachment);
        }
        Ok(live)
    }

    fn offline_agents(
        &self,
        live_attachments: &HashMap<String, SessionAttachment>,
    ) -> HashSet<String> {
        self.agents_snapshot()
            .into_iter()
            .filter(|(agent_id, agent)| {
                agent.session.require_attach && !live_attachments.contains_key(agent_id)
            })
            .map(|(agent_id, _)| agent_id)
            .collect()
    }

    fn execution_context(&self) -> ExecutionContext {
        ExecutionContext {
            paths: self.paths.clone(),
            db: self.db.clone(),
            global: self.global.clone(),
            agents: Arc::clone(&self.agents),
            ready_notify: Arc::clone(&self.ready_notify),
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
        let agents = self.agents_snapshot();

        let mut paused = HashSet::new();
        for (agent_id, config) in &agents {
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

    fn max_concurrency(&self) -> usize {
        self.global.daemon.max_concurrent_runs.max(1)
    }

    async fn wake_ready_agents(
        &self,
        paused_agents: &HashSet<String>,
        offline_agents: &HashSet<String>,
        live_attachments: &HashMap<String, SessionAttachment>,
    ) {
        let now_ms = now_epoch_ms();
        for (agent_id, agent) in self.agents_snapshot() {
            if paused_agents.contains(&agent_id) || offline_agents.contains(&agent_id) {
                continue;
            }
            let config_wake = if agent.session.delivery == kairo_core::SessionDelivery::Wake {
                agent.session.wake_cmd.as_deref()
            } else {
                None
            };
            let wake_cmd = live_attachments
                .get(&agent_id)
                .and_then(|attachment| attachment.wake_cmd.as_deref())
                .or(config_wake)
                .filter(|cmd| !cmd.trim().is_empty());
            let Some(wake_cmd) = wake_cmd else {
                continue;
            };
            maybe_wake_agent(
                &self.paths,
                &self.db,
                &self.registry,
                &self.last_wake_at,
                &self.in_flight_wakes,
                &agent_id,
                &agent,
                wake_cmd,
                now_ms,
            )
            .await;
        }
    }

    async fn renew_live_session_leases(
        &self,
        live_attachments: &HashMap<String, SessionAttachment>,
    ) {
        let now_ms = now_epoch_ms();
        for (token, state) in self.registry.runs_needing_renewal(now_ms) {
            let attached = live_attachments
                .get(&state.agent_id)
                .and_then(|attachment| attachment.session_pid)
                .is_some();
            if !attached {
                continue;
            }
            let Some(lock_key) = state.lock_key.as_deref() else {
                continue;
            };
            let new_leased_until = now_ms.saturating_add(state.lease_ms);
            match self
                .db
                .renew_lease(lock_key.to_string(), state.run_id.clone(), new_leased_until)
                .await
            {
                Ok(true) => {
                    self.registry.update_leased_until(&token, new_leased_until);
                }
                Ok(false) => {
                    self.registry.revoke(&token);
                    self.registry.mark_expired(&token);
                }
                Err(error) => {
                    tracing::warn!(%error, agent_id = %state.agent_id, "failed to renew session lease");
                }
            }
        }
    }

    async fn dispatch_due_watchers(&self, skip_agents: &HashSet<String>) {
        let mut in_flight = self.in_flight_watchers.lock().await;
        in_flight.retain(|_, handle| !handle.is_finished());

        let watchers = match self.db.claim_due_watchers(now_epoch_ms(), 64).await {
            Ok(watchers) => watchers,
            Err(error) => {
                tracing::warn!(%error, "failed to claim due watchers");
                return;
            }
        };
        let agents = self.agents_snapshot();

        for watcher in watchers {
            if skip_agents.contains(&watcher.agent_id) || in_flight.contains_key(&watcher.id) {
                continue;
            }
            let Some(agent) = agents.get(&watcher.agent_id) else {
                continue;
            };
            let timezone = parse_timezone(agent.agent.timezone.as_deref().unwrap_or("local"))
                .unwrap_or(ScheduleTimezone::Local);
            let db = self.db.clone();
            let ready_notify = Arc::clone(&self.ready_notify);
            let watcher_id = watcher.id.clone();
            let handle = tokio::spawn(async move {
                crate::watcher::execute_watcher_check(&db, &watcher, &timezone, &ready_notify)
                    .await;
            });
            in_flight.insert(watcher_id, handle);
        }
    }

    async fn drain_in_flight_watchers(&self) {
        let handles = {
            let mut guard = self.in_flight_watchers.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in handles {
            let _ = handle.await;
        }
    }

    async fn abort_in_flight_watchers(&self) {
        let handles = {
            let mut guard = self.in_flight_watchers.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
        }
    }

    async fn dispatch_due_sources(&self) {
        let mut in_flight = self.in_flight_sources.lock().await;
        in_flight.retain(|_, handle| !handle.is_finished());

        let sources = match self.db.claim_due_sources(now_epoch_ms()).await {
            Ok(sources) => sources,
            Err(error) => {
                tracing::warn!(%error, "failed to claim due sources");
                return;
            }
        };

        for source in sources {
            if in_flight.contains_key(&source.id) {
                continue;
            }
            let paths = self.paths.clone();
            let db = self.db.clone();
            let agents = Arc::clone(&self.agents);
            let ready_notify = Arc::clone(&self.ready_notify);
            let source_id = source.id.clone();
            let handle = tokio::spawn(async move {
                crate::source::execute_source_check(&paths, &db, &agents, &source, &ready_notify)
                    .await;
            });
            in_flight.insert(source_id, handle);
        }
    }

    async fn drain_in_flight_sources(&self) {
        let handles = {
            let mut guard = self.in_flight_sources.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in handles {
            let _ = handle.await;
        }
    }

    async fn abort_in_flight_sources(&self) {
        let handles = {
            let mut guard = self.in_flight_sources.lock().await;
            guard.drain().map(|(_, handle)| handle).collect::<Vec<_>>()
        };
        for handle in &handles {
            handle.abort();
        }
        for handle in handles {
            let _ = handle.await;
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

pub(crate) async fn reload_agents_into(
    paths: &KairoPaths,
    db: &DbHandle,
    agents_lock: &SharedAgents,
) -> anyhow::Result<usize> {
    let mut agents = HashMap::new();
    for agent in load_all_agents(&paths.agents_dir()).context("load agents")? {
        let id = agent.agent.id.clone();
        if agents.insert(id.clone(), agent).is_some() {
            bail!("duplicate agent id: {id}");
        }
    }
    let count = agents.len();
    {
        let mut guard = agents_lock
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = agents.clone();
    }
    sync_config_schedules(db, &agents).await?;
    Ok(count)
}

pub(crate) async fn sync_config_schedules(
    db: &DbHandle,
    agents: &HashMap<String, AgentConfig>,
) -> anyhow::Result<()> {
    let now_ms = now_epoch_ms();
    for (agent_id, agent) in agents {
        let mut schedules = Vec::with_capacity(agent.schedules.len());
        for schedule in &agent.schedules {
            let spec = schedule
                .to_spec(agent.agent.timezone.as_deref())
                .with_context(|| {
                    format!("build schedule '{}' of agent '{agent_id}'", schedule.id)
                })?;
            let spec_json = serde_json::to_string(&spec).with_context(|| {
                format!("serialize schedule '{}' of agent '{agent_id}'", schedule.id)
            })?;
            let next_run_at = next_spec_epoch_ms(&spec, now_ms).with_context(|| {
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
                spec_json: Some(spec_json),
                next_run_at,
                event_type: schedule.event_type.clone(),
                payload_json,
                enabled: schedule.enabled,
            });
        }
        db.sync_config_schedules(agent_id.clone(), schedules, now_ms)
            .await
            .with_context(|| format!("sync config schedules for agent '{agent_id}'"))?;

        let mut watchers = Vec::with_capacity(agent.watchers.len());
        for watcher in &agent.watchers {
            let interval_secs = parse_duration_secs(&watcher.every)
                .with_context(|| format!("parse watcher '{}' of agent '{agent_id}'", watcher.id))?;
            let interval_ms =
                i64::try_from(interval_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
            watchers.push(ConfigWatcherSync {
                id: format!("cfg:{agent_id}:{}", watcher.id),
                cmd: watcher.cmd.clone(),
                interval_secs,
                mode: watcher.mode,
                event_type: watcher.event_type.clone(),
                entity_id: watcher.entity.clone(),
                reason: watcher.reason.clone(),
                active_hours: watcher.active_hours.clone(),
                emit_initial: watcher.emit_initial,
                next_check_at: now_ms.saturating_add(interval_ms),
                enabled: watcher.enabled,
            });
        }
        db.sync_config_watchers(agent_id.clone(), watchers)
            .await
            .with_context(|| format!("sync config watchers for agent '{agent_id}'"))?;
    }

    let active_agents: HashSet<String> = agents.keys().cloned().collect();
    db.disable_orphan_config_schedules(active_agents.clone())
        .await
        .context("disable config schedules for removed agents")?;
    db.disable_orphan_config_watchers(active_agents)
        .await
        .context("disable config watchers for removed agents")?;
    Ok(())
}

pub(crate) async fn sync_all_config_sources(
    db: &DbHandle,
    sources: &[SourceConfig],
) -> anyhow::Result<()> {
    let now_ms = now_epoch_ms();
    let mut synced = Vec::with_capacity(sources.len());

    for source in sources {
        let interval_secs = source
            .interval_secs()
            .with_context(|| format!("parse source '{}'", source.id))?;
        let interval_ms = i64::try_from(interval_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
        synced.push(ConfigSourceSync {
            id: source.id.clone(),
            cmd: source.cmd.clone(),
            interval_secs,
            next_check_at: now_ms.saturating_add(interval_ms),
            enabled: source.enabled,
        });
    }

    db.sync_config_sources(synced)
        .await
        .context("sync config sources")
}

#[derive(Clone)]
struct ExecutionContext {
    paths: KairoPaths,
    db: DbHandle,
    global: GlobalConfig,
    agents: SharedAgents,
    ready_notify: Arc<Notify>,
}

impl ExecutionContext {
    async fn execute(&self, claimed: ClaimedEvent) -> anyhow::Result<()> {
        let run_id = claimed.run_id.clone();
        let agent_id = claimed.event.agent_id.clone();
        let span = tracing::info_span!("kairo_triage", run_id = %run_id, agent_id = %agent_id);
        self.execute_inner(claimed).instrument(span).await
    }

    async fn execute_inner(&self, claimed: ClaimedEvent) -> anyhow::Result<()> {
        let ClaimedEvent {
            event,
            run_id,
            lock_key,
            coalesced: _,
        } = claimed;

        let agent = self
            .agents
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .get(&event.agent_id)
            .cloned();
        let Some(agent) = agent else {
            let message = format!("agent '{}' is not configured", event.agent_id);
            return self
                .fail_run(&run_id, &event.id, &lock_key, None, message)
                .await;
        };

        if event.wakeup_depth > i64::from(agent.budget.max_wakeups_chain) {
            let message = format!(
                "wakeup_depth {} exceeds max_wakeups_chain {}",
                event.wakeup_depth, agent.budget.max_wakeups_chain
            );
            self.fail_run(&run_id, &event.id, &lock_key, Some(&agent), message.clone())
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
                .fail_run(&run_id, &event.id, &lock_key, Some(&agent), message)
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
                .fail_run(&run_id, &event.id, &lock_key, Some(&agent), message)
                .await;
        }

        if workspace_exposes_kairo_internals(&workspace, &self.paths) {
            let message = format!(
                "workspace {} must not be the Kairo home, a parent directory, sessions, or agents",
                workspace.display()
            );
            return self
                .fail_run(&run_id, &event.id, &lock_key, Some(&agent), message)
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
                &self.db,
                &self.global,
                &agent,
                &event,
                &workspace,
            ) => result.context("run event triage")?,
            _ = &mut heartbeat => {
                tracing::warn!(%run_id, "lease lost during triage; aborting worker");
                return Ok(());
            }
        };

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
            Some(TriageOutcome::Escalate { reason }) => {
                tracing::debug!(%run_id, %reason, "event ready for the live session");
            }
            None => {}
        }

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
                return Ok(());
            }
            Err(error) => {
                return Err(anyhow::Error::new(error)).context("mark event ready for session");
            }
        }

        self.ready_notify.notify_waiters();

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

#[allow(clippy::too_many_arguments)]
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
    wake_cmd: &str,
    now_ms: i64,
) {
    {
        let mut guard = in_flight_wakes.lock().await;
        guard.retain(|_, handle| !handle.is_finished());
        if guard.contains_key(agent_id) {
            return;
        }
    }

    if let Some(active_run_id) = registry.active_run_id_for_agent(agent_id, now_ms) {
        if !agent.session.steer_enabled {
            return;
        }
        match db
            .claim_pending_steer_event(
                agent_id.to_string(),
                active_run_id,
                agent.session.steer_min_priority,
                now_ms,
            )
            .await
        {
            Ok(Some((event, pending_count))) => {
                let wake_cmd = wake_cmd.to_string();
                let agent_id = agent_id.to_string();
                let wake_agent_id = agent_id.clone();
                let paths = paths.clone();
                let handle = tokio::spawn(async move {
                    session::dispatch_wake_cmd_with_mode(
                        &wake_cmd,
                        &wake_agent_id,
                        &event,
                        pending_count,
                        &paths,
                        WakeMode::Steer,
                    )
                    .await;
                });
                in_flight_wakes.lock().await.insert(agent_id, handle);
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, agent_id, "failed to claim steer event");
            }
        }
        return;
    }

    let session = agent.effective_session();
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
        match run_memory_hygiene(&paths, &db, &global, agent, now_ms).await {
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

pub(crate) fn resolve_workspace(home: &Path, workspace: &Path) -> PathBuf {
    if workspace.is_absolute() {
        workspace.to_path_buf()
    } else {
        home.join(workspace)
    }
}

pub(crate) fn workspace_exposes_kairo_internals(workspace: &Path, paths: &KairoPaths) -> bool {
    let workspace = resolve_for_containment(workspace);
    let home = resolve_for_containment(paths.home());
    let sessions = resolve_for_containment(&paths.sessions_dir());
    let agents = resolve_for_containment(&paths.agents_dir());

    home.starts_with(&workspace)
        || workspace.starts_with(&sessions)
        || workspace.starts_with(&agents)
}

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

    #[tokio::test]
    async fn sync_config_schedules_persists_organic_specs_and_watchers() {
        use kairo_core::{AgentIdentityConfig, AgentWatcherConfig, BudgetConfig, HooksConfig};

        let dir = tempfile::tempdir().expect("tempdir");
        let db = DbHandle::open(&dir.path().join("kairo.db"))
            .await
            .expect("open database");
        let agent = AgentConfig {
            agent: AgentIdentityConfig {
                id: "agent-a".to_string(),
                mode: AgentMode::Active,
                workspace: PathBuf::from("workspaces/agent-a"),
                skills: Vec::new(),
                timezone: Some("utc".to_string()),
            },
            session: Default::default(),
            budget: BudgetConfig::default(),
            triage: None,
            schedules: vec![AgentScheduleConfig {
                id: "morning".to_string(),
                cron: None,
                every: None,
                window: Some("09:00-11:30".to_string()),
                active_hours: None,
                days: Some("mon-fri".to_string()),
                timezone: None,
                event_type: "partner_checkin".to_string(),
                entity: None,
                reason: Some("morning".to_string()),
                payload_json: None,
                enabled: true,
            }],
            watchers: vec![AgentWatcherConfig {
                id: "health".to_string(),
                cmd: "check-health".to_string(),
                every: "5m".to_string(),
                mode: kairo_core::WatcherMode::OnChange,
                event_type: "watcher_triggered".to_string(),
                entity: None,
                reason: Some("health".to_string()),
                active_hours: None,
                emit_initial: false,
                enabled: true,
            }],
            hooks: HooksConfig::default(),
        };
        let agents = HashMap::from([("agent-a".to_string(), agent)]);

        sync_config_schedules(&db, &agents)
            .await
            .expect("sync config");

        let schedules = db
            .list_schedules(Some("agent-a".to_string()), true)
            .await
            .expect("list schedules");
        assert_eq!(schedules.len(), 1);
        assert_eq!(schedules[0].id, "cfg:agent-a:morning");
        assert!(schedules[0]
            .spec_json
            .as_deref()
            .is_some_and(|raw| raw.contains("\"kind\":\"window\"")));
        assert!(schedules[0].next_run_at > now_epoch_ms());

        let watchers = db
            .list_watchers(Some("agent-a".to_string()), true)
            .await
            .expect("list watchers");
        assert_eq!(watchers.len(), 1);
        assert_eq!(watchers[0].id, "cfg:agent-a:health");
        assert_eq!(watchers[0].interval_secs, 300);

        sync_config_schedules(&db, &HashMap::new())
            .await
            .expect("sync empty config");
        let schedules = db
            .list_schedules(Some("agent-a".to_string()), false)
            .await
            .expect("list scheduled");
        assert!(!schedules[0].enabled);
        let watchers = db
            .list_watchers(Some("agent-a".to_string()), false)
            .await
            .expect("list watched");
        assert!(!watchers[0].enabled);
    }

    #[test]
    fn config_schedule_payload_merges_reason_into_objects() {
        let schedule = |payload_json: Option<&str>, reason: Option<&str>| AgentScheduleConfig {
            id: "pulse".to_string(),
            cron: Some("* * * * *".to_string()),
            every: None,
            window: None,
            active_hours: None,
            days: None,
            timezone: None,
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
}
