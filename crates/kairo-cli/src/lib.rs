pub mod agent_mgmt;
pub mod cli;
pub mod daemon;
pub mod hooks;
pub mod hygiene;
pub mod init;
pub mod install;
pub mod ipc_handler;
pub mod llm;
pub mod process;
pub mod prompt;
pub mod session;
pub mod source;
pub mod triage;
pub mod upgrade;
pub mod wake;
pub mod watcher;

use std::env;
use std::fs;
use std::fs::OpenOptions;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    format_local_timestamp, is_valid_agent_id, load_all_agents, load_global_config,
    next_spec_epoch_ms, now_epoch_ms, parse_at_epoch_ms, parse_between_epoch_ms,
    parse_duration_secs, parse_time_window, parse_timezone, AgentConfig, AgentMode, KairoPaths,
    MemoryRecord, NewEvent, RunRecord, ScheduleRecord, ScheduleSpec, ScheduleTimezone,
    SessionDelivery, SourceRecord, ThreadStatus, MIN_SOURCE_INTERVAL_SECS,
};
use kairo_db::{
    CostReportRow, DbHandle, EmitResult, NewSource, NewThread, NewWatcher, SessionAttachment,
    ThreadUpdate,
};
use kairo_ipc::{IpcClient, IpcRequest, IpcResponse, MAX_WAIT_SECS};
use serde_json::Value;
use tokio::io::AsyncReadExt;

use crate::agent_mgmt::CreateAgentArgs;
use crate::cli::{
    AgentCommand, Cli, Command, CostCommand, DaemonCommand, HygieneCommand, InstallClientArg,
    MemCommand, RunCommand, RunsCommand, ScheduleCommand, SourceCommand, ThreadCommand,
    WakeDriverCommand, WatchCommand,
};
use crate::install::InstallClient;
use crate::session::WakeMode;

pub async fn run_cli(cli: Cli) -> anyhow::Result<()> {
    let Cli {
        home,
        socket,
        run_token,
        command,
    } = cli;

    if env::var_os("KAIRO_RUN_TOKEN").is_some() && is_admin_command(&command) {
        bail!("administrative command blocked inside an agent run");
    }

    let paths = KairoPaths::resolve(home).context("resolve the Kairo home")?;
    let socket_path = socket.unwrap_or_else(|| paths.socket_file());

    match command {
        Command::Init => {
            init::init_home(&paths).await?;
            println!("initialized home={}", paths.home().display());
        }
        Command::Install { client, dir } => {
            let client = match client {
                InstallClientArg::Claude => InstallClient::Claude,
                InstallClientArg::Codex => InstallClient::Codex,
                InstallClientArg::Antigravity => InstallClient::Antigravity,
                InstallClientArg::Opencode => InstallClient::Opencode,
                InstallClientArg::Agents => InstallClient::Agents,
                InstallClientArg::All => InstallClient::All,
            };
            let installed = install::run_install(&paths, client, dir).await?;
            for path in installed {
                println!("installed {}", path.display());
            }
        }
        Command::Upgrade { check, version } => {
            upgrade::run_upgrade(check, version).await?;
        }
        Command::Daemon { action } => match action {
            DaemonCommand::Start { once, background } => {
                if once && background {
                    bail!("choose either --once or --background");
                }
                if background {
                    handle_daemon_background(&paths, &socket_path).await?;
                } else {
                    let daemon = daemon::Daemon::load(paths.clone()).await?;
                    if once {
                        let processed = daemon.run_once().await?;
                        println!("processed={processed}");
                    } else {
                        println!("daemon started home={}", paths.home().display());
                        daemon.run_forever().await?;
                        println!("daemon stopped");
                    }
                }
            }
            DaemonCommand::Status => {
                ipc_request(&IpcClient::new(socket_path), IpcRequest::Ping)
                    .await
                    .context("daemon is not running")?;
                println!("daemon status=running");
            }
            DaemonCommand::Stop => {
                let client = IpcClient::new(socket_path.clone());
                ipc_request(&client, IpcRequest::Shutdown).await?;
                wait_for_socket_close(&socket_path, Duration::from_secs(5)).await?;
                println!("daemon stopped");
            }
        },
        Command::Emit {
            agent,
            event_type,
            entity,
            dedup,
            priority,
            json,
        } => {
            ensure_agent_exists(&paths, &agent)?;

            let payload: serde_json::Value = serde_json::from_str(&json)
                .with_context(|| format!("invalid JSON payload: {json}"))?;
            let payload_json =
                serde_json::to_string(&payload).context("serialize the event payload")?;

            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let result = db
                .emit_event(NewEvent {
                    agent_id: agent,
                    event_type,
                    entity_id: entity,
                    dedup_key: dedup,
                    payload_json,
                    priority,
                    wakeup_depth: 0,
                    available_at: now_epoch_ms(),
                })
                .await
                .context("enqueue event")?;

            match result {
                EmitResult::Inserted { id } => println!("id={id} status=queued"),
                EmitResult::Deduplicated => println!("status=deduplicated"),
            }
        }
        Command::Next { agent, json } => {
            handle_claim_command(&paths, &socket_path, agent, 0, json).await?;
        }
        Command::Wait {
            agent,
            timeout,
            json,
        } => {
            let wait_secs = parse_duration_secs(&timeout).context("parse the wait timeout")?;
            if wait_secs == 0 || wait_secs > MAX_WAIT_SECS {
                bail!("wait timeout must be between 1s and {MAX_WAIT_SECS}s");
            }
            handle_claim_command(&paths, &socket_path, agent, wait_secs, json).await?;
        }
        Command::Attach {
            id,
            pid,
            wake_cmd,
            json,
        } => {
            handle_attach(&paths, &socket_path, id, pid, wake_cmd, json).await?;
        }
        Command::Detach { id } => {
            handle_detach(&paths, &socket_path, &id).await?;
        }
        Command::Mem { action, agent } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_mem_command(&client, token, action).await?;
        }
        Command::Schedule { action, agent } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_schedule_command(&paths, &client, token, agent.as_deref(), action).await?;
        }
        Command::Thread { action, agent } => {
            handle_thread_command(&paths, &socket_path, run_token, agent, action).await?;
        }
        Command::Watch { action } => {
            handle_watch_command(&paths, &socket_path, run_token, action).await?;
        }
        Command::Source { action } => {
            handle_source_command(&paths, &socket_path, run_token, action).await?;
        }
        Command::WakeDriver { action } => {
            handle_wake_driver_command(action).await?;
        }
        Command::Inbox { agent, json } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_inbox_command(&client, token, json).await?;
        }
        Command::Run { action, agent } => {
            let explicit_run_token = run_token.is_some();
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_run_command(
                &client,
                &paths,
                token,
                action,
                agent.as_deref(),
                explicit_run_token,
            )
            .await?;
        }
        Command::Agent { action } => {
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;

            match action {
                AgentCommand::List => list_agents(&paths, &db).await?,
                AgentCommand::Create {
                    id,
                    role,
                    role_file,
                    pulse,
                    pulse_reason,
                    delivery,
                    wake_cmd,
                    always_on,
                    every,
                    window,
                    active_hours,
                    days,
                    timezone,
                } => {
                    agent_mgmt::create_agent(
                        &paths,
                        &socket_path,
                        CreateAgentArgs {
                            id: id.clone(),
                            role,
                            role_file,
                            pulse,
                            pulse_reason,
                            delivery: delivery.into(),
                            wake_cmd,
                            always_on,
                            every,
                            window,
                            active_hours,
                            days,
                            timezone,
                        },
                    )
                    .await?;
                    println!("agent={id} created");
                }
                AgentCommand::Role {
                    id,
                    set,
                    file,
                    stdin,
                } => {
                    ensure_agent_exists(&paths, &id)?;
                    let content = resolve_role_input(set, file, stdin).await?;
                    match content {
                        Some(content) => {
                            agent_mgmt::update_agent_role(&paths, &socket_path, &id, &content)
                                .await?;
                            println!("agent={id} role=updated");
                        }
                        None => match agent_mgmt::read_role_full(&paths, &id) {
                            Some(role) => print!("{role}"),
                            None => println!("no role"),
                        },
                    }
                }
                AgentCommand::Delete { id } => {
                    agent_mgmt::delete_agent(&paths, &socket_path, &db, &id).await?;
                    println!("agent={id} deleted");
                }
                AgentCommand::Pause { id } => {
                    ensure_agent_exists(&paths, &id)?;
                    db.set_agent_mode(id.clone(), AgentMode::Paused, now_epoch_ms())
                        .await
                        .context("pause agent")?;
                    println!("agent={id} mode=paused");
                }
                AgentCommand::Resume { id } => {
                    ensure_agent_exists(&paths, &id)?;
                    db.set_agent_mode(id.clone(), AgentMode::Active, now_epoch_ms())
                        .await
                        .context("resume agent")?;
                    println!("agent={id} mode=active");
                }
            }
        }
        Command::Runs { action } => {
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;

            match action {
                RunsCommand::Tail { agent, limit } => {
                    let runs = db.list_runs(agent, limit).await.context("list runs")?;
                    print_runs(&runs);
                }
            }
        }
        Command::Hygiene { action } => {
            handle_hygiene_command(&paths, action).await?;
        }
        Command::Cost { action } => {
            handle_cost_command(&paths, action).await?;
        }
    }

    Ok(())
}

fn is_admin_command(command: &Command) -> bool {
    matches!(
        command,
        Command::Init
            | Command::Install { .. }
            | Command::Upgrade { .. }
            | Command::Daemon { .. }
            | Command::Emit { .. }
            | Command::Next { .. }
            | Command::Wait { .. }
            | Command::Attach { .. }
            | Command::Detach { .. }
            | Command::Hygiene { .. }
            | Command::Cost { .. }
            | Command::Agent {
                action: AgentCommand::Create { .. }
                    | AgentCommand::Role { .. }
                    | AgentCommand::Delete { .. }
                    | AgentCommand::Pause { .. }
                    | AgentCommand::Resume { .. }
            }
            | Command::Watch {
                action: WatchCommand::Add { .. } | WatchCommand::Remove { .. }
            }
            | Command::Source {
                action: SourceCommand::Add { .. } | SourceCommand::Remove { .. }
            }
            | Command::WakeDriver { .. }
    )
}

fn resolve_run_token(
    paths: &KairoPaths,
    explicit_run_token: Option<String>,
    agent: Option<&str>,
) -> anyhow::Result<String> {
    if let Some(token) = explicit_run_token {
        return Ok(token);
    }

    if env::var_os("KAIRO_RUN_TOKEN").is_some() {
        bail!("refusing to read a session token when KAIRO_RUN_TOKEN is set");
    }

    match agent {
        Some(agent_id) => session::load_session_token(paths, agent_id)
            .with_context(|| format!("load the session token for agent '{agent_id}'")),
        None => bail!("missing run token: pass --agent <id> or KAIRO_RUN_TOKEN"),
    }
}

async fn ipc_request(client: &IpcClient, request: IpcRequest) -> anyhow::Result<Value> {
    match client
        .request(&request)
        .await
        .context("IPC request failed")?
    {
        IpcResponse::Ok { data } => Ok(data),
        IpcResponse::Err { code, message } => bail!("{code}: {message}"),
    }
}

async fn handle_claim_command(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    agent: String,
    wait_secs: u64,
    print_json: bool,
) -> anyhow::Result<()> {
    let previous_token = session::load_session_token(paths, &agent).ok();
    let client = IpcClient::new(socket_path.to_path_buf())
        .with_timeout(Duration::from_secs(wait_secs.saturating_add(15)));
    let data = ipc_request(
        &client,
        IpcRequest::ClaimWork {
            agent_id: agent.clone(),
            wait_secs,
            previous_token,
        },
    )
    .await?;

    if data.get("claimed").and_then(Value::as_bool) != Some(true) {
        println!("NO_EVENTS");
        return Ok(());
    }

    let run_token = data
        .get("run_token")
        .and_then(Value::as_str)
        .context("claimed response is missing run_token")?;
    session::save_session_token(paths, &agent, run_token)?;

    if print_json {
        let mut data = data;
        if let Some(object) = data.as_object_mut() {
            object.remove("run_token");
        }
        println!("{}", serde_json::to_string_pretty(&data)?);
        return Ok(());
    }

    let run_id = data
        .get("run_id")
        .and_then(Value::as_str)
        .context("claimed response is missing run_id")?;
    let lease_secs = data
        .get("lease_secs")
        .and_then(Value::as_u64)
        .context("claimed response is missing lease_secs")?;
    let prompt = data
        .get("prompt")
        .and_then(Value::as_str)
        .context("claimed response is missing prompt")?;

    println!("run_id={run_id} agent={agent} lease_secs={lease_secs}\n\n{prompt}");
    Ok(())
}

async fn handle_mem_command(
    client: &IpcClient,
    run_token: String,
    action: MemCommand,
) -> anyhow::Result<()> {
    match action {
        MemCommand::Query {
            query,
            entity,
            limit,
        } => {
            let data = ipc_request(
                client,
                IpcRequest::MemQuery {
                    run_token,
                    query,
                    entity_id: entity,
                    limit,
                },
            )
            .await?;

            let memories: Vec<MemoryRecord> = serde_json::from_value(
                data.get("memories")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!([])),
            )
            .context("invalid memory response")?;

            if memories.is_empty() {
                println!("no memories");
            } else {
                for memory in memories {
                    println!(
                        "{} [{}] ({}) {}",
                        memory.id,
                        memory.kind,
                        memory.entity_id.as_deref().unwrap_or("global"),
                        memory.content
                    );
                }
            }
        }
        MemCommand::Put {
            kind,
            entity,
            ttl,
            confidence,
            content,
        } => {
            let ttl_secs = match ttl {
                Some(raw) => Some(parse_duration_secs(&raw)?),
                None => None,
            };

            let data = ipc_request(
                client,
                IpcRequest::MemPut {
                    run_token,
                    entity_id: entity,
                    kind: kind.into(),
                    content,
                    ttl_secs,
                    confidence,
                },
            )
            .await?;

            let id = data
                .get("id")
                .and_then(Value::as_str)
                .context("memory id is missing from the IPC response")?;
            println!("id={id} status=saved");
        }
    }
    Ok(())
}

fn agent_schedule_timezone(
    paths: &KairoPaths,
    agent: Option<&str>,
) -> (ScheduleTimezone, Option<String>) {
    let Some(agent_id) = agent else {
        return (ScheduleTimezone::Local, None);
    };
    match load_agent_by_id(paths, agent_id) {
        Ok(agent) => (
            agent
                .effective_timezone()
                .unwrap_or(ScheduleTimezone::Local),
            agent.agent.timezone.clone(),
        ),
        Err(_) => (ScheduleTimezone::Local, None),
    }
}

fn delay_secs_until(target_ms: i64, now_ms: i64) -> u64 {
    let diff_ms = target_ms.saturating_sub(now_ms).max(1_000);
    u64::try_from(diff_ms.saturating_add(999) / 1_000)
        .unwrap_or(u64::MAX)
        .max(1)
}

async fn handle_schedule_command(
    paths: &KairoPaths,
    client: &IpcClient,
    run_token: String,
    agent: Option<&str>,
    action: ScheduleCommand,
) -> anyhow::Result<()> {
    match action {
        ScheduleCommand::Add {
            delay,
            at,
            between,
            cron,
            event_type,
            reason,
            entity,
            payload,
        } => {
            let provided = usize::from(delay.is_some())
                + usize::from(at.is_some())
                + usize::from(between.is_some())
                + usize::from(cron.is_some());
            if provided != 1 {
                bail!("provide exactly one of --in, --at, --between, or --cron");
            }

            let now_ms = now_epoch_ms();
            let (timezone, agent_timezone) = agent_schedule_timezone(paths, agent);
            let mut delay_secs = None;
            let mut cron_expr = None;
            let mut spec_json = None;

            if let Some(raw) = delay.as_deref() {
                delay_secs = Some(parse_duration_secs(raw)?);
            }
            if let Some(raw) = at.as_deref() {
                let target = parse_at_epoch_ms(raw, now_ms, &timezone)
                    .with_context(|| format!("parse --at '{raw}'"))?;
                delay_secs = Some(delay_secs_until(target, now_ms));
            }
            if let Some(raw) = between.as_deref() {
                let target = parse_between_epoch_ms(raw, now_ms, &timezone)
                    .with_context(|| format!("parse --between '{raw}'"))?;
                delay_secs = Some(delay_secs_until(target, now_ms));
            }
            if let Some(expr) = cron.as_deref() {
                let parsed_timezone = agent_timezone.as_deref().map(parse_timezone).transpose()?;
                if let Some(timezone) = agent_timezone
                    .clone()
                    .filter(|_| parsed_timezone != Some(ScheduleTimezone::Utc))
                {
                    let spec = ScheduleSpec::Cron {
                        expr: expr.to_string(),
                        timezone: Some(timezone),
                    };
                    next_spec_epoch_ms(&spec, now_ms)
                        .with_context(|| format!("invalid cron '{expr}'"))?;
                    spec_json = Some(serde_json::to_string(&spec)?);
                } else {
                    cron_expr = Some(expr.to_string());
                }
            }

            let data = ipc_request(
                client,
                IpcRequest::ScheduleAdd {
                    run_token,
                    delay_secs,
                    cron_expr,
                    spec_json,
                    entity_id: entity,
                    event_type,
                    reason,
                    payload_json: payload,
                },
            )
            .await?;

            let id = data
                .get("id")
                .and_then(Value::as_str)
                .context("schedule id is missing from the IPC response")?;
            let next_run_at = data
                .get("next_run_at")
                .and_then(Value::as_i64)
                .context("next_run_at is missing from the IPC response")?;
            println!("id={id} next_run_at={next_run_at}");
        }
        ScheduleCommand::Cancel { id } => {
            let data = ipc_request(
                client,
                IpcRequest::ScheduleCancel {
                    run_token,
                    schedule_id: id.clone(),
                },
            )
            .await?;

            let cancelled_id = data.get("id").and_then(Value::as_str).unwrap_or(&id);
            println!("id={cancelled_id} status=cancelled");
        }
        ScheduleCommand::List => {
            let data = ipc_request(client, IpcRequest::ScheduleList { run_token }).await?;
            let schedules: Vec<ScheduleRecord> = serde_json::from_value(
                data.get("schedules")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!([])),
            )
            .context("invalid schedule response")?;

            if schedules.is_empty() {
                println!("no schedules");
            } else {
                let (timezone, _) = agent_schedule_timezone(paths, agent);
                let now_ms = now_epoch_ms();
                println!("ID  NEXT_RUN_AT  TYPE  ENTITY  RHYTHM");
                for schedule in schedules {
                    println!(
                        "{}  {}  {}  {}  {}",
                        schedule.id,
                        format_local_timestamp(schedule.next_run_at, now_ms, &timezone),
                        schedule.event_type,
                        schedule.entity_id.as_deref().unwrap_or("global"),
                        schedule_rhythm_label(&schedule)
                    );
                }
            }
        }
    }
    Ok(())
}

fn schedule_rhythm_label(schedule: &ScheduleRecord) -> String {
    if let Some(expr) = schedule.cron_expr.as_deref() {
        return expr.to_string();
    }
    let Some(raw) = schedule.spec_json.as_deref() else {
        return "-".to_string();
    };
    match serde_json::from_str::<ScheduleSpec>(raw) {
        Ok(ScheduleSpec::Cron { expr, .. }) => expr,
        Ok(ScheduleSpec::Every {
            min_secs, max_secs, ..
        }) => {
            format!("every {min_secs}s..{max_secs}s")
        }
        Ok(ScheduleSpec::Window { start, end, .. }) => format!("window {start}-{end}"),
        Err(_) => "spec".to_string(),
    }
}

fn thread_run_token(
    paths: &KairoPaths,
    explicit_run_token: Option<String>,
    agent: Option<&str>,
) -> anyhow::Result<Option<String>> {
    if let Some(token) = explicit_run_token {
        return Ok(Some(token));
    }
    if let Some(token) = env::var_os("KAIRO_RUN_TOKEN")
        .map(|value| value.to_string_lossy().into_owned())
        .filter(|value| !value.is_empty())
    {
        return Ok(Some(token));
    }
    if let Some(agent_id) = agent {
        if let Ok(token) = session::load_session_token(paths, agent_id) {
            if !token.trim().is_empty() {
                return Ok(Some(token));
            }
        }
    }
    Ok(None)
}

async fn handle_thread_command(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    explicit_run_token: Option<String>,
    agent: Option<String>,
    action: ThreadCommand,
) -> anyhow::Result<()> {
    if let Some(token) = thread_run_token(paths, explicit_run_token, agent.as_deref())? {
        let client = IpcClient::new(socket_path.to_path_buf());
        return handle_thread_ipc(&client, token, action).await;
    }

    let agent_id = agent.context("missing --agent for thread command")?;
    ensure_agent_exists(paths, &agent_id)?;
    let db = DbHandle::open(&paths.db_file())
        .await
        .context("open the Kairo database")?;

    match action {
        ThreadCommand::Add {
            title,
            priority,
            entity,
            next_step,
            notes,
        } => {
            let id = db
                .add_thread(NewThread {
                    agent_id,
                    title,
                    priority: priority.into(),
                    entity_id: entity,
                    next_step,
                    notes,
                    now_ms: now_epoch_ms(),
                })
                .await
                .context("open thread")?;
            println!("id={id} status=open");
        }
        ThreadCommand::Update {
            id,
            title,
            status,
            priority,
            entity,
            next_step,
            notes,
        } => {
            let updated = db
                .update_thread(ThreadUpdate {
                    agent_id,
                    id: id.clone(),
                    title,
                    status: status.map(Into::into),
                    priority: priority.map(Into::into),
                    entity_id: entity,
                    next_step,
                    notes,
                    now_ms: now_epoch_ms(),
                })
                .await
                .context("update thread")?;
            if !updated {
                bail!("thread '{id}' not found");
            }
            println!("id={id} status=updated");
        }
        ThreadCommand::Close { id } => {
            let closed = db
                .close_thread(agent_id, id.clone(), now_epoch_ms())
                .await
                .context("close thread")?;
            if !closed {
                bail!("thread '{id}' not found or already closed");
            }
            println!("id={id} status=closed");
        }
        ThreadCommand::List { all, status, limit } => {
            let status: Option<ThreadStatus> = status.map(Into::into);
            let fetch_limit = if status.is_none() && !all {
                limit.saturating_mul(4).max(limit)
            } else {
                limit
            };
            let threads = db
                .list_threads(Some(agent_id), status, fetch_limit)
                .await
                .context("list threads")?;
            print_threads(threads, all || status.is_some(), limit);
        }
    }
    Ok(())
}

async fn handle_thread_ipc(
    client: &IpcClient,
    run_token: String,
    action: ThreadCommand,
) -> anyhow::Result<()> {
    match action {
        ThreadCommand::Add {
            title,
            priority,
            entity,
            next_step,
            notes,
        } => {
            let data = ipc_request(
                client,
                IpcRequest::ThreadAdd {
                    run_token,
                    title,
                    priority: priority.into(),
                    entity_id: entity,
                    next_step,
                    notes,
                },
            )
            .await?;
            let id = data
                .get("id")
                .and_then(Value::as_str)
                .context("thread id is missing from the IPC response")?;
            println!("id={id} status=open");
        }
        ThreadCommand::Update {
            id,
            title,
            status,
            priority,
            entity,
            next_step,
            notes,
        } => {
            let data = ipc_request(
                client,
                IpcRequest::ThreadUpdate {
                    run_token,
                    thread_id: id.clone(),
                    title,
                    status: status.map(Into::into),
                    priority: priority.map(Into::into),
                    entity_id: entity,
                    next_step,
                    notes,
                },
            )
            .await?;
            let updated = data.get("updated").and_then(Value::as_bool) == Some(true);
            if !updated {
                bail!("thread '{id}' was not updated");
            }
            println!("id={id} status=updated");
        }
        ThreadCommand::Close { id } => {
            let data = ipc_request(
                client,
                IpcRequest::ThreadClose {
                    run_token,
                    thread_id: id.clone(),
                },
            )
            .await?;
            let closed = data.get("closed").and_then(Value::as_bool) == Some(true);
            if !closed {
                bail!("thread '{id}' was not closed");
            }
            println!("id={id} status=closed");
        }
        ThreadCommand::List { all, status, limit } => {
            let status: Option<ThreadStatus> = status.map(Into::into);
            let data = ipc_request(
                client,
                IpcRequest::ThreadList {
                    run_token,
                    status,
                    limit,
                },
            )
            .await?;
            let threads: Vec<kairo_core::ThreadRecord> = serde_json::from_value(
                data.get("threads")
                    .cloned()
                    .unwrap_or_else(|| serde_json::json!([])),
            )
            .context("invalid thread response")?;
            print_threads(threads, all || status.is_some(), limit);
        }
    }
    Ok(())
}

fn print_threads(threads: Vec<kairo_core::ThreadRecord>, include_done: bool, limit: usize) {
    let threads = threads
        .into_iter()
        .filter(|thread| include_done || thread.status != ThreadStatus::Done)
        .take(limit);
    let mut printed = 0usize;
    println!("ID  STATUS  PRIORITY  TITLE  NEXT_STEP");
    for thread in threads {
        printed += 1;
        println!(
            "{}  {}  {}  {}  {}",
            thread.id,
            thread.status,
            thread.priority,
            thread.title,
            thread.next_step.as_deref().unwrap_or("-")
        );
    }
    if printed == 0 {
        println!("no threads");
    }
}

async fn handle_watch_command(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    explicit_run_token: Option<String>,
    action: WatchCommand,
) -> anyhow::Result<()> {
    match action {
        WatchCommand::Add {
            agent,
            id,
            cmd,
            every,
            mode,
            event_type,
            entity,
            reason,
            active_hours,
            emit_initial,
        } => {
            ensure_agent_exists(paths, &agent)?;
            if cmd.trim().is_empty() {
                bail!("watcher command cannot be empty");
            }
            let interval_secs = parse_duration_secs(&every)
                .with_context(|| format!("parse watcher interval '{every}'"))?;
            if interval_secs < 10 {
                bail!("watcher interval must be at least 10s");
            }
            if let Some(active_hours) = active_hours.as_deref() {
                parse_time_window(active_hours)
                    .with_context(|| format!("parse watcher active hours '{active_hours}'"))?;
            }
            let interval_ms =
                i64::try_from(interval_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
            let next_check_at = now_epoch_ms().saturating_add(interval_ms);
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let watcher = NewWatcher {
                id,
                agent_id: agent.clone(),
                cmd,
                interval_secs,
                mode: mode.into(),
                event_type,
                entity_id: entity,
                reason,
                active_hours,
                emit_initial,
                next_check_at,
            };
            let id = db.add_watcher(watcher).await.context("add watcher")?;
            agent_mgmt::reload_agents_best_effort(socket_path).await;
            println!("id={id} agent={agent} status=watching");
        }
        WatchCommand::Remove { id } => {
            if id.starts_with("cfg:") {
                bail!("operator-configured watchers cannot be removed by an agent");
            }
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let watcher = db
                .list_watchers(None, false)
                .await
                .context("list watchers")?
                .into_iter()
                .find(|watcher| watcher.id == id)
                .with_context(|| format!("watcher '{id}' not found"))?;
            let removed = db
                .remove_watcher(watcher.agent_id, id.clone())
                .await
                .context("remove watcher")?;
            if !removed {
                bail!("watcher '{id}' not found");
            }
            agent_mgmt::reload_agents_best_effort(socket_path).await;
            println!("id={id} status=removed");
        }
        WatchCommand::List { agent, all } => {
            let only_enabled = !all;
            let token = explicit_run_token.or_else(|| {
                env::var_os("KAIRO_RUN_TOKEN")
                    .map(|value| value.to_string_lossy().into_owned())
                    .filter(|value| !value.is_empty())
            });
            if let Some(token) = token {
                let client = IpcClient::new(socket_path.to_path_buf());
                let data = ipc_request(
                    &client,
                    IpcRequest::WatchList {
                        run_token: token,
                        only_enabled,
                    },
                )
                .await?;
                let watchers: Vec<kairo_core::WatcherRecord> = serde_json::from_value(
                    data.get("watchers")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!([])),
                )
                .context("invalid watcher response")?;
                print_watchers(watchers);
            } else {
                let db = DbHandle::open(&paths.db_file())
                    .await
                    .context("open the Kairo database")?;
                let watchers = db
                    .list_watchers(agent, only_enabled)
                    .await
                    .context("list watchers")?;
                print_watchers(watchers);
            }
        }
    }
    Ok(())
}

fn print_watchers(watchers: Vec<kairo_core::WatcherRecord>) {
    if watchers.is_empty() {
        println!("no watchers");
        return;
    }
    let now_ms = now_epoch_ms();
    println!("ID  AGENT  EVERY  MODE  NEXT_CHECK  LAST  STATUS  REASON");
    for watcher in watchers {
        println!(
            "{}  {}  {}s  {}  {}  {}  {}  {}",
            watcher.id,
            watcher.agent_id,
            watcher.interval_secs,
            watcher.mode,
            format_local_timestamp(watcher.next_check_at, now_ms, &ScheduleTimezone::Local),
            watcher.last_excerpt.as_deref().unwrap_or("-"),
            if watcher.enabled {
                "watching"
            } else {
                "paused"
            },
            watcher.reason.as_deref().unwrap_or(&watcher.event_type)
        );
    }
}

async fn handle_source_command(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    run_token: Option<String>,
    action: SourceCommand,
) -> anyhow::Result<()> {
    match action {
        SourceCommand::Add { id, cmd, every } => {
            if cmd.trim().is_empty() {
                bail!("source command cannot be empty");
            }
            let interval_secs = parse_duration_secs(&every)
                .with_context(|| format!("parse source interval '{every}'"))?;
            if interval_secs < MIN_SOURCE_INTERVAL_SECS {
                bail!("source interval must be at least {MIN_SOURCE_INTERVAL_SECS}s");
            }
            let interval_ms =
                i64::try_from(interval_secs.saturating_mul(1_000)).unwrap_or(i64::MAX);
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let id = db
                .add_source(NewSource {
                    id,
                    cmd,
                    interval_secs,
                    next_check_at: now_epoch_ms().saturating_add(interval_ms),
                })
                .await
                .context("add source")?;
            agent_mgmt::reload_agents_best_effort(socket_path).await;
            println!("id={id} status=active");
        }
        SourceCommand::Remove { id } => {
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let removed = db
                .remove_source(id.clone())
                .await
                .context("remove source")?;
            if !removed {
                bail!("source {id} not found");
            }
            agent_mgmt::reload_agents_best_effort(socket_path).await;
            println!("id={id} status=removed");
        }
        SourceCommand::List { all } => {
            let only_enabled = !all;
            let token = run_token.or_else(|| {
                env::var_os("KAIRO_RUN_TOKEN").map(|value| value.to_string_lossy().into_owned())
            });
            let sources = if let Some(token) = token {
                let client = IpcClient::new(socket_path.to_path_buf());
                let data = ipc_request(
                    &client,
                    IpcRequest::SourceList {
                        run_token: token,
                        only_enabled,
                    },
                )
                .await?;
                serde_json::from_value(
                    data.get("sources")
                        .cloned()
                        .unwrap_or_else(|| serde_json::json!([])),
                )
                .context("invalid source response")?
            } else {
                let db = DbHandle::open(&paths.db_file())
                    .await
                    .context("open the Kairo database")?;
                db.list_sources(only_enabled)
                    .await
                    .context("list sources")?
            };
            print_sources(sources);
        }
    }
    Ok(())
}

fn print_sources(sources: Vec<SourceRecord>) {
    if sources.is_empty() {
        println!("no sources");
        return;
    }
    println!("ID  ENABLED  EVERY  CURSOR  CMD");
    for source in sources {
        println!(
            "{}  {}  {}s  {}  {}",
            source.id,
            if source.enabled { "yes" } else { "no" },
            source.interval_secs,
            source.cursor.as_deref().unwrap_or("-"),
            source.cmd
        );
    }
}

async fn handle_wake_driver_command(action: WakeDriverCommand) -> anyhow::Result<()> {
    match action {
        WakeDriverCommand::Opencode {
            session,
            agent,
            event_type,
            reason,
            mode,
        } => {
            let event_type = driver_event_type(event_type);
            let reason = driver_reason(reason);
            let mode = parse_wake_mode(&mode)?;
            wake::run_opencode_wake(
                &session,
                &agent,
                event_type.as_deref(),
                reason.as_deref(),
                mode,
            )
            .await
        }
        WakeDriverCommand::Tmux {
            pane,
            agent,
            event_type,
            reason,
            mode,
        } => {
            let event_type = driver_event_type(event_type);
            let reason = driver_reason(reason);
            let mode = parse_wake_mode(&mode)?;
            wake::run_tmux_wake(
                &pane,
                &agent,
                event_type.as_deref(),
                reason.as_deref(),
                mode,
            )
            .await
        }
    }
}

fn parse_wake_mode(raw: &str) -> anyhow::Result<WakeMode> {
    match raw {
        "wake" => Ok(WakeMode::Wake),
        "steer" => Ok(WakeMode::Steer),
        _ => bail!("invalid wake mode"),
    }
}

fn driver_event_type(event_type: Option<String>) -> Option<String> {
    event_type
        .or_else(|| env::var("KAIRO_EVENT_TYPE").ok())
        .filter(|value| !value.trim().is_empty())
}

fn driver_reason(reason: Option<String>) -> Option<String> {
    reason
        .or_else(|| env::var("KAIRO_EVENT_REASON").ok())
        .filter(|value| !value.trim().is_empty())
}

async fn handle_inbox_command(
    client: &IpcClient,
    run_token: String,
    as_json: bool,
) -> anyhow::Result<()> {
    let data = ipc_request(client, IpcRequest::DrainInbox { run_token }).await?;
    if as_json {
        println!("{}", serde_json::to_string_pretty(&data)?);
    } else {
        let text = data
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or("NO_EVENTS\n");
        print!("{text}");
    }
    Ok(())
}

async fn handle_run_command(
    client: &IpcClient,
    paths: &KairoPaths,
    run_token: String,
    action: RunCommand,
    agent: Option<&str>,
    explicit_run_token: bool,
) -> anyhow::Result<()> {
    match action {
        RunCommand::Heartbeat => {
            let data = ipc_request(client, IpcRequest::RunHeartbeat { run_token }).await?;
            let run_id = data
                .get("run_id")
                .and_then(Value::as_str)
                .context("run_id is missing from the heartbeat response")?;
            if let Some(leased_until) = data.get("leased_until").and_then(Value::as_i64) {
                println!("run_id={run_id} leased_until={leased_until}");
            } else {
                println!("run_id={run_id} renewed=true");
            }
        }
        RunCommand::Finish { status, summary } => {
            let data = ipc_request(
                client,
                IpcRequest::RunFinish {
                    run_token,
                    status: status.into(),
                    summary,
                },
            )
            .await?;

            if data.get("completed").and_then(Value::as_bool) != Some(true) {
                bail!("run finish was not confirmed by the daemon");
            }
            if let Some(agent_id) = agent {
                if !explicit_run_token {
                    session::remove_session_token(paths, agent_id);
                }
            }
            let run_id = data
                .get("run_id")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let status = data
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            let more_events = data.get("more_events").and_then(Value::as_u64).unwrap_or(0);
            println!("run_id={run_id} status={status} more_events={more_events}");
        }
    }
    Ok(())
}

async fn handle_cost_command(paths: &KairoPaths, action: CostCommand) -> anyhow::Result<()> {
    match action {
        CostCommand::Report { days, agent } => {
            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;
            let window_ms = i64::try_from(days.saturating_mul(86_400_000)).unwrap_or(i64::MAX);
            let since_ms = now_epoch_ms().saturating_sub(window_ms);
            let rows = db
                .cost_report(since_ms, agent)
                .await
                .context("aggregate costs")?;
            print_cost_report(&rows);
        }
    }
    Ok(())
}

fn print_cost_report(rows: &[CostReportRow]) {
    if rows.is_empty() {
        println!("no runs");
        return;
    }

    println!("AGENT  STAGE  RUNS  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD");
    let mut total_runs = 0u64;
    let mut total_in = 0i64;
    let mut total_cached = 0i64;
    let mut total_out = 0i64;
    let mut total_cost = 0.0f64;

    for row in rows {
        println!(
            "{}  {}  {}  {}  {}  {}  {:.6}",
            row.agent_id,
            row.stage,
            row.run_count,
            row.tokens_in,
            row.tokens_cached,
            row.tokens_out,
            row.cost_usd
        );
        total_runs = total_runs.saturating_add(row.run_count);
        total_in = total_in.saturating_add(row.tokens_in);
        total_cached = total_cached.saturating_add(row.tokens_cached);
        total_out = total_out.saturating_add(row.tokens_out);
        total_cost += row.cost_usd;
    }

    println!(
        "TOTAL  -  {}  {}  {}  {}  {:.6}",
        total_runs, total_in, total_cached, total_out, total_cost
    );
}

async fn handle_hygiene_command(paths: &KairoPaths, action: HygieneCommand) -> anyhow::Result<()> {
    match action {
        HygieneCommand::Run { agent } => {
            let global = load_global_config(&paths.config_file())
                .with_context(|| format!("load {}", paths.config_file().display()))?;
            let agents = load_all_agents(&paths.agents_dir()).context("load agents")?;

            let mut selected: Vec<&AgentConfig> = match agent.as_deref() {
                Some(id) => agents
                    .iter()
                    .filter(|candidate| candidate.agent.id == id)
                    .collect(),
                None => agents.iter().collect(),
            };
            if selected.is_empty() {
                match agent.as_deref() {
                    Some(id) => bail!("agent '{id}' is not configured"),
                    None => bail!("no agents configured"),
                }
            }
            selected.sort_by(|left, right| left.agent.id.cmp(&right.agent.id));

            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;

            for agent in selected {
                let report =
                    hygiene::run_memory_hygiene(paths, &db, &global, agent, now_epoch_ms())
                        .await
                        .with_context(|| format!("run hygiene for agent '{}'", agent.agent.id))?;
                println!(
                    "agent={} expired={} archived={} merged={} cost={:.6}",
                    report.agent_id,
                    report.expired_archived,
                    report.consolidated_archived,
                    report.merged_created,
                    report.cost_usd
                );
            }
        }
    }

    Ok(())
}

async fn handle_daemon_background(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
) -> anyhow::Result<()> {
    let probe = IpcClient::new(socket_path.to_path_buf()).with_timeout(Duration::from_millis(500));
    if matches!(
        probe.request(&IpcRequest::Ping).await,
        Ok(IpcResponse::Ok { .. })
    ) {
        bail!("a daemon is already running at {}", socket_path.display());
    }

    let binary = env::current_exe().context("resolve the Kairo binary")?;
    let absolute_home =
        std::path::absolute(paths.home()).context("resolve the absolute Kairo home")?;
    let log_path = paths.daemon_log_file();
    let log = open_daemon_log(&log_path)?;
    let log_error = log.try_clone().context("clone the daemon log handle")?;

    let mut command = tokio::process::Command::new(binary);
    command
        .arg("--home")
        .arg(&absolute_home)
        .args(["daemon", "start"])
        .env_remove("KAIRO_RUN_TOKEN")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log))
        .stderr(Stdio::from(log_error));
    crate::process::configure_process_group(&mut command);
    let child = command.spawn().context("start the background daemon")?;

    wait_for_daemon_ping(socket_path, Duration::from_secs(5)).await?;
    println!(
        "daemon started home={} pid={}",
        paths.home().display(),
        child.id().unwrap_or(0)
    );
    Ok(())
}

fn open_daemon_log(path: &std::path::Path) -> anyhow::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("create daemon log directory {}", parent.display()))?;
    }
    let mut options = OpenOptions::new();
    options.create(true).append(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options
        .open(path)
        .with_context(|| format!("open daemon log {}", path.display()))
}

async fn wait_for_daemon_ping(
    socket_path: &std::path::Path,
    timeout: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        let client =
            IpcClient::new(socket_path.to_path_buf()).with_timeout(Duration::from_millis(500));
        if matches!(
            client.request(&IpcRequest::Ping).await,
            Ok(IpcResponse::Ok { .. })
        ) {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            bail!("daemon did not answer on {}", socket_path.display());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_socket_close(
    socket_path: &std::path::Path,
    timeout: Duration,
) -> anyhow::Result<()> {
    let deadline = tokio::time::Instant::now() + timeout;
    while socket_path.exists() {
        if tokio::time::Instant::now() >= deadline {
            bail!("daemon socket {} did not close", socket_path.display());
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

async fn handle_attach(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    agent_id: String,
    pid: Option<i64>,
    wake_cmd: Option<String>,
    as_json: bool,
) -> anyhow::Result<()> {
    let agent = load_agent_by_id(paths, &agent_id)?;
    let explicit_wake = wake_cmd.filter(|cmd| !cmd.trim().is_empty());
    let config_wake = agent
        .session
        .wake_cmd
        .clone()
        .filter(|command| !command.trim().is_empty());
    let config_wake_has_priority =
        agent.session.delivery == SessionDelivery::Wake && config_wake.is_some();
    let (effective_wake_cmd, wake_label) = if explicit_wake.is_some() {
        (explicit_wake, "custom".to_string())
    } else if config_wake_has_priority {
        (None, "config".to_string())
    } else if let Some(detected) = wake::detect_host_wake_cmd(&agent_id) {
        (
            Some(detected.wake_cmd),
            format!("auto({})", detected.driver),
        )
    } else if config_wake.is_some() {
        (config_wake, "custom".to_string())
    } else {
        (None, "pull".to_string())
    };
    let now_ms = now_epoch_ms();
    let attachment = SessionAttachment {
        agent_id: agent_id.clone(),
        session_pid: pid.or_else(agent_mgmt::detect_host_session_pid),
        wake_cmd: effective_wake_cmd,
        attached_at: now_ms,
        last_seen_at: now_ms,
    };

    let db = DbHandle::open(&paths.db_file())
        .await
        .context("open the Kairo database")?;
    let client = IpcClient::new(socket_path.to_path_buf()).with_timeout(Duration::from_secs(2));
    if ipc_alive(&client).await {
        let response = client
            .request(&IpcRequest::AttachSession {
                agent_id: agent_id.clone(),
                session_pid: attachment.session_pid,
                wake_cmd: attachment.wake_cmd.clone(),
            })
            .await
            .context("attach the session over IPC")?;
        if let IpcResponse::Err { code, message } = response {
            bail!("{code}: {message}");
        }
    } else {
        db.attach_session(attachment.clone())
            .await
            .context("attach the session")?;
    }

    let attachment = db
        .get_session_attachment(agent_id.clone())
        .await
        .context("read the session attachment")?
        .unwrap_or(attachment);
    let pending_count = db
        .count_pending_events(Some(agent_id.clone()))
        .await
        .context("count pending events")?;
    let output = agent_mgmt::build_attach_output(
        paths,
        &db,
        &agent,
        &attachment,
        pending_count,
        &wake_label,
        as_json,
    )
    .await?;
    print!("{output}");
    if !output.ends_with('\n') {
        println!();
    }
    Ok(())
}

async fn handle_detach(
    paths: &KairoPaths,
    socket_path: &std::path::Path,
    agent_id: &str,
) -> anyhow::Result<()> {
    ensure_agent_exists(paths, agent_id)?;
    let db = DbHandle::open(&paths.db_file())
        .await
        .context("open the Kairo database")?;
    let client = IpcClient::new(socket_path.to_path_buf()).with_timeout(Duration::from_secs(2));
    if ipc_alive(&client).await {
        let response = client
            .request(&IpcRequest::DetachSession {
                agent_id: agent_id.to_string(),
            })
            .await
            .context("detach the session over IPC")?;
        if let IpcResponse::Err { code, message } = response {
            bail!("{code}: {message}");
        }
    } else {
        db.detach_session(agent_id.to_string())
            .await
            .context("detach the session")?;
    }
    session::remove_session_token(paths, agent_id);
    println!("detached agent={agent_id}");
    Ok(())
}

async fn ipc_alive(client: &IpcClient) -> bool {
    matches!(
        client.request(&IpcRequest::Ping).await,
        Ok(IpcResponse::Ok { .. })
    )
}

async fn resolve_role_input(
    set: Option<String>,
    file: Option<std::path::PathBuf>,
    stdin: bool,
) -> anyhow::Result<Option<String>> {
    let provided = usize::from(set.is_some()) + usize::from(file.is_some()) + usize::from(stdin);
    if provided > 1 {
        bail!("provide only one of --set, --file, or --stdin");
    }
    if let Some(role) = set {
        return Ok(Some(role));
    }
    if let Some(path) = file {
        return Ok(Some(
            fs::read_to_string(&path)
                .with_context(|| format!("read role file {}", path.display()))?,
        ));
    }
    if stdin {
        let mut role = String::new();
        tokio::io::stdin()
            .read_to_string(&mut role)
            .await
            .context("read the role from stdin")?;
        return Ok(Some(role));
    }
    Ok(None)
}

fn load_agent_by_id(paths: &KairoPaths, agent_id: &str) -> anyhow::Result<AgentConfig> {
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id '{agent_id}'");
    }
    load_all_agents(&paths.agents_dir())
        .context("load agents")?
        .into_iter()
        .find(|agent| agent.agent.id == agent_id)
        .with_context(|| format!("agent '{agent_id}' does not exist"))
}

async fn list_agents(paths: &KairoPaths, db: &DbHandle) -> anyhow::Result<()> {
    let mut agents = load_all_agents(&paths.agents_dir()).context("load agents")?;
    agents.sort_by(|left, right| left.agent.id.cmp(&right.agent.id));

    if agents.is_empty() {
        println!("no agents");
        return Ok(());
    }

    let modes = db.get_agent_modes().await.context("read agent modes")?;
    let mut attachments = db
        .list_session_attachments()
        .await
        .context("read live attachments")?
        .into_iter()
        .map(|attachment| (attachment.agent_id.clone(), attachment))
        .collect::<std::collections::HashMap<_, _>>();

    println!("ID  STATUS  PENDING  LAST_RUN  ROLE");
    for agent in agents {
        let agent_id = &agent.agent.id;
        let mode = modes.get(agent_id).copied().unwrap_or(agent.agent.mode);
        let attachment = attachments.remove(agent_id);
        let attached_alive = attachment
            .as_ref()
            .is_some_and(|attachment| attachment.session_pid.is_none_or(agent_mgmt::is_pid_alive));
        let status = if mode == AgentMode::Paused {
            "paused"
        } else if attached_alive {
            "online"
        } else if agent.session.require_attach {
            "offline"
        } else {
            "active"
        };
        let pending = db
            .count_pending_events(Some(agent_id.clone()))
            .await
            .context("count pending events")?;
        let last_run = db
            .list_runs(Some(agent_id.clone()), 1)
            .await
            .context("read the last run")?
            .first()
            .map_or_else(|| "-".to_string(), |run| run.id.clone());
        let role =
            agent_mgmt::read_role_summary(paths, agent_id).unwrap_or_else(|| "-".to_string());
        println!("{agent_id}  {status}  {pending}  {last_run}  {role}");
    }
    Ok(())
}

fn ensure_agent_exists(paths: &KairoPaths, agent_id: &str) -> anyhow::Result<()> {
    let agents = load_all_agents(&paths.agents_dir()).context("load agents")?;
    if agents.iter().any(|agent| agent.agent.id == agent_id) {
        Ok(())
    } else {
        bail!("agent '{agent_id}' does not exist")
    }
}

fn print_runs(runs: &[RunRecord]) {
    if runs.is_empty() {
        println!("no runs");
        return;
    }

    println!(
        "ID  AGENT  STATUS  STAGE  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD  STARTED_AT  FINISHED_AT"
    );
    for run in runs {
        let finished_at = run
            .finished_at
            .map_or_else(|| "-".to_string(), |value| value.to_string());
        println!(
            "{}  {}  {}  {}  {}  {}  {}  {:.6}  {}  {}",
            run.id,
            run.agent_id,
            run.status,
            run.stage,
            run.tokens_in,
            run.tokens_cached,
            run.tokens_out,
            run.cost_usd,
            run.started_at,
            finished_at
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    fn parse(args: &[&str]) -> Cli {
        Cli::try_parse_from(std::iter::once("kairo").chain(args.iter().copied()))
            .expect("valid CLI")
    }

    #[test]
    fn admin_commands_are_blocked_inside_an_agent_run() {
        for args in [
            vec!["init"],
            vec!["install", "--dir", "/tmp/kairo-skills"],
            vec!["upgrade", "--check"],
            vec!["daemon", "start"],
            vec!["daemon", "status"],
            vec!["daemon", "stop"],
            vec!["emit", "--agent", "example", "--type", "message"],
            vec!["next", "--agent", "example"],
            vec!["wait", "--agent", "example"],
            vec!["attach", "example"],
            vec!["detach", "example"],
            vec!["hygiene", "run"],
            vec!["cost", "report"],
            vec!["agent", "create", "example-2"],
            vec!["agent", "role", "example", "--set", "role"],
            vec!["agent", "delete", "example"],
            vec!["agent", "pause", "example"],
            vec!["agent", "resume", "example"],
            vec![
                "watch", "add", "example", "--cmd", "true", "--every", "10s", "--reason", "x",
            ],
            vec!["watch", "remove", "wat_1"],
            vec![
                "wake-driver",
                "opencode",
                "--session",
                "session-1",
                "--agent",
                "example",
            ],
            vec!["source", "add", "--cmd", "true", "--every", "5s"],
            vec!["source", "remove", "src_1"],
        ] {
            assert!(
                is_admin_command(&parse(&args).command),
                "command should be admin: {args:?}"
            );
        }
    }

    #[test]
    fn read_only_commands_stay_available_inside_an_agent_run() {
        assert!(!is_admin_command(&parse(&["runs", "tail"]).command));
        assert!(!is_admin_command(&parse(&["agent", "list"]).command));
        assert!(!is_admin_command(
            &parse(&["mem", "query", "hello"]).command
        ));
        assert!(!is_admin_command(&parse(&["schedule", "list"]).command));
        assert!(!is_admin_command(&parse(&["watch", "list"]).command));
        assert!(!is_admin_command(&parse(&["thread", "list"]).command));
        assert!(!is_admin_command(&parse(&["source", "list"]).command));
        assert!(!is_admin_command(
            &parse(&["inbox", "--agent", "example"]).command
        ));
    }

    #[test]
    fn absolute_schedule_delay_rounds_up_to_the_next_second() {
        assert_eq!(delay_secs_until(1_000_000, 1_000_000), 1);
        assert_eq!(delay_secs_until(1_000_500, 1_000_000), 1);
        assert_eq!(delay_secs_until(1_001_001, 1_000_000), 2);
        assert_eq!(delay_secs_until(1_059_000, 1_000_000), 59);
    }

    #[test]
    fn explicit_run_token_wins_over_the_environment_block() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        std::env::set_var("KAIRO_RUN_TOKEN", "rt_env");
        let token = resolve_run_token(&paths, Some("rt_explicit".to_string()), Some("agent-a"))
            .expect("explicit token");
        std::env::remove_var("KAIRO_RUN_TOKEN");

        assert_eq!(token, "rt_explicit");
    }

    #[tokio::test]
    async fn empty_run_token_also_blocks_admin_commands() {
        static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _lock = ENV_LOCK.lock().await;
        std::env::set_var("KAIRO_RUN_TOKEN", "");
        let dir = tempfile::tempdir().expect("tempdir");
        let home = dir.path().to_str().expect("home UTF-8");
        let cli =
            Cli::try_parse_from(["kairo", "--home", home, "cost", "report"]).expect("valid CLI");

        let error = run_cli(cli)
            .await
            .expect_err("an empty token must also block administrative commands");
        std::env::remove_var("KAIRO_RUN_TOKEN");

        assert!(
            format!("{error:#}").contains("administrative command blocked"),
            "error: {error:#}"
        );
    }
}

#[cfg(test)]
mod session_token_resolution_tests {
    use super::*;

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    struct EnvGuard;

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            std::env::remove_var("KAIRO_RUN_TOKEN");
        }
    }

    #[tokio::test]
    async fn environment_run_token_blocks_session_token_lookup() {
        let _lock = ENV_LOCK.lock().await;
        let _guard = EnvGuard;
        std::env::remove_var("KAIRO_RUN_TOKEN");
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        session::save_session_token(&paths, "agent-a", "rt_session").expect("save token");

        std::env::set_var("KAIRO_RUN_TOKEN", "rt_env");
        let error = resolve_run_token(&paths, None, Some("agent-a"))
            .expect_err("environment token must block session lookup");

        assert!(format!("{error:#}").contains("refusing to read a session token"));
    }

    #[tokio::test]
    async fn agent_resolution_loads_the_session_token() {
        let _lock = ENV_LOCK.lock().await;
        let _guard = EnvGuard;
        std::env::remove_var("KAIRO_RUN_TOKEN");
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        session::save_session_token(&paths, "agent-a", "rt_session").expect("save token");

        let token = resolve_run_token(&paths, None, Some("agent-a")).expect("session token");

        assert_eq!(token, "rt_session");
    }

    #[tokio::test]
    async fn missing_agent_and_token_is_an_error() {
        let _lock = ENV_LOCK.lock().await;
        let _guard = EnvGuard;
        std::env::remove_var("KAIRO_RUN_TOKEN");
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));

        let error = resolve_run_token(&paths, None, None).expect_err("missing token");

        assert!(format!("{error:#}").contains("missing run token"));
    }
}
