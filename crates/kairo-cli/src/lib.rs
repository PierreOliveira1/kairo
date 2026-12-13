//! Kairo CLI: commands, initialization, and daemon.

pub mod cli;
pub mod daemon;
pub mod hooks;
pub mod hygiene;
pub mod init;
pub mod ipc_handler;
pub mod llm;
pub mod process;
pub mod prompt;
pub mod session;
pub mod triage;

use std::env;
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    load_all_agents, load_global_config, now_epoch_ms, parse_duration_secs, AgentConfig, AgentMode,
    KairoPaths, MemoryRecord, NewEvent, RunRecord, ScheduleRecord,
};
use kairo_db::{CostReportRow, DbHandle, EmitResult};
use kairo_ipc::{IpcClient, IpcRequest, IpcResponse, MAX_WAIT_SECS};
use serde_json::Value;

use crate::cli::{
    AgentCommand, Cli, Command, CostCommand, DaemonCommand, HygieneCommand, MemCommand, RunCommand,
    RunsCommand, ScheduleCommand,
};
use crate::daemon::resolve_workspace;

/// Executes a parsed CLI command.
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
        Command::Daemon { action } => match action {
            DaemonCommand::Start { once } => {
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
        Command::Mem { action, agent } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_mem_command(&client, token, action).await?;
        }
        Command::Schedule { action, agent } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let client = IpcClient::new(socket_path);
            handle_schedule_command(&client, token, action).await?;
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
            match &action {
                AgentCommand::List => {}
                AgentCommand::Pause { id } | AgentCommand::Resume { id } => {
                    ensure_agent_exists(&paths, id)?;
                }
            }

            let db = DbHandle::open(&paths.db_file())
                .await
                .context("open the Kairo database")?;

            match action {
                AgentCommand::List => list_agents(&paths, &db).await?,
                AgentCommand::Pause { id } => {
                    db.set_agent_mode(id.clone(), AgentMode::Paused, now_epoch_ms())
                        .await
                        .context("pause agent")?;
                    println!("agent={id} mode=paused");
                }
                AgentCommand::Resume { id } => {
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
            | Command::Daemon { .. }
            | Command::Emit { .. }
            | Command::Next { .. }
            | Command::Wait { .. }
            | Command::Hygiene { .. }
            | Command::Cost { .. }
            | Command::Agent {
                action: AgentCommand::Pause { .. } | AgentCommand::Resume { .. }
            }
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

async fn handle_schedule_command(
    client: &IpcClient,
    run_token: String,
    action: ScheduleCommand,
) -> anyhow::Result<()> {
    match action {
        ScheduleCommand::Add {
            delay,
            cron,
            event_type,
            reason,
            entity,
            payload,
        } => {
            let delay_secs = match (&delay, &cron) {
                (Some(_), Some(_)) | (None, None) => {
                    bail!("provide exactly one of --in or --cron");
                }
                (Some(raw), None) => Some(parse_duration_secs(raw)?),
                (None, Some(_)) => None,
            };

            let data = ipc_request(
                client,
                IpcRequest::ScheduleAdd {
                    run_token,
                    delay_secs,
                    cron_expr: cron,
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
                println!("ID  NEXT_RUN_AT  TYPE  ENTITY  CRON");
                for schedule in schedules {
                    println!(
                        "{}  {}  {}  {}  {}",
                        schedule.id,
                        schedule.next_run_at,
                        schedule.event_type,
                        schedule.entity_id.as_deref().unwrap_or("global"),
                        schedule.cron_expr.as_deref().unwrap_or("-")
                    );
                }
            }
        }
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

async fn list_agents(paths: &KairoPaths, db: &DbHandle) -> anyhow::Result<()> {
    let mut agents = load_all_agents(&paths.agents_dir()).context("load agents")?;
    agents.sort_by(|left, right| left.agent.id.cmp(&right.agent.id));

    if agents.is_empty() {
        println!("no agents");
        return Ok(());
    }

    let modes = db.get_agent_modes().await.context("read agent modes")?;
    println!("ID  MODE  PENDING  WORKSPACE");
    for agent in agents {
        let mode = modes
            .get(&agent.agent.id)
            .copied()
            .unwrap_or(agent.agent.mode);
        let pending = db
            .count_pending_events(Some(agent.agent.id.clone()))
            .await
            .context("count pending events")?;
        let workspace = resolve_workspace(paths.home(), &agent.agent.workspace);
        println!(
            "{}  {}  {}  {}",
            agent.agent.id,
            mode,
            pending,
            workspace.display()
        );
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
            vec!["daemon", "start"],
            vec!["emit", "--agent", "example", "--type", "message"],
            vec!["next", "--agent", "example"],
            vec!["wait", "--agent", "example"],
            vec!["hygiene", "run"],
            vec!["cost", "report"],
            vec!["agent", "pause", "example"],
            vec!["agent", "resume", "example"],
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
