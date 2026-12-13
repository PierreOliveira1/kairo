//! Kairo CLI: commands, initialization, and daemon.

pub mod cli;
pub mod daemon;
pub mod hooks;
pub mod hygiene;
pub mod init;
pub mod ipc_handler;
pub mod prompt;
pub mod session;
pub mod shim;
pub mod tools;
pub mod triage;

use std::env;
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    compute_approval_hash, load_all_agents, load_global_config, load_runners_config, now_epoch_ms,
    parse_duration_secs, AgentConfig, AgentMode, ApprovalStatus, KairoPaths, MemoryRecord,
    NewEvent, RunRecord, ScheduleRecord, ToolDecision,
};
use kairo_db::{CostReportRow, DbHandle, EmitResult, NewToolAudit};
use kairo_ipc::{IpcClient, IpcRequest, IpcResponse, MAX_WAIT_SECS};
use kairo_vault::Vault;
use serde_json::{json, Value};
use tokio::io::AsyncReadExt;
use zeroize::Zeroizing;

use crate::cli::{
    AgentCommand, ApprovalsCommand, Cli, Command, CostCommand, DaemonCommand, HygieneCommand,
    MemCommand, RunCommand, RunsCommand, ScheduleCommand, VaultCommand,
};
use crate::daemon::resolve_workspace;
use crate::tools::{
    ensure_tool_secrets_allowed, execute_real_tool, open_vault_if_needed, truncate_tool_output,
};

/// Executes a parsed CLI command and returns the process exit code.
pub async fn run_cli(cli: Cli) -> anyhow::Result<i32> {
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
        Command::Agent { action } => {
            match &action {
                AgentCommand::List => {}
                AgentCommand::Pause { id } => ensure_agent_exists(&paths, id)?,
                AgentCommand::Mode { id, .. } => ensure_agent_exists(&paths, id)?,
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
                AgentCommand::Mode { id, mode } => {
                    let mode: AgentMode = mode.into();
                    db.set_agent_mode(id.clone(), mode, now_epoch_ms())
                        .await
                        .context("set the agent mode")?;
                    println!("agent={id} mode={mode}");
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
        Command::Exec { agent, command } => {
            let token = resolve_run_token(&paths, run_token, agent.as_deref())?;
            let Some((tool_name, argv)) = command.split_first() else {
                bail!("exec requires a tool name");
            };
            let code = shim::exec_tool_via_ipc(socket_path, token, tool_name, argv.to_vec()).await;
            return Ok(code);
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
        Command::Vault { action } => {
            handle_vault_command(&paths, action).await?;
        }
        Command::Approvals { action } => {
            handle_approvals_command(&paths, action).await?;
        }
        Command::Hygiene { action } => {
            handle_hygiene_command(&paths, action).await?;
        }
        Command::Cost { action } => {
            handle_cost_command(&paths, action).await?;
        }
    }

    Ok(0)
}

fn is_admin_command(command: &Command) -> bool {
    matches!(
        command,
        Command::Init
            | Command::Daemon { .. }
            | Command::Emit { .. }
            | Command::Next { .. }
            | Command::Wait { .. }
            | Command::Vault { .. }
            | Command::Hygiene { .. }
            | Command::Cost { .. }
            | Command::Approvals {
                action: ApprovalsCommand::Approve { .. } | ApprovalsCommand::Reject { .. }
            }
            | Command::Agent {
                action: AgentCommand::Pause { .. } | AgentCommand::Mode { .. }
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

            if data.get("completed").and_then(Value::as_bool) == Some(true) {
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
            } else if data.get("recorded").and_then(Value::as_bool) == Some(true) {
                println!("status=recorded");
            } else {
                bail!("run finish was not confirmed by the daemon");
            }
        }
    }
    Ok(())
}

async fn handle_vault_command(paths: &KairoPaths, action: VaultCommand) -> anyhow::Result<()> {
    let passphrase =
        kairo_vault::resolve_passphrase().context("resolve the Kairo vault passphrase")?;
    let vault_file = paths.vault_file();

    match action {
        VaultCommand::Init => {
            Vault::init(&vault_file, passphrase.as_str()).context("initialize vault")?;
            println!("status=initialized path={}", vault_file.display());
        }
        VaultCommand::Set { key } => {
            let mut vault = Vault::open(&vault_file, passphrase.as_str()).context("open vault")?;
            let secret = read_secret_from_stdin().await?;
            vault.set(&key, secret.as_str()).context("store secret")?;
            println!("key={key} status=saved");
        }
        VaultCommand::List => {
            let vault = Vault::open(&vault_file, passphrase.as_str()).context("open vault")?;
            let keys = vault.list_keys();
            if keys.is_empty() {
                println!("no secrets");
            } else {
                for key in keys {
                    println!("{key}");
                }
            }
        }
        VaultCommand::Delete { key } => {
            let mut vault = Vault::open(&vault_file, passphrase.as_str()).context("open vault")?;
            let deleted = vault.delete(&key).context("remove secret")?;
            if !deleted {
                bail!("secret '{key}' not found");
            }
            println!("key={key} status=deleted");
        }
    }

    Ok(())
}

async fn read_secret_from_stdin() -> anyhow::Result<Zeroizing<String>> {
    let mut secret = Zeroizing::new(String::new());
    tokio::io::stdin()
        .read_to_string(&mut secret)
        .await
        .context("read secret from stdin")?;
    let trimmed_len = secret.trim_end_matches(['\r', '\n']).len();
    secret.truncate(trimmed_len);
    Ok(secret)
}

async fn handle_approvals_command(
    paths: &KairoPaths,
    action: ApprovalsCommand,
) -> anyhow::Result<()> {
    let db = DbHandle::open(&paths.db_file())
        .await
        .context("open the Kairo database")?;

    match action {
        ApprovalsCommand::List {
            agent,
            status,
            limit,
        } => {
            let approvals = db
                .list_approvals(agent, status.map(Into::into), limit)
                .await
                .context("list approvals")?;

            if approvals.is_empty() {
                println!("no approvals");
                return Ok(());
            }

            println!("ID  AGENT  TOOL  RISK  STATUS  CREATED_AT  SUMMARY");
            for approval in approvals {
                println!(
                    "{}  {}  {}  {}  {}  {}  {}",
                    approval.id,
                    approval.agent_id,
                    approval.tool_name,
                    approval.risk_level,
                    approval.status,
                    approval.created_at,
                    approval.summary
                );
            }
        }
        ApprovalsCommand::Show { id } => {
            let approval = db
                .get_approval(id.clone())
                .await
                .context("fetch approval")?
                .with_context(|| format!("approval '{id}' not found"))?;

            println!("id={}", approval.id);
            println!("agent={}", approval.agent_id);
            println!("run_id={}", approval.run_id.as_deref().unwrap_or("-"));
            println!("tool={}", approval.tool_name);
            println!("argv_json={}", approval.argv_json);
            println!("payload_hash={}", approval.payload_hash);
            println!("risk={}", approval.risk_level);
            println!("status={}", approval.status);
            println!("summary={}", approval.summary);
            println!(
                "result_json={}",
                approval.result_json.as_deref().unwrap_or("-")
            );
        }
        ApprovalsCommand::Approve { id } => {
            approve_approval(paths, &db, id).await?;
        }
        ApprovalsCommand::Reject { id, reason } => {
            let rejected = db
                .reject_approval(id.clone(), reason, now_epoch_ms())
                .await
                .context("reject approval")?;
            if !rejected {
                bail!("approval '{id}' not found or not pending");
            }
            println!("id={id} status=rejected");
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
            let runners = load_runners_config(&paths.runners_file())
                .with_context(|| format!("load {}", paths.runners_file().display()))?;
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
                let report = hygiene::run_memory_hygiene(
                    paths,
                    &db,
                    &global,
                    &runners,
                    agent,
                    now_epoch_ms(),
                )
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

async fn approve_approval(paths: &KairoPaths, db: &DbHandle, id: String) -> anyhow::Result<()> {
    let approval = db
        .get_approval(id.clone())
        .await
        .context("fetch approval")?
        .with_context(|| format!("approval '{id}' not found"))?;

    if approval.status != ApprovalStatus::Pending {
        bail!(
            "approval '{}' is not pending (status: {})",
            approval.id,
            approval.status
        );
    }

    let expected =
        compute_approval_hash(&approval.agent_id, &approval.tool_name, &approval.argv_json);
    if expected != approval.payload_hash {
        db.reject_approval(
            approval.id.clone(),
            "invalid payload_hash: possible tampering".to_string(),
            now_epoch_ms(),
        )
        .await
        .context("reject tampered approval")?;
        bail!(
            "invalid payload_hash for approval {}: possible argv_json tampering",
            approval.id
        );
    }

    let agents = load_all_agents(&paths.agents_dir()).context("load agents")?;
    let agent = agents
        .iter()
        .find(|agent| agent.agent.id == approval.agent_id)
        .with_context(|| format!("agent '{}' is not configured", approval.agent_id))?;
    let tool_cfg = agent.tools.get(&approval.tool_name).with_context(|| {
        format!(
            "tool '{}' is not declared for agent '{}'",
            approval.tool_name, approval.agent_id
        )
    })?;
    ensure_tool_secrets_allowed(tool_cfg).context("validate the approved tool secrets")?;

    let _: Vec<String> = serde_json::from_str(&approval.argv_json).context("invalid argv_json")?;
    let workspace = resolve_workspace(paths.home(), &agent.agent.workspace);
    tokio::fs::create_dir_all(&workspace)
        .await
        .with_context(|| format!("create workspace {}", workspace.display()))?;
    let vault = open_vault_if_needed(paths, &tool_cfg.env_from_vault)?;

    let claimed = db
        .claim_approval_for_execution(approval.id.clone(), now_epoch_ms())
        .await
        .context("claim approval")?;

    let expected_claimed =
        compute_approval_hash(&claimed.agent_id, &claimed.tool_name, &claimed.argv_json);
    if expected_claimed != claimed.payload_hash {
        reject_claimed_approval(
            db,
            &claimed.id,
            "invalid payload_hash after claim: possible tampering",
        )
        .await;
        bail!(
            "invalid payload_hash for approval {}: possible argv_json tampering",
            claimed.id
        );
    }

    let claimed_argv: Vec<String> = match serde_json::from_str(&claimed.argv_json) {
        Ok(argv) => argv,
        Err(error) => {
            reject_claimed_approval(db, &claimed.id, "invalid argv_json after claim").await;
            return Err(error).context("invalid argv_json after claim");
        }
    };

    let result = match execute_real_tool(
        tool_cfg,
        &claimed_argv,
        &workspace,
        vault.as_ref(),
        agent.budget.timeout_secs.min(kairo_ipc::EXEC_TOOL_MAX_SECS),
    )
    .await
    {
        Ok(result) => result,
        Err(error) => {
            let error_json = json!({"error": error.to_string()}).to_string();
            if let Err(mark_error) = db
                .mark_approval_executed(claimed.id.clone(), error_json)
                .await
            {
                tracing::warn!(
                    %mark_error,
                    approval_id = %claimed.id,
                    "failed to record the approved execution error"
                );
            }
            return Err(error.context("execute the approved tool"));
        }
    };

    let duration_ms = i64::try_from(result.duration_ms).unwrap_or(i64::MAX);
    let max_tool_output_bytes = load_global_config(&paths.config_file())
        .map(|config| config.daemon.max_tool_output_bytes)
        .unwrap_or(4096);
    let output_dir = workspace.join(".kairo-output");
    let (stdout, _) =
        truncate_tool_output(&result.stdout, max_tool_output_bytes, &output_dir, "stdout");
    let (stderr, _) =
        truncate_tool_output(&result.stderr, max_tool_output_bytes, &output_dir, "stderr");
    let result_json = json!({
        "exit_code": result.exit_code,
        "stdout": stdout,
        "stderr": stderr,
        "timed_out": result.timed_out,
    })
    .to_string();

    let marked = db
        .mark_approval_executed(claimed.id.clone(), result_json)
        .await
        .context("mark approval as executed")?;
    if !marked {
        bail!(
            "approval '{}' was no longer approved when recording the execution",
            claimed.id
        );
    }

    if let Err(error) = db
        .record_tool_audit(NewToolAudit {
            agent_id: claimed.agent_id.clone(),
            run_id: claimed.run_id.clone(),
            tool_name: claimed.tool_name.clone(),
            argv_json: claimed.argv_json.clone(),
            decision: ToolDecision::Allow,
            exit_code: Some(result.exit_code),
            duration_ms,
            rule_cmd: None,
        })
        .await
    {
        tracing::warn!(
            %error,
            approval_id = %claimed.id,
            "failed to record the approved execution audit"
        );
    }

    let entity_id = match claimed.run_id.as_deref() {
        Some(run_id) => match db.get_run(run_id.to_string()).await {
            Ok(Some(run)) => run.entity_id,
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(
                    %error,
                    approval_id = %claimed.id,
                    "failed to load the approval run; approval_executed has no entity_id"
                );
                None
            }
        },
        None => None,
    };

    let emitted = db
        .emit_event(NewEvent {
            agent_id: claimed.agent_id.clone(),
            event_type: "approval_executed".to_string(),
            entity_id,
            dedup_key: Some(format!("apr_exec:{}", claimed.id)),
            payload_json: json!({
                "approval_id": &claimed.id,
                "tool": &claimed.tool_name,
                "exit_code": result.exit_code,
                "stdout": stdout,
                "stderr": stderr,
            })
            .to_string(),
            priority: 50,
            wakeup_depth: 0,
            available_at: now_epoch_ms(),
        })
        .await
        .context("enqueue the approval_executed event")?;
    let _ = emitted;

    println!(
        "id={} status=executed exit_code={}",
        claimed.id, result.exit_code
    );
    Ok(())
}

/// Guarantees a terminal state after the claim, even when post-claim validation
/// fails, so the approval never stays stuck in `approved`.
async fn reject_claimed_approval(db: &DbHandle, id: &str, reason: &str) {
    if let Err(error) = db
        .mark_approval_rejected_from_approved(id.to_string(), reason.to_string(), now_epoch_ms())
        .await
    {
        tracing::warn!(
            %error,
            approval_id = %id,
            "failed to mark the approval rejected after the claim"
        );
    }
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
        println!(
            "{}  {}  {}  {}",
            agent.agent.id,
            mode,
            pending,
            agent.agent.workspace.display()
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
        "ID  AGENT  STATUS  STAGE  RUNNER  TOKENS_IN  TOKENS_CACHED  TOKENS_OUT  COST_USD  STARTED_AT  FINISHED_AT"
    );
    for run in runs {
        let finished_at = run
            .finished_at
            .map_or_else(|| "-".to_string(), |value| value.to_string());
        println!(
            "{}  {}  {}  {}  {}  {}  {}  {}  {:.6}  {}  {}",
            run.id,
            run.agent_id,
            run.status,
            run.stage,
            run.runner_name,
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
        let emit = parse(&["emit", "--agent", "example", "--type", "message"]);
        let hygiene = parse(&["hygiene", "run"]);
        let cost = parse(&["cost", "report"]);
        let next = parse(&["next", "--agent", "example"]);
        let wait = parse(&["wait", "--agent", "example"]);

        for command in [
            emit.command,
            hygiene.command,
            cost.command,
            next.command,
            wait.command,
        ] {
            assert!(is_admin_command(&command));
        }
    }

    #[test]
    fn read_only_commands_stay_available_inside_an_agent_run() {
        assert!(!is_admin_command(&parse(&["runs", "tail"]).command));
        assert!(!is_admin_command(&parse(&["approvals", "list"]).command));
        assert!(!is_admin_command(
            &parse(&["approvals", "show", "apr_1"]).command
        ));
        assert!(!is_admin_command(
            &parse(&["mem", "query", "hello"]).command
        ));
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
