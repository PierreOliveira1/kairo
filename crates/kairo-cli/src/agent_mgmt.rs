//! Conversational agent management: create, role, delete, and attach output.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{bail, Context};
use kairo_core::{
    is_valid_agent_id, load_agent, next_cron_epoch_ms, now_epoch_ms, KairoPaths, SessionDelivery,
};
use kairo_db::{DbHandle, SessionAttachment};
use kairo_ipc::{IpcClient, IpcRequest};
use serde_json::json;

use crate::session;

#[derive(Debug, Clone)]
pub struct CreateAgentArgs {
    pub id: String,
    pub role: Option<String>,
    pub role_file: Option<PathBuf>,
    pub pulse: Option<String>,
    pub pulse_reason: Option<String>,
    pub delivery: SessionDelivery,
    pub wake_cmd: Option<String>,
    pub always_on: bool,
}

/// True when `pid` names a process this user can signal.
pub fn is_pid_alive(pid: i64) -> bool {
    if pid <= 1 {
        return false;
    }

    #[cfg(unix)]
    {
        let Ok(raw) = i32::try_from(pid) else {
            return false;
        };
        match nix::sys::signal::kill(nix::unistd::Pid::from_raw(raw), None) {
            Ok(()) | Err(nix::errno::Errno::EPERM) => true,
            Err(_) => false,
        }
    }

    #[cfg(not(unix))]
    {
        true
    }
}

/// Detects the host process that owns this live session.
///
/// Harnesses often launch the CLI through `sh -c` or `bash -c`; in that case the
/// grandparent is the process whose lifetime represents the session.
pub fn detect_host_session_pid() -> Option<i64> {
    #[cfg(unix)]
    {
        let parent = i64::from(nix::unistd::getppid().as_raw());
        if parent <= 1 {
            return None;
        }
        let Some((grandparent, args)) = ps_parent(parent) else {
            return Some(parent);
        };
        if is_shell_subshell(&args) && grandparent > 1 {
            Some(grandparent)
        } else {
            Some(parent)
        }
    }

    #[cfg(not(unix))]
    {
        None
    }
}

#[cfg(unix)]
fn ps_parent(pid: i64) -> Option<(i64, String)> {
    let output = std::process::Command::new("ps")
        .args(["-o", "ppid=,args=", "-p", &pid.to_string()])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout);
    let line = text.lines().find(|line| !line.trim().is_empty())?.trim();
    let (ppid, args) = line.split_once(char::is_whitespace)?;
    Some((ppid.trim().parse().ok()?, args.trim().to_string()))
}

#[cfg(unix)]
fn is_shell_subshell(args: &str) -> bool {
    let mut parts = args.split_whitespace();
    let Some(program) = parts.next() else {
        return false;
    };
    let name = Path::new(program)
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or(program)
        .trim_start_matches('-');
    if !matches!(name, "sh" | "bash" | "zsh" | "dash") {
        return false;
    }
    for part in parts {
        if part == "--" {
            break;
        }
        if !part.starts_with('-') || part == "-" || part.starts_with("--") {
            break;
        }
        if part[1..].contains('c') {
            return true;
        }
    }
    false
}

pub fn read_role_full(paths: &KairoPaths, agent_id: &str) -> Option<String> {
    let role = fs::read_to_string(paths.agent_role_file(agent_id)).ok()?;
    if role.trim().is_empty() {
        None
    } else {
        Some(role)
    }
}

pub fn read_role_summary(paths: &KairoPaths, agent_id: &str) -> Option<String> {
    let role = read_role_full(paths, agent_id)?;
    let line = role.lines().find(|line| !line.trim().is_empty())?;
    let cleaned = line.trim().trim_start_matches(['#', '*', '-']).trim_start();
    if cleaned.is_empty() {
        return None;
    }
    Some(cleaned.chars().take(60).collect())
}

pub async fn create_agent(
    paths: &KairoPaths,
    socket_path: &Path,
    args: CreateAgentArgs,
) -> anyhow::Result<()> {
    if !is_valid_agent_id(&args.id) {
        bail!(
            "invalid agent id '{}' (use 1..=64 characters A-Za-z0-9_-)",
            args.id
        );
    }
    let config_file = paths.agent_config_file(&args.id);
    if config_file.exists() {
        bail!("agent '{}' already exists", args.id);
    }
    if args.role.is_some() && args.role_file.is_some() {
        bail!("provide only one of --role and --role-file");
    }
    if let Some(pulse) = args.pulse.as_deref() {
        next_cron_epoch_ms(pulse, now_epoch_ms())
            .with_context(|| format!("invalid pulse cron '{pulse}'"))?;
    }
    if args.delivery == SessionDelivery::Wake
        && args
            .wake_cmd
            .as_deref()
            .is_none_or(|cmd| cmd.trim().is_empty())
    {
        bail!("delivery wake requires a non-empty --wake-cmd");
    }

    let role = match (args.role, args.role_file) {
        (Some(role), None) => Some(role),
        (None, Some(path)) => Some(
            fs::read_to_string(&path)
                .with_context(|| format!("read role file {}", path.display()))?,
        ),
        _ => None,
    };

    let workspace = paths.workspaces_dir().join(&args.id);
    fs::create_dir_all(&workspace)
        .with_context(|| format!("create workspace {}", workspace.display()))?;
    let agent_dir = paths.agent_dir(&args.id);
    fs::create_dir_all(&agent_dir)
        .with_context(|| format!("create agent directory {}", agent_dir.display()))?;

    let delivery = match args.delivery {
        SessionDelivery::Pull => "pull",
        SessionDelivery::Wake => "wake",
    };
    let mut config = format!(
        "[agent]\nid = {}\nmode = \"active\"\nworkspace = {}\n\
         skills = [\"skills/core-always-on.md\", \"skills/memory-hygiene.md\"]\n\n\
         [session]\ndelivery = {}\nwake_cooldown_secs = 10\nlease_secs = 300\n\
         require_attach = {}\n",
        toml_quote(&args.id),
        toml_quote(&format!("workspaces/{}", args.id)),
        toml_quote(delivery),
        !args.always_on,
    );
    if let Some(wake_cmd) = args
        .wake_cmd
        .as_deref()
        .filter(|cmd| !cmd.trim().is_empty())
    {
        config.push_str(&format!("wake_cmd = {}\n", toml_quote(wake_cmd)));
    }
    config
        .push_str("\n[budget]\nmax_usd_per_day = 10.0\nmax_wakeups_chain = 3\ncooldown_secs = 0\n");
    if let Some(pulse) = args.pulse.as_deref() {
        let reason = args
            .pulse_reason
            .as_deref()
            .filter(|reason| !reason.trim().is_empty())
            .unwrap_or("Proactive pulse");
        config.push_str(&format!(
            "\n[[schedules]]\nid = \"pulse\"\ncron = {}\n\
             event_type = \"proactive_check\"\nreason = {}\n",
            toml_quote(pulse),
            toml_quote(reason)
        ));
    }

    fs::write(&config_file, config)
        .with_context(|| format!("write agent config {}", config_file.display()))?;
    if let Err(error) = load_agent(&config_file) {
        let _ = fs::remove_dir_all(&agent_dir);
        let _ = fs::remove_dir(&workspace);
        return Err(anyhow::Error::new(error))
            .with_context(|| format!("validate agent config {}", config_file.display()));
    }

    if let Some(role) = role.filter(|role| !role.trim().is_empty()) {
        fs::write(paths.agent_role_file(&args.id), role)
            .with_context(|| format!("write ROLE.md for '{}'", args.id))?;
    }

    reload_agents_best_effort(socket_path).await;
    Ok(())
}

pub async fn update_agent_role(
    paths: &KairoPaths,
    socket_path: &Path,
    agent_id: &str,
    content: &str,
) -> anyhow::Result<()> {
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id '{agent_id}'");
    }
    if !paths.agent_config_file(agent_id).is_file() {
        bail!("agent '{agent_id}' does not exist");
    }
    if content.trim().is_empty() {
        bail!("role content cannot be empty");
    }
    fs::write(paths.agent_role_file(agent_id), content)
        .with_context(|| format!("write ROLE.md for '{agent_id}'"))?;
    reload_agents_best_effort(socket_path).await;
    Ok(())
}

pub async fn delete_agent(
    paths: &KairoPaths,
    socket_path: &Path,
    db: &DbHandle,
    agent_id: &str,
) -> anyhow::Result<()> {
    if !is_valid_agent_id(agent_id) {
        bail!("invalid agent id '{agent_id}'");
    }
    let agent_dir = paths.agent_dir(agent_id);
    if !paths.agent_config_file(agent_id).is_file() {
        bail!("agent '{agent_id}' does not exist");
    }

    db.detach_session(agent_id.to_string())
        .await
        .context("detach the deleted agent")?;
    fs::remove_dir_all(&agent_dir)
        .with_context(|| format!("remove agent directory {}", agent_dir.display()))?;
    session::remove_session_token(paths, agent_id);
    reload_agents_best_effort(socket_path).await;
    Ok(())
}

pub async fn build_attach_output(
    paths: &KairoPaths,
    db: &DbHandle,
    agent: &kairo_core::AgentConfig,
    attachment: &SessionAttachment,
    pending_count: u64,
    as_json: bool,
) -> anyhow::Result<String> {
    let agent_id = &agent.agent.id;
    let now_ms = now_epoch_ms();
    let role = read_role_full(paths, agent_id);
    let runs = db
        .list_runs(Some(agent_id.clone()), 5)
        .await
        .context("load recent runs")?;
    let memories = db
        .list_recent_memories_for_agent(agent_id.clone(), 10, now_ms)
        .await
        .context("load recent memories")?;
    let schedules = db
        .list_schedules(Some(agent_id.clone()), true)
        .await
        .context("load active schedules")?;
    let delivery = match agent.effective_delivery() {
        SessionDelivery::Pull => "pull",
        SessionDelivery::Wake => "wake",
    };

    if as_json {
        return Ok(serde_json::to_string_pretty(&json!({
            "agent_id": agent_id,
            "pid": attachment.session_pid,
            "delivery": delivery,
            "pending": pending_count,
            "role": role,
            "runs": runs,
            "memories": memories,
            "schedules": schedules,
        }))?);
    }

    let pid = attachment
        .session_pid
        .map_or_else(|| "none".to_string(), |pid| pid.to_string());
    let mut output = format!(
        "attached agent={agent_id} pid={pid} delivery={delivery} pending={pending_count}\n\n"
    );

    output.push_str("# Role\n");
    match role.as_deref() {
        Some(role) => {
            output.push_str(role.trim_end());
            output.push('\n');
        }
        None => {
            output.push_str(&format!(
                "No ROLE.md yet. Define it with `kairo agent role {agent_id} --set \"...\"`.\n"
            ));
        }
    }

    output.push_str("\n# Recent Runs\n");
    if runs.is_empty() {
        output.push_str("no runs\n");
    } else {
        for run in &runs {
            output.push_str(&format!(
                "- {} {} {} {}\n",
                run.id,
                run.status,
                run.stage,
                run.summary.as_deref().unwrap_or("-")
            ));
        }
    }

    output.push_str("\n# Recent Memories\n");
    if memories.is_empty() {
        output.push_str("no memories\n");
    } else {
        for memory in &memories {
            output.push_str(&format!(
                "- [{}] ({}) {}\n",
                memory.kind,
                memory.entity_id.as_deref().unwrap_or("global"),
                memory.content
            ));
        }
    }

    output.push_str("\n# Active Schedules\n");
    if schedules.is_empty() {
        output.push_str("no schedules\n");
    } else {
        for schedule in &schedules {
            output.push_str(&format!(
                "- {} next_run_at={} {}\n",
                schedule.id,
                schedule.next_run_at,
                schedule.cron_expr.as_deref().unwrap_or("once")
            ));
        }
    }

    output.push_str(&format!(
        "\n# Next Step\nPull work with `kairo next --agent {agent_id}` or wait with \
         `kairo wait --agent {agent_id} --timeout 300s`.\n"
    ));

    Ok(output)
}

fn toml_quote(value: &str) -> String {
    format!("{value:?}")
}

async fn reload_agents_best_effort(socket_path: &Path) {
    let client = IpcClient::new(socket_path.to_path_buf()).with_timeout(Duration::from_millis(500));
    let _ = client.request(&IpcRequest::ReloadAgents).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn role_summary_strips_markup_and_truncates_on_char_boundaries() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        fs::create_dir_all(paths.agent_dir("agent-a")).expect("agent dir");
        fs::write(
            paths.agent_role_file("agent-a"),
            "# Growth lead\n- Focus on qualified leads\n",
        )
        .expect("role");

        assert_eq!(
            read_role_summary(&paths, "agent-a").as_deref(),
            Some("Growth lead")
        );

        let long = format!("# {}", "x".repeat(100));
        fs::write(paths.agent_role_file("agent-a"), long).expect("long role");
        let summary = read_role_summary(&paths, "agent-a").expect("summary");
        assert_eq!(summary.chars().count(), 60);
    }

    #[test]
    fn pid_liveness_rejects_reserved_pids_and_accepts_the_current_process() {
        assert!(!is_pid_alive(0));
        assert!(!is_pid_alive(1));
        assert!(is_pid_alive(i64::from(std::process::id())));
        assert!(!is_pid_alive(i64::MAX));
    }

    #[test]
    fn role_file_is_read_whole_only_when_non_empty() {
        let dir = tempfile::tempdir().expect("tempdir");
        let paths = KairoPaths::from_home(dir.path().join("home"));
        fs::create_dir_all(paths.agent_dir("agent-a")).expect("agent dir");

        fs::write(paths.agent_role_file("agent-a"), "   \n").expect("empty role");
        assert!(read_role_full(&paths, "agent-a").is_none());

        fs::write(paths.agent_role_file("agent-a"), "You are a growth lead.\n").expect("role");
        assert_eq!(
            read_role_full(&paths, "agent-a").as_deref(),
            Some("You are a growth lead.\n")
        );
    }

    #[cfg(unix)]
    #[test]
    fn subshell_detector_handles_combined_short_flags_like_lc() {
        assert!(is_shell_subshell("/bin/sh -c kairo attach a"));
        assert!(is_shell_subshell("bash -lc kairo attach a"));
        assert!(is_shell_subshell("/bin/zsh -ilc kairo attach a"));
        assert!(is_shell_subshell("-bash -ec echo hi"));
        assert!(!is_shell_subshell("/bin/zsh -l"));
        assert!(!is_shell_subshell("claude --model sonnet"));
        assert!(!is_shell_subshell("bash -- -c not-a-flag"));
    }
}
