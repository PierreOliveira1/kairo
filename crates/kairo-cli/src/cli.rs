//! Kairo command-line interface definitions.

use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use kairo_core::{AgentMode, ApprovalStatus, MemoryKind, RunStatus};

/// Always-on autonomy kernel.
#[derive(Debug, Parser)]
#[command(name = "kairo", version, about = "Always-on autonomy kernel")]
pub struct Cli {
    /// Kairo home (default: $KAIRO_HOME or ~/.kairo).
    #[arg(long, global = true, env = "KAIRO_HOME", value_name = "PATH")]
    pub home: Option<PathBuf>,

    /// Daemon IPC socket (default: <home>/daemon.sock).
    #[arg(long, global = true, env = "KAIRO_SOCKET", value_name = "PATH")]
    pub socket: Option<PathBuf>,

    /// Ephemeral token for the current run.
    #[arg(
        long = "run-token",
        global = true,
        env = "KAIRO_RUN_TOKEN",
        value_name = "TOKEN",
        hide_env_values = true
    )]
    pub run_token: Option<String>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Initializes a Kairo home.
    Init,

    /// Controls the daemon.
    Daemon {
        #[command(subcommand)]
        action: DaemonCommand,
    },

    /// Enqueues an event for an agent.
    Emit {
        /// Target agent.
        #[arg(long)]
        agent: String,

        /// Event type (e.g. message, timer).
        #[arg(long = "type", value_name = "EVENT_TYPE")]
        event_type: String,

        /// Entity targeted by the event.
        #[arg(long)]
        entity: Option<String>,

        /// Deduplication key per agent.
        #[arg(long)]
        dedup: Option<String>,

        /// Event priority (higher runs first).
        #[arg(long, default_value_t = 50)]
        priority: i64,

        /// Event JSON payload.
        #[arg(long = "json", default_value = "{}", value_name = "PAYLOAD")]
        json: String,
    },

    /// Manages agents.
    Agent {
        #[command(subcommand)]
        action: AgentCommand,
    },

    /// Queries executions.
    Runs {
        #[command(subcommand)]
        action: RunsCommand,
    },

    /// Claims the next ready event for a session.
    Next {
        /// Agent claiming the event.
        #[arg(long)]
        agent: String,

        /// Print the response as JSON (the run token is omitted).
        #[arg(long)]
        json: bool,
    },

    /// Waits for a ready event for a session.
    Wait {
        /// Agent claiming the event.
        #[arg(long)]
        agent: String,

        /// Maximum wait duration (e.g. 60s, 5m).
        #[arg(long, default_value = "60s", value_name = "DUR")]
        timeout: String,

        /// Print the response as JSON (the run token is omitted).
        #[arg(long)]
        json: bool,
    },

    /// Executes a declared tool through the current session or run.
    Exec {
        /// Agent whose session token authorizes the call.
        #[arg(long)]
        agent: Option<String>,

        /// Tool and arguments, passed without a shell.
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        command: Vec<String>,
    },

    /// Queries and stores memories over IPC.
    Mem {
        /// Agent whose session token authorizes the call.
        #[arg(long, global = true)]
        agent: Option<String>,

        #[command(subcommand)]
        action: MemCommand,
    },

    /// Manages schedules over IPC.
    Schedule {
        /// Agent whose session token authorizes the call.
        #[arg(long, global = true)]
        agent: Option<String>,

        #[command(subcommand)]
        action: ScheduleCommand,
    },

    /// Completes or heartbeats the current run over IPC.
    Run {
        /// Agent whose session token authorizes the call.
        #[arg(long, global = true)]
        agent: Option<String>,

        #[command(subcommand)]
        action: RunCommand,
    },

    /// Manages the encrypted secrets vault.
    Vault {
        #[command(subcommand)]
        action: VaultCommand,
    },

    /// Queries and decides tool approvals.
    Approvals {
        #[command(subcommand)]
        action: ApprovalsCommand,
    },

    /// Runs durable-memory hygiene.
    Hygiene {
        #[command(subcommand)]
        action: HygieneCommand,
    },

    /// Queries aggregated run costs.
    Cost {
        #[command(subcommand)]
        action: CostCommand,
    },
}

#[derive(Debug, Subcommand)]
pub enum DaemonCommand {
    /// Starts the daemon loop.
    Start {
        /// Processes a single round of events and exits.
        #[arg(long)]
        once: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum AgentCommand {
    /// Lists agents and their effective mode.
    List,

    /// Pauses an agent.
    Pause { id: String },

    /// Sets an agent mode.
    Mode { id: String, mode: CliAgentMode },
}

/// Mirror of `AgentMode` for the clap parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum CliAgentMode {
    Paused,
    Observe,
    Draft,
    Supervised,
    Autonomous,
}

impl From<CliAgentMode> for AgentMode {
    fn from(mode: CliAgentMode) -> Self {
        match mode {
            CliAgentMode::Paused => AgentMode::Paused,
            CliAgentMode::Observe => AgentMode::Observe,
            CliAgentMode::Draft => AgentMode::Draft,
            CliAgentMode::Supervised => AgentMode::Supervised,
            CliAgentMode::Autonomous => AgentMode::Autonomous,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum RunsCommand {
    /// Shows the most recent executions.
    Tail {
        /// Filters by agent.
        #[arg(long)]
        agent: Option<String>,

        /// Maximum number of runs.
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
pub enum MemCommand {
    /// Searches memories by text.
    Query {
        query: String,

        #[arg(long)]
        entity: Option<String>,

        #[arg(long, default_value_t = 5)]
        limit: usize,
    },

    /// Stores a durable memory.
    Put {
        #[arg(long, value_enum)]
        kind: MemoryKindArg,

        #[arg(long)]
        entity: Option<String>,

        /// Human-readable TTL (e.g. 30m, 24h, 7d).
        #[arg(long, value_name = "DUR")]
        ttl: Option<String>,

        #[arg(long)]
        confidence: Option<f64>,

        content: String,
    },
}

/// Mirror of `MemoryKind` for the clap parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum MemoryKindArg {
    Fact,
    Preference,
    Decision,
    Lesson,
}

impl From<MemoryKindArg> for MemoryKind {
    fn from(kind: MemoryKindArg) -> Self {
        match kind {
            MemoryKindArg::Fact => MemoryKind::Fact,
            MemoryKindArg::Preference => MemoryKind::Preference,
            MemoryKindArg::Decision => MemoryKind::Decision,
            MemoryKindArg::Lesson => MemoryKind::Lesson,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum ScheduleCommand {
    /// Creates a one-shot or cron schedule.
    Add {
        /// Human-readable one-shot delay (e.g. 1s, 15m, 24h).
        #[arg(long = "in", value_name = "DUR")]
        delay: Option<String>,

        /// Cron expression (5 or 6 fields, UTC).
        #[arg(long)]
        cron: Option<String>,

        #[arg(long = "type", value_name = "EVENT_TYPE")]
        event_type: String,

        #[arg(long)]
        reason: String,

        #[arg(long)]
        entity: Option<String>,

        #[arg(long = "json", value_name = "PAYLOAD")]
        payload: Option<String>,
    },

    /// Cancels a schedule.
    Cancel { id: String },

    /// Lists enabled schedules.
    List,
}

#[derive(Debug, Subcommand)]
pub enum RunCommand {
    /// Renews the session lease for the current run.
    Heartbeat,

    /// Records the structured completion of the current run.
    Finish {
        #[arg(long, value_enum)]
        status: RunStatusArg,

        #[arg(long)]
        summary: String,
    },
}

/// Mirror of the statuses accepted by `run finish`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum RunStatusArg {
    Done,
    Waiting,
    Escalated,
}

impl From<RunStatusArg> for RunStatus {
    fn from(status: RunStatusArg) -> Self {
        match status {
            RunStatusArg::Done => RunStatus::Done,
            RunStatusArg::Waiting => RunStatus::Waiting,
            RunStatusArg::Escalated => RunStatus::Escalated,
        }
    }
}

#[derive(Debug, Subcommand)]
pub enum VaultCommand {
    /// Creates an empty vault in the Kairo home.
    Init,

    /// Stores a secret read exclusively from stdin.
    Set { key: String },

    /// Lists only secret names.
    List,

    /// Removes a secret from the vault.
    Delete { key: String },
}

#[derive(Debug, Subcommand)]
pub enum ApprovalsCommand {
    /// Lists approvals, optionally filtered by agent and status.
    List {
        #[arg(long)]
        agent: Option<String>,

        #[arg(long, value_enum)]
        status: Option<CliApprovalStatus>,

        #[arg(long, default_value_t = 20)]
        limit: usize,
    },

    /// Shows approval details.
    Show { id: String },

    /// Approves and executes a pending approval.
    Approve { id: String },

    /// Rejects a pending approval.
    Reject {
        id: String,

        #[arg(long)]
        reason: String,
    },
}

#[derive(Debug, Subcommand)]
pub enum HygieneCommand {
    /// Expires TTLs and consolidates memory duplicates.
    Run {
        /// Runs only the given agent.
        #[arg(long)]
        agent: Option<String>,
    },
}

#[derive(Debug, Subcommand)]
pub enum CostCommand {
    /// Aggregates runs by agent and stage.
    Report {
        /// Window in days (>= 1).
        #[arg(long, default_value_t = 7, value_parser = clap::value_parser!(u64).range(1..))]
        days: u64,

        /// Filters a single agent.
        #[arg(long)]
        agent: Option<String>,
    },
}

/// Mirror of `ApprovalStatus` for the clap parser.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum CliApprovalStatus {
    Pending,
    Approved,
    Rejected,
    Expired,
    Executed,
}

impl From<CliApprovalStatus> for ApprovalStatus {
    fn from(status: CliApprovalStatus) -> Self {
        match status {
            CliApprovalStatus::Pending => ApprovalStatus::Pending,
            CliApprovalStatus::Approved => ApprovalStatus::Approved,
            CliApprovalStatus::Rejected => ApprovalStatus::Rejected,
            CliApprovalStatus::Expired => ApprovalStatus::Expired,
            CliApprovalStatus::Executed => ApprovalStatus::Executed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn help_hides_run_token_env_value() {
        std::env::set_var("KAIRO_RUN_TOKEN", "rt_SECRET_HELP_VALUE");
        let help = Cli::command().render_help().to_string();
        std::env::remove_var("KAIRO_RUN_TOKEN");

        assert!(help.contains("KAIRO_RUN_TOKEN"));
        assert!(!help.contains("rt_SECRET_HELP_VALUE"));
    }

    #[test]
    fn cost_report_defaults_to_seven_days_and_rejects_zero() {
        let default = Cli::try_parse_from(["kairo", "cost", "report"]).expect("valid default");
        match default.command {
            Command::Cost {
                action: crate::cli::CostCommand::Report { days, agent },
            } => {
                assert_eq!(days, 7);
                assert!(agent.is_none());
            }
            other => panic!("unexpected command: {other:?}"),
        }

        assert!(Cli::try_parse_from(["kairo", "cost", "report", "--days", "0"]).is_err());
    }

    #[test]
    fn next_and_wait_parse_agent_and_timeout() {
        let next = Cli::try_parse_from(["kairo", "next", "--agent", "agent-a", "--json"])
            .expect("valid next");
        match next.command {
            Command::Next { agent, json } => {
                assert_eq!(agent, "agent-a");
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let wait =
            Cli::try_parse_from(["kairo", "wait", "--agent", "agent-a"]).expect("valid wait");
        match wait.command {
            Command::Wait {
                agent,
                timeout,
                json,
            } => {
                assert_eq!(agent, "agent-a");
                assert_eq!(timeout, "60s");
                assert!(!json);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn exec_accepts_hyphenated_tool_arguments() {
        let cli = Cli::try_parse_from([
            "kairo", "exec", "--agent", "agent-a", "--", "git", "status", "--short",
        ])
        .expect("valid exec");

        match cli.command {
            Command::Exec { agent, command } => {
                assert_eq!(agent.as_deref(), Some("agent-a"));
                assert_eq!(command, vec!["git", "status", "--short"]);
            }
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn mem_schedule_and_run_accept_global_agent() {
        for args in [
            vec!["kairo", "mem", "--agent", "agent-a", "query", "hello"],
            vec![
                "kairo", "schedule", "--agent", "agent-a", "add", "--type", "timer", "--reason",
                "test", "--in", "1s",
            ],
            vec!["kairo", "run", "--agent", "agent-a", "heartbeat"],
        ] {
            let cli = Cli::try_parse_from(args).expect("valid agent flag");
            let agent = match cli.command {
                Command::Mem { agent, .. } => agent,
                Command::Schedule { agent, .. } => agent,
                Command::Run { agent, .. } => agent,
                other => panic!("unexpected command: {other:?}"),
            };
            assert_eq!(agent.as_deref(), Some("agent-a"));
        }

        let after = Cli::try_parse_from(["kairo", "mem", "query", "hello", "--agent", "agent-a"])
            .expect("agent flag after the subcommand");
        match after.command {
            Command::Mem { agent, .. } => assert_eq!(agent.as_deref(), Some("agent-a")),
            other => panic!("unexpected command: {other:?}"),
        }
    }
}
