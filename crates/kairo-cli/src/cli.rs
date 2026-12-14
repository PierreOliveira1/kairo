use std::path::PathBuf;

use clap::{Parser, Subcommand, ValueEnum};
use kairo_core::{
    MemoryKind, RunStatus, SessionDelivery, ThreadPriority, ThreadStatus, WatcherMode,
};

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

    /// Session token for the current run.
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

    /// Installs the conversational Kairo skill and initializes the home.
    Install {
        /// Client skill directory to install into.
        #[arg(long, value_enum, default_value_t = InstallClientArg::All)]
        client: InstallClientArg,

        /// Root directory for the skill tree instead of the client defaults.
        #[arg(long, value_name = "PATH")]
        dir: Option<PathBuf>,
    },

    /// Upgrade the kairo binary from GitHub Releases.
    Upgrade {
        /// Check for a newer version without replacing the binary.
        #[arg(long)]
        check: bool,

        /// Install a specific release tag (for example v0.1.0).
        #[arg(long, value_name = "TAG")]
        version: Option<String>,
    },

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

    /// Claims the next ready event for a session.
    Next {
        /// Agent claiming the event.
        #[arg(long)]
        agent: String,

        /// Print the response as JSON (the run token is omitted).
        #[arg(long)]
        json: bool,
    },

    /// Drains queued or steered events into the active run.
    Inbox {
        /// Agent whose session token authorizes the call.
        #[arg(long)]
        agent: Option<String>,

        /// Print the response as JSON.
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

    /// Attaches this live session to an agent and prints the resume package.
    Attach {
        /// Agent to attach.
        id: String,

        /// Host session PID (detected automatically when absent).
        #[arg(long)]
        pid: Option<i64>,

        /// Wake command override for this attachment.
        #[arg(long = "wake-cmd")]
        wake_cmd: Option<String>,

        /// Print the resume package as JSON.
        #[arg(long)]
        json: bool,
    },

    /// Detaches the live session from an agent.
    Detach {
        /// Agent to detach.
        id: String,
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

    /// Manages agents.
    Agent {
        #[command(subcommand)]
        action: AgentCommand,
    },

    /// Manages persistent working threads.
    Thread {
        /// Agent whose session token authorizes the call.
        #[arg(long, global = true)]
        agent: Option<String>,

        #[command(subcommand)]
        action: ThreadCommand,
    },

    /// Manages ambient watchers.
    Watch {
        #[command(subcommand)]
        action: WatchCommand,
    },

    /// Manages daemon-wide event sources.
    Source {
        #[command(subcommand)]
        action: SourceCommand,
    },

    /// Internal wake driver for OpenCode and tmux.
    #[command(hide = true)]
    WakeDriver {
        #[command(subcommand)]
        action: WakeDriverCommand,
    },

    /// Queries executions.
    Runs {
        #[command(subcommand)]
        action: RunsCommand,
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
        /// Processes a single drain of eligible events and exits.
        #[arg(long)]
        once: bool,

        /// Detaches the daemon and returns once it answers.
        #[arg(long)]
        background: bool,
    },

    /// Reports whether the daemon is running.
    Status,

    /// Stops the daemon gracefully.
    Stop,
}

#[derive(Debug, Subcommand)]
pub enum AgentCommand {
    /// Lists agents with status, pending work, last run, and role summary.
    List,

    /// Creates an agent conversationally and hot-reloads it.
    Create {
        id: String,

        /// Role markdown: identity and focus, not a rigid rule list.
        #[arg(long)]
        role: Option<String>,

        /// File containing the role markdown.
        #[arg(long = "role-file", value_name = "PATH")]
        role_file: Option<PathBuf>,

        /// Proactive pulse cron expression.
        #[arg(long, value_name = "CRON")]
        pulse: Option<String>,

        /// Reason stored on the proactive pulse.
        #[arg(long = "pulse-reason", value_name = "TEXT")]
        pulse_reason: Option<String>,

        /// Session delivery mode.
        #[arg(long, value_enum, default_value_t = DeliveryArg::Pull)]
        delivery: DeliveryArg,

        /// Wake command for wake delivery or an attach override.
        #[arg(long = "wake-cmd", value_name = "CMD")]
        wake_cmd: Option<String>,

        /// Keeps the agent active without an attached session.
        #[arg(long)]
        always_on: bool,

        /// Organic check-in range (e.g. 45m..90m).
        #[arg(long, value_name = "RANGE")]
        every: Option<String>,

        /// Daily proactive window (e.g. 09:00-12:00).
        #[arg(long, value_name = "WINDOW")]
        window: Option<String>,

        /// Active hours for organic check-ins (e.g. 08:30-20:00).
        #[arg(long = "active-hours", value_name = "WINDOW")]
        active_hours: Option<String>,

        /// Allowed days for a proactive window (e.g. mon-fri).
        #[arg(long, value_name = "DAYS")]
        days: Option<String>,

        /// Agent timezone: local, utc, or an offset such as -03:00.
        #[arg(long, value_name = "TZ")]
        timezone: Option<String>,
    },

    /// Prints or replaces an agent role.
    Role {
        id: String,

        /// Replace the role with this markdown text.
        #[arg(long = "set", value_name = "TEXT")]
        set: Option<String>,

        /// Replace the role from this file.
        #[arg(long, value_name = "PATH")]
        file: Option<PathBuf>,

        /// Replace the role with stdin.
        #[arg(long)]
        stdin: bool,
    },

    /// Deletes an agent and its schedules.
    Delete { id: String },

    /// Pauses an agent.
    Pause { id: String },

    /// Resumes a paused agent.
    Resume { id: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum InstallClientArg {
    Claude,
    Codex,
    Antigravity,
    Opencode,
    Agents,
    All,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum DeliveryArg {
    Pull,
    Wake,
}

impl From<DeliveryArg> for SessionDelivery {
    fn from(value: DeliveryArg) -> Self {
        match value {
            DeliveryArg::Pull => SessionDelivery::Pull,
            DeliveryArg::Wake => SessionDelivery::Wake,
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

        /// Local time for a one-shot schedule (e.g. 14:30 or 2026-12-14 09:00).
        #[arg(long, value_name = "TIME")]
        at: Option<String>,

        /// Local time window for a one-shot schedule (e.g. 09:00..11:30).
        #[arg(long, value_name = "WINDOW")]
        between: Option<String>,

        /// Cron expression (5, 6, or 7 fields).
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
pub enum ThreadCommand {
    /// Opens a persistent thread.
    Add {
        #[arg(long)]
        title: String,

        #[arg(long, value_enum, default_value_t = ThreadPriorityArg::Normal)]
        priority: ThreadPriorityArg,

        #[arg(long)]
        entity: Option<String>,

        #[arg(long = "next-step")]
        next_step: Option<String>,

        #[arg(long)]
        notes: Option<String>,
    },

    /// Updates a persistent thread.
    Update {
        id: String,

        #[arg(long)]
        title: Option<String>,

        #[arg(long, value_enum)]
        status: Option<ThreadStatusArg>,

        #[arg(long, value_enum)]
        priority: Option<ThreadPriorityArg>,

        #[arg(long)]
        entity: Option<String>,

        #[arg(long = "next-step")]
        next_step: Option<String>,

        #[arg(long)]
        notes: Option<String>,
    },

    /// Closes a persistent thread.
    Close { id: String },

    /// Lists persistent threads.
    List {
        /// Includes closed threads.
        #[arg(long)]
        all: bool,

        #[arg(long, value_enum)]
        status: Option<ThreadStatusArg>,

        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
}

#[derive(Debug, Subcommand)]
pub enum WatchCommand {
    /// Registers an ambient watcher.
    Add {
        agent: String,

        #[arg(long)]
        id: Option<String>,

        #[arg(long)]
        cmd: String,

        #[arg(long)]
        every: String,

        #[arg(long, value_enum, default_value_t = WatcherModeArg::OnChange)]
        mode: WatcherModeArg,

        #[arg(long = "type", default_value = "watcher_triggered")]
        event_type: String,

        #[arg(long)]
        entity: Option<String>,

        #[arg(long)]
        reason: Option<String>,

        #[arg(long = "active-hours")]
        active_hours: Option<String>,

        #[arg(long = "emit-initial")]
        emit_initial: bool,
    },

    /// Removes an ambient watcher.
    Remove { id: String },

    /// Lists ambient watchers.
    List {
        #[arg(long)]
        agent: Option<String>,

        /// Includes disabled watchers.
        #[arg(long)]
        all: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum SourceCommand {
    /// Registers a periodic NDJSON source.
    Add {
        #[arg(long)]
        id: Option<String>,

        #[arg(long)]
        cmd: String,

        #[arg(long)]
        every: String,
    },

    /// Removes a source.
    Remove { id: String },

    /// Lists sources.
    List {
        /// Includes disabled sources.
        #[arg(long)]
        all: bool,
    },
}

#[derive(Debug, Subcommand)]
pub enum WakeDriverCommand {
    Opencode {
        #[arg(long)]
        session: String,

        #[arg(long)]
        agent: String,

        #[arg(long = "event-type")]
        event_type: Option<String>,

        #[arg(long)]
        reason: Option<String>,

        #[arg(long, env = "KAIRO_WAKE_MODE", default_value = "wake")]
        mode: String,
    },

    Tmux {
        #[arg(long)]
        pane: String,

        #[arg(long)]
        agent: String,

        #[arg(long = "event-type")]
        event_type: Option<String>,

        #[arg(long)]
        reason: Option<String>,

        #[arg(long, env = "KAIRO_WAKE_MODE", default_value = "wake")]
        mode: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum ThreadStatusArg {
    Open,
    Waiting,
    Blocked,
    Done,
}

impl From<ThreadStatusArg> for ThreadStatus {
    fn from(value: ThreadStatusArg) -> Self {
        match value {
            ThreadStatusArg::Open => ThreadStatus::Open,
            ThreadStatusArg::Waiting => ThreadStatus::Waiting,
            ThreadStatusArg::Blocked => ThreadStatus::Blocked,
            ThreadStatusArg::Done => ThreadStatus::Done,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum ThreadPriorityArg {
    Low,
    #[default]
    Normal,
    High,
}

impl From<ThreadPriorityArg> for ThreadPriority {
    fn from(value: ThreadPriorityArg) -> Self {
        match value {
            ThreadPriorityArg::Low => ThreadPriority::Low,
            ThreadPriorityArg::Normal => ThreadPriority::Normal,
            ThreadPriorityArg::High => ThreadPriority::High,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub enum WatcherModeArg {
    #[default]
    OnChange,
    NonEmpty,
}

impl From<WatcherModeArg> for WatcherMode {
    fn from(value: WatcherModeArg) -> Self {
        match value {
            WatcherModeArg::OnChange => WatcherMode::OnChange,
            WatcherModeArg::NonEmpty => WatcherMode::NonEmpty,
        }
    }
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
                action: CostCommand::Report { days, agent },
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

    #[test]
    fn inbox_and_wake_mode_parse() {
        let inbox = Cli::try_parse_from(["kairo", "inbox", "--agent", "example", "--json"])
            .expect("valid inbox");
        match inbox.command {
            Command::Inbox { agent, json } => {
                assert_eq!(agent.as_deref(), Some("example"));
                assert!(json);
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let wake = Cli::try_parse_from([
            "kairo",
            "wake-driver",
            "opencode",
            "--session",
            "sess_1",
            "--agent",
            "example",
            "--mode",
            "steer",
        ])
        .expect("valid wake driver");
        match wake.command {
            Command::WakeDriver {
                action: WakeDriverCommand::Opencode { mode, .. },
            } => assert_eq!(mode, "steer"),
            other => panic!("unexpected command: {other:?}"),
        }
    }

    #[test]
    fn source_commands_parse_add_remove_and_list() {
        let add = Cli::try_parse_from([
            "kairo", "source", "add", "--id", "feed", "--cmd", "check", "--every", "5s",
        ])
        .expect("valid source add");
        match add.command {
            Command::Source {
                action: SourceCommand::Add { id, cmd, every },
            } => {
                assert_eq!(id.as_deref(), Some("feed"));
                assert_eq!(cmd, "check");
                assert_eq!(every, "5s");
            }
            other => panic!("unexpected command: {other:?}"),
        }

        let remove = Cli::try_parse_from(["kairo", "source", "remove", "feed"])
            .expect("valid source remove");
        assert!(matches!(
            remove.command,
            Command::Source {
                action: SourceCommand::Remove { id }
            } if id == "feed"
        ));

        let list =
            Cli::try_parse_from(["kairo", "source", "list", "--all"]).expect("valid source list");
        assert!(matches!(
            list.command,
            Command::Source {
                action: SourceCommand::List { all: true }
            }
        ));
    }

    #[test]
    fn agent_pause_and_resume_parse_ids() {
        for (name, expected_resume) in [("pause", false), ("resume", true)] {
            let cli = Cli::try_parse_from(["kairo", "agent", name, "agent-a"]).expect("valid");
            match cli.command {
                Command::Agent {
                    action: AgentCommand::Pause { id },
                } => {
                    assert_eq!(id, "agent-a");
                    assert!(!expected_resume);
                }
                Command::Agent {
                    action: AgentCommand::Resume { id },
                } => {
                    assert_eq!(id, "agent-a");
                    assert!(expected_resume);
                }
                other => panic!("unexpected command: {other:?}"),
            }
        }
    }
}
