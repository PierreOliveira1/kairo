//! Kairo paths and declarative configuration (`config.toml`, `runners.toml`,
//! `agent.toml`).

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::domain::{now_epoch_ms, AgentMode, PolicyEffect};
use crate::error::CoreError;
use crate::policy::{is_generic_interpreter, parse_rate_limit, validate_policy_cmd};
use crate::time::next_cron_epoch_ms;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KairoPaths {
    home: PathBuf,
}

impl KairoPaths {
    pub fn from_home(home: PathBuf) -> Self {
        Self { home }
    }

    /// Resolves the home directory with priority: explicit argument > `KAIRO_HOME` >
    /// `$HOME/.kairo`.
    pub fn resolve(explicit_home: Option<PathBuf>) -> Result<Self, CoreError> {
        if let Some(home) = explicit_home {
            return Ok(Self::from_home(home));
        }

        if let Some(home) = env::var_os("KAIRO_HOME").filter(|value| !value.is_empty()) {
            return Ok(Self::from_home(PathBuf::from(home)));
        }

        let user_home = env::var_os("HOME")
            .or_else(|| env::var_os("USERPROFILE"))
            .filter(|value| !value.is_empty())
            .ok_or(CoreError::HomeDirUnavailable)?;

        Ok(Self::from_home(PathBuf::from(user_home).join(".kairo")))
    }

    pub fn home(&self) -> &Path {
        &self.home
    }

    pub fn config_file(&self) -> PathBuf {
        self.home.join("config.toml")
    }

    pub fn runners_file(&self) -> PathBuf {
        self.home.join("runners.toml")
    }

    pub fn agents_dir(&self) -> PathBuf {
        self.home.join("agents")
    }

    pub fn db_file(&self) -> PathBuf {
        self.home.join("kairo.db")
    }

    pub fn socket_file(&self) -> PathBuf {
        self.home.join("daemon.sock")
    }

    pub fn vault_file(&self) -> PathBuf {
        self.home.join("vault.enc")
    }

    pub fn skills_dir(&self) -> PathBuf {
        self.home.join("skills")
    }

    pub fn workspaces_dir(&self) -> PathBuf {
        self.home.join("workspaces")
    }

    pub fn sessions_dir(&self) -> PathBuf {
        self.home.join("sessions")
    }

    pub fn session_token_file(&self, agent_id: &str) -> PathBuf {
        self.sessions_dir().join(format!("{agent_id}.token"))
    }

    pub fn run_tmp_dir(&self, run_id: &str) -> PathBuf {
        self.home.join("tmp").join("runs").join(run_id)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalConfig {
    pub daemon: DaemonConfig,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DaemonConfig {
    pub poll_interval_ms: u64,
    pub lease_secs: u64,
    pub heartbeat_secs: u64,
    pub max_concurrent_runs: usize,
    pub log_format: String,
    /// UTC cron for the `memory-hygiene` routine (disabled when absent).
    #[serde(default)]
    pub hygiene_cron: Option<String>,
    /// Cheap runner used by the `memory-hygiene` routine.
    #[serde(default)]
    pub hygiene_runner: Option<String>,
    /// Maximum bytes of stdout/stderr returned by a tool.
    #[serde(default = "default_max_tool_output_bytes")]
    pub max_tool_output_bytes: usize,
}

fn default_max_tool_output_bytes() -> usize {
    4096
}

impl Default for DaemonConfig {
    fn default() -> Self {
        Self {
            poll_interval_ms: 500,
            lease_secs: 60,
            heartbeat_secs: 20,
            max_concurrent_runs: 4,
            log_format: "pretty".to_string(),
            hygiene_cron: None,
            hygiene_runner: None,
            max_tool_output_bytes: default_max_tool_output_bytes(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct RunnersConfig {
    pub runners: HashMap<String, RunnerSpec>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RunnerSpec {
    Cli {
        command: String,
        #[serde(default)]
        args: Vec<String>,
        usage_parser: UsageParserKind,
        #[serde(default)]
        env_passthrough: Vec<String>,
    },
    OpenaiCompat {
        base_url: String,
        api_key_secret: String,
        model: String,
        #[serde(default)]
        price_in_per_mtok: f64,
        #[serde(default)]
        price_out_per_mtok: f64,
    },
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum UsageParserKind {
    ClaudeStreamJson,
    OpencodeJson,
    #[default]
    Plain,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentConfig {
    pub agent: AgentIdentityConfig,
    pub budget: BudgetConfig,
    #[serde(default)]
    pub triage: Option<TriageConfig>,
    #[serde(default)]
    pub session: Option<SessionConfig>,
    #[serde(default)]
    pub runner: Option<AgentRunnerConfig>,
    #[serde(default)]
    pub tools: HashMap<String, ToolConfig>,
    #[serde(default)]
    pub policy: Vec<PolicyRule>,
    #[serde(default)]
    pub hooks: HooksConfig,
    #[serde(default)]
    pub schedules: Vec<AgentScheduleConfig>,
}

impl AgentConfig {
    pub fn effective_delivery(&self) -> SessionDelivery {
        if let Some(session) = &self.session {
            session.delivery
        } else if self.runner.is_some() {
            SessionDelivery::Cli
        } else {
            SessionDelivery::Pull
        }
    }

    pub fn effective_session(&self) -> SessionConfig {
        match &self.session {
            Some(session) => session.clone(),
            None => SessionConfig {
                delivery: self.effective_delivery(),
                ..SessionConfig::default()
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentScheduleConfig {
    pub id: String,
    pub cron: String,
    pub event_type: String,
    #[serde(default)]
    pub entity: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub payload_json: Option<String>,
    #[serde(default = "default_schedule_enabled")]
    pub enabled: bool,
}

fn default_schedule_enabled() -> bool {
    true
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentIdentityConfig {
    pub id: String,
    pub mode: AgentMode,
    pub workspace: PathBuf,
    #[serde(default)]
    pub skills: Vec<PathBuf>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct BudgetConfig {
    pub max_usd_per_run: f64,
    pub max_usd_per_day: f64,
    pub max_wakeups_chain: u32,
    pub timeout_secs: u64,
    #[serde(default)]
    pub cooldown_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriageConfig {
    pub runner: String,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub prefilter_cmd: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionDelivery {
    #[default]
    Pull,
    Wake,
    Cli,
}

pub const MAX_SESSION_LEASE_SECS: u64 = 86_400;

const MAX_AGENT_SCHEDULE_PAYLOAD_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionConfig {
    pub delivery: SessionDelivery,
    pub wake_cmd: Option<String>,
    pub wake_cooldown_secs: u64,
    pub lease_secs: u64,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            delivery: SessionDelivery::Pull,
            wake_cmd: None,
            wake_cooldown_secs: 10,
            lease_secs: 300,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentRunnerConfig {
    pub default: String,
    #[serde(default)]
    pub fallback: Option<String>,
    #[serde(default = "default_max_turns")]
    pub max_turns: u32,
}

fn default_max_turns() -> u32 {
    20
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolConfig {
    pub real_bin: PathBuf,
    #[serde(default)]
    pub env_from_vault: Vec<String>,
    #[serde(default)]
    pub allow_interpreter: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PolicyRule {
    pub cmd: String,
    pub effect: PolicyEffect,
    #[serde(default)]
    pub read_only: bool,
    #[serde(default)]
    pub always_ask: bool,
    #[serde(default)]
    pub rate_limit: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HooksConfig {
    pub on_approval_needed: Option<String>,
    pub on_escalation: Option<String>,
    pub on_budget_exceeded: Option<String>,
    pub on_run_failed: Option<String>,
    pub on_digest_ready: Option<String>,
}

pub fn load_global_config(path: &Path) -> Result<GlobalConfig, CoreError> {
    let raw = fs::read_to_string(path)?;
    let config: GlobalConfig = toml::from_str(&raw)?;
    validate_global_config(&config)?;
    Ok(config)
}

fn validate_global_config(config: &GlobalConfig) -> Result<(), CoreError> {
    let daemon = &config.daemon;

    if daemon.lease_secs == 0 {
        return Err(CoreError::InvalidConfig(
            "daemon.lease_secs must be >= 1".to_string(),
        ));
    }
    if daemon.heartbeat_secs == 0 {
        return Err(CoreError::InvalidConfig(
            "daemon.heartbeat_secs must be >= 1".to_string(),
        ));
    }
    if daemon.heartbeat_secs.saturating_mul(2) > daemon.lease_secs {
        return Err(CoreError::InvalidConfig(format!(
            "daemon.heartbeat_secs ({}) must be at most half of daemon.lease_secs ({})",
            daemon.heartbeat_secs, daemon.lease_secs
        )));
    }
    if daemon.poll_interval_ms == 0 {
        return Err(CoreError::InvalidConfig(
            "daemon.poll_interval_ms must be >= 1".to_string(),
        ));
    }
    if daemon.max_concurrent_runs == 0 {
        return Err(CoreError::InvalidConfig(
            "daemon.max_concurrent_runs must be >= 1".to_string(),
        ));
    }
    if let Some(expr) = daemon.hygiene_cron.as_deref() {
        next_cron_epoch_ms(expr, now_epoch_ms()).map_err(|error| {
            CoreError::InvalidConfig(format!("invalid daemon.hygiene_cron: {error}"))
        })?;
    }
    if daemon.max_tool_output_bytes < 256 {
        return Err(CoreError::InvalidConfig(format!(
            "daemon.max_tool_output_bytes ({}) must be >= 256",
            daemon.max_tool_output_bytes
        )));
    }

    Ok(())
}

pub fn load_runners_config(path: &Path) -> Result<RunnersConfig, CoreError> {
    let raw = fs::read_to_string(path)?;
    let config: RunnersConfig = toml::from_str(&raw)?;
    validate_runners_config(&config)?;
    Ok(config)
}

fn validate_runners_config(config: &RunnersConfig) -> Result<(), CoreError> {
    for (name, spec) in &config.runners {
        if let RunnerSpec::Cli {
            env_passthrough, ..
        } = spec
        {
            for key in env_passthrough {
                if key.to_ascii_uppercase().starts_with("KAIRO_") {
                    return Err(CoreError::InvalidConfig(format!(
                        "runners.{name}.env_passthrough cannot include '{key}': KAIRO_* variables are reserved"
                    )));
                }
            }
        }
    }

    Ok(())
}

pub fn load_agent(path: &Path) -> Result<AgentConfig, CoreError> {
    let raw = fs::read_to_string(path)?;
    let config: AgentConfig = toml::from_str(&raw)?;
    validate_agent_id(&config.agent.id, path)?;
    validate_agent_workspace(&config, path)?;
    validate_agent_limits(&config, path)?;
    validate_agent_session(&config, path)?;
    validate_agent_schedules(&config, path)?;
    validate_agent_policy(&config, path)?;
    validate_agent_tools(&config, path)?;
    Ok(config)
}

/// Loads every agent from `agents/<dir>/agent.toml` in deterministic order.
///
/// Directories without `agent.toml` are skipped. A missing agents directory
/// yields an empty list.
pub fn load_all_agents(agents_dir: &Path) -> Result<Vec<AgentConfig>, CoreError> {
    if !agents_dir.exists() {
        return Ok(Vec::new());
    }

    let mut agent_dirs = Vec::new();
    for entry in fs::read_dir(agents_dir)? {
        let entry = entry?;
        let dir = entry.path();
        if dir.is_dir() && dir.join("agent.toml").is_file() {
            agent_dirs.push(dir);
        }
    }
    agent_dirs.sort();

    let mut agents = Vec::with_capacity(agent_dirs.len());
    for dir in agent_dirs {
        agents.push(load_agent(&dir.join("agent.toml"))?);
    }
    Ok(agents)
}

fn validate_agent_id(id: &str, source: &Path) -> Result<(), CoreError> {
    let valid = !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-');

    if !valid {
        return Err(CoreError::InvalidConfig(format!(
            "invalid agent.id '{}' in {} (use 1..=64 characters A-Za-z0-9_-)",
            id,
            source.display()
        )));
    }
    Ok(())
}

fn validate_agent_workspace(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let workspace = &config.agent.workspace;
    if workspace.as_os_str().is_empty() {
        return Err(CoreError::InvalidConfig(format!(
            "agent.workspace cannot be empty in {}",
            source.display()
        )));
    }
    if workspace
        .components()
        .any(|component| matches!(component, std::path::Component::ParentDir))
    {
        return Err(CoreError::InvalidConfig(format!(
            "agent.workspace cannot contain '..' in {}",
            source.display()
        )));
    }
    Ok(())
}

fn validate_agent_limits(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let budget = &config.budget;

    if budget.timeout_secs == 0 {
        return Err(CoreError::InvalidConfig(format!(
            "budget.timeout_secs must be >= 1 in {}",
            source.display()
        )));
    }
    if let Some(runner) = &config.runner {
        if runner.max_turns == 0 {
            return Err(CoreError::InvalidConfig(format!(
                "runner.max_turns must be >= 1 in {}",
                source.display()
            )));
        }
    }
    if !budget.max_usd_per_run.is_finite() || budget.max_usd_per_run < 0.0 {
        return Err(CoreError::InvalidConfig(format!(
            "budget.max_usd_per_run must be finite and >= 0 in {}",
            source.display()
        )));
    }
    if !budget.max_usd_per_day.is_finite() || budget.max_usd_per_day < 0.0 {
        return Err(CoreError::InvalidConfig(format!(
            "budget.max_usd_per_day must be finite and >= 0 in {}",
            source.display()
        )));
    }

    Ok(())
}

fn validate_agent_session(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let delivery = config.effective_delivery();

    if delivery == SessionDelivery::Cli && config.runner.is_none() {
        return Err(CoreError::InvalidConfig(format!(
            "session.delivery = \"cli\" requires a [runner] block in {}",
            source.display()
        )));
    }

    if delivery == SessionDelivery::Wake {
        let has_wake_cmd = config
            .session
            .as_ref()
            .and_then(|session| session.wake_cmd.as_deref())
            .is_some_and(|wake_cmd| !wake_cmd.trim().is_empty());

        if !has_wake_cmd {
            return Err(CoreError::InvalidConfig(format!(
                "session.delivery = \"wake\" requires a non-empty session.wake_cmd in {}",
                source.display()
            )));
        }
    }

    if let Some(session) = &config.session {
        if !(10..=MAX_SESSION_LEASE_SECS).contains(&session.lease_secs) {
            return Err(CoreError::InvalidConfig(format!(
                "session.lease_secs ({}) must be between 10 and {MAX_SESSION_LEASE_SECS} in {}",
                session.lease_secs,
                source.display()
            )));
        }
    }

    Ok(())
}

fn validate_agent_schedules(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let mut seen = HashSet::new();

    for (index, schedule) in config.schedules.iter().enumerate() {
        if !is_valid_schedule_id(&schedule.id) {
            return Err(CoreError::InvalidConfig(format!(
                "invalid schedules[{index}].id '{}' in {} (use 1..=64 characters A-Za-z0-9_-)",
                schedule.id,
                source.display()
            )));
        }
        if !seen.insert(schedule.id.to_ascii_lowercase()) {
            return Err(CoreError::InvalidConfig(format!(
                "duplicate schedule id (case-insensitive) '{}' in {}",
                schedule.id,
                source.display()
            )));
        }
        next_cron_epoch_ms(&schedule.cron, now_epoch_ms()).map_err(|error| {
            CoreError::InvalidConfig(format!(
                "invalid schedules[{index}].cron '{}' in {}: {error}",
                schedule.cron,
                source.display()
            ))
        })?;
        if schedule.event_type.trim().is_empty() {
            return Err(CoreError::InvalidConfig(format!(
                "schedules[{index}].event_type must not be empty in {}",
                source.display()
            )));
        }
        if let Some(payload_json) = &schedule.payload_json {
            serde_json::from_str::<serde_json::Value>(payload_json).map_err(|error| {
                CoreError::InvalidConfig(format!(
                    "invalid schedules[{index}].payload_json in {}: {error}",
                    source.display()
                ))
            })?;
            if payload_json.len() > MAX_AGENT_SCHEDULE_PAYLOAD_BYTES {
                return Err(CoreError::InvalidConfig(format!(
                    "schedules[{index}].payload_json exceeds {MAX_AGENT_SCHEDULE_PAYLOAD_BYTES} bytes in {}",
                    source.display()
                )));
            }
        }
    }

    Ok(())
}

fn is_valid_schedule_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn validate_agent_policy(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    for (index, rule) in config.policy.iter().enumerate() {
        if let Err(error) = validate_policy_cmd(&rule.cmd) {
            return Err(CoreError::InvalidConfig(format!(
                "invalid policy[{index}].cmd in {}: {error}",
                source.display()
            )));
        }

        if let Some(raw) = rule.rate_limit.as_deref() {
            if let Err(error) = parse_rate_limit(raw) {
                return Err(CoreError::InvalidConfig(format!(
                    "invalid policy[{index}].rate_limit in {}: {error}",
                    source.display()
                )));
            }
        }
    }

    Ok(())
}

fn validate_agent_tools(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let mut seen = HashSet::new();

    for (name, tool) in &config.tools {
        if !is_safe_tool_name(name) {
            return Err(CoreError::InvalidConfig(format!(
                "invalid tool name '{name}' in {} (use 1..=64 characters A-Za-z0-9._- and avoid 'kairo')",
                source.display()
            )));
        }

        if !seen.insert(name.to_ascii_lowercase()) {
            return Err(CoreError::InvalidConfig(format!(
                "duplicate tool name (case-insensitive) '{name}' in {}",
                source.display()
            )));
        }

        if !tool.env_from_vault.is_empty() && !tool.allow_interpreter {
            let direct_interpreter = is_generic_interpreter(&tool.real_bin);
            let canonical_interpreter = fs::canonicalize(&tool.real_bin)
                .map(|canonical| is_generic_interpreter(&canonical))
                .unwrap_or(false);

            if direct_interpreter || canonical_interpreter {
                return Err(CoreError::InvalidConfig(format!(
                    "tool '{name}' in {} points to a generic interpreter with vault secrets; use allow_interpreter = true if this is intentional",
                    source.display()
                )));
            }
        }
    }

    Ok(())
}

fn is_safe_tool_name(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && !name.eq_ignore_ascii_case("kairo")
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn write(path: &Path, contents: impl AsRef<[u8]>) {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).expect("create directory");
        }
        fs::write(path, contents).expect("write file");
    }

    #[test]
    fn paths_are_derived_from_home() {
        let paths = KairoPaths::from_home(PathBuf::from("/tmp/kairo-home"));

        assert_eq!(paths.home(), Path::new("/tmp/kairo-home"));
        assert_eq!(
            paths.config_file(),
            PathBuf::from("/tmp/kairo-home/config.toml")
        );
        assert_eq!(
            paths.runners_file(),
            PathBuf::from("/tmp/kairo-home/runners.toml")
        );
        assert_eq!(paths.agents_dir(), PathBuf::from("/tmp/kairo-home/agents"));
        assert_eq!(paths.db_file(), PathBuf::from("/tmp/kairo-home/kairo.db"));
        assert_eq!(
            paths.socket_file(),
            PathBuf::from("/tmp/kairo-home/daemon.sock")
        );
        assert_eq!(
            paths.vault_file(),
            PathBuf::from("/tmp/kairo-home/vault.enc")
        );
        assert_eq!(paths.skills_dir(), PathBuf::from("/tmp/kairo-home/skills"));
        assert_eq!(
            paths.workspaces_dir(),
            PathBuf::from("/tmp/kairo-home/workspaces")
        );
        assert_eq!(
            paths.sessions_dir(),
            PathBuf::from("/tmp/kairo-home/sessions")
        );
        assert_eq!(
            paths.session_token_file("agent-a"),
            PathBuf::from("/tmp/kairo-home/sessions/agent-a.token")
        );
        assert_eq!(
            paths.run_tmp_dir("run_123"),
            PathBuf::from("/tmp/kairo-home/tmp/runs/run_123")
        );
    }

    #[test]
    fn resolve_prefers_explicit_home_over_kairo_home_env() {
        let _guard = ENV_LOCK.lock().expect("environment lock");
        env::set_var("KAIRO_HOME", "/tmp/kairo-from-env");

        let paths = KairoPaths::resolve(Some(PathBuf::from("/tmp/kairo-explicit")))
            .expect("explicit home always resolves");

        env::remove_var("KAIRO_HOME");
        assert_eq!(paths.home(), Path::new("/tmp/kairo-explicit"));
    }

    #[test]
    fn resolve_uses_kairo_home_env_as_fallback() {
        let _guard = ENV_LOCK.lock().expect("environment lock");
        env::set_var("KAIRO_HOME", "/tmp/kairo-from-env");

        let paths = KairoPaths::resolve(None).expect("KAIRO_HOME set");

        env::remove_var("KAIRO_HOME");
        assert_eq!(paths.home(), Path::new("/tmp/kairo-from-env"));
    }

    #[test]
    fn global_config_uses_daemon_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(&path, "");

        let config = load_global_config(&path).expect("empty config uses defaults");

        assert_eq!(config.daemon.poll_interval_ms, 500);
        assert_eq!(config.daemon.lease_secs, 60);
        assert_eq!(config.daemon.heartbeat_secs, 20);
        assert_eq!(config.daemon.max_concurrent_runs, 4);
        assert_eq!(config.daemon.log_format, "pretty");
        assert_eq!(config.daemon.hygiene_cron, None);
        assert_eq!(config.daemon.hygiene_runner, None);
        assert_eq!(config.daemon.max_tool_output_bytes, 4096);
    }

    #[test]
    fn global_config_parses_explicit_daemon_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(
            &path,
            r#"
[daemon]
poll_interval_ms = 1000
lease_secs = 30
heartbeat_secs = 10
max_concurrent_runs = 2
log_format = "json"
"#,
        );

        let config = load_global_config(&path).expect("valid config");

        assert_eq!(config.daemon.poll_interval_ms, 1000);
        assert_eq!(config.daemon.lease_secs, 30);
        assert_eq!(config.daemon.heartbeat_secs, 10);
        assert_eq!(config.daemon.max_concurrent_runs, 2);
        assert_eq!(config.daemon.log_format, "json");
    }

    #[test]
    fn global_config_rejects_invalid_daemon_limits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");

        let invalid_configs = [
            "poll_interval_ms = 0",
            "lease_secs = 0",
            "heartbeat_secs = 0",
            "max_concurrent_runs = 0",
            "lease_secs = 1\nheartbeat_secs = 5",
            "lease_secs = 1\nheartbeat_secs = 1",
        ];

        for daemon in invalid_configs {
            write(&path, format!("[daemon]\n{daemon}\n"));
            let result = load_global_config(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "config '{daemon}' should be rejected"
            );
        }
    }

    #[test]
    fn global_config_parses_hygiene_and_tool_output_settings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(
            &path,
            r#"
[daemon]
hygiene_cron = "0 3 * * *"
hygiene_runner = "cheap"
max_tool_output_bytes = 8192
"#,
        );

        let config = load_global_config(&path).expect("valid config");

        assert_eq!(config.daemon.hygiene_cron.as_deref(), Some("0 3 * * *"));
        assert_eq!(config.daemon.hygiene_runner.as_deref(), Some("cheap"));
        assert_eq!(config.daemon.max_tool_output_bytes, 8192);
    }

    #[test]
    fn global_config_rejects_invalid_hygiene_cron() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");

        for invalid in ["not a cron", "61 * * * *", "*/5 * *"] {
            write(&path, format!("[daemon]\nhygiene_cron = \"{invalid}\"\n"));
            let result = load_global_config(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "cron '{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn global_config_rejects_tool_output_limit_below_the_minimum() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");

        for bytes in [0, 1, 255] {
            write(
                &path,
                format!("[daemon]\nmax_tool_output_bytes = {bytes}\n"),
            );
            let result = load_global_config(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "limit {bytes} should be rejected"
            );
        }

        write(&path, "[daemon]\nmax_tool_output_bytes = 256\n");
        let config = load_global_config(&path).expect("minimum limit is valid");
        assert_eq!(config.daemon.max_tool_output_bytes, 256);
    }

    #[test]
    fn global_config_accepts_heartbeat_exactly_at_half_lease() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(
            &path,
            "[daemon]\nlease_secs = 60\nheartbeat_secs = 30\npoll_interval_ms = 1\nmax_concurrent_runs = 1\n",
        );

        let config = load_global_config(&path).expect("exact limit is valid");

        assert_eq!(config.daemon.lease_secs, 60);
        assert_eq!(config.daemon.heartbeat_secs, 30);
    }

    #[test]
    fn invalid_global_config_reports_toml_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(&path, "[daemon");

        let result = load_global_config(&path);

        assert!(matches!(result, Err(CoreError::TomlParse(_))));
    }

    #[test]
    fn runners_config_rejects_unknown_runner_kind() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("runners.toml");
        write(
            &path,
            r#"
[runners.mysterious]
kind = "telepathy"
"#,
        );

        let result = load_runners_config(&path);

        assert!(matches!(result, Err(CoreError::TomlParse(_))));
    }

    #[test]
    fn runners_config_parses_cli_and_openai_compat_with_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("runners.toml");
        write(
            &path,
            r#"
[runners.claude]
kind = "cli"
command = "claude"
args = ["-p", "{{prompt}}", "--output-format", "stream-json"]
usage_parser = "claude_stream_json"
env_passthrough = ["ANTHROPIC_API_KEY"]

[runners.local]
kind = "cli"
command = "opencode"
usage_parser = "plain"

[runners.gpt]
kind = "openai_compat"
base_url = "https://api.example.com/v1"
api_key_secret = "OPENAI_API_KEY"
model = "gpt-4.1-mini"
"#,
        );

        let config = load_runners_config(&path).expect("valid runners");

        assert_eq!(
            config.runners.get("claude"),
            Some(&RunnerSpec::Cli {
                command: "claude".to_string(),
                args: vec![
                    "-p".to_string(),
                    "{{prompt}}".to_string(),
                    "--output-format".to_string(),
                    "stream-json".to_string(),
                ],
                usage_parser: UsageParserKind::ClaudeStreamJson,
                env_passthrough: vec!["ANTHROPIC_API_KEY".to_string()],
            })
        );

        assert_eq!(
            config.runners.get("local"),
            Some(&RunnerSpec::Cli {
                command: "opencode".to_string(),
                args: Vec::new(),
                usage_parser: UsageParserKind::Plain,
                env_passthrough: Vec::new(),
            })
        );

        assert_eq!(
            config.runners.get("gpt"),
            Some(&RunnerSpec::OpenaiCompat {
                base_url: "https://api.example.com/v1".to_string(),
                api_key_secret: "OPENAI_API_KEY".to_string(),
                model: "gpt-4.1-mini".to_string(),
                price_in_per_mtok: 0.0,
                price_out_per_mtok: 0.0,
            })
        );
    }

    const AGENT_TOML: &str = r#"
[agent]
id = "assistant"
mode = "supervised"
workspace = "/tmp/kairo-workspace"
skills = ["/tmp/kairo-skills/core-always-on.md"]

[budget]
max_usd_per_run = 2.5
max_usd_per_day = 20.0
max_wakeups_chain = 5
timeout_secs = 900

[triage]
runner = "local"

[runner]
default = "claude"

[[policy]]
cmd = "git status"
effect = "allow"
read_only = true

[tools.git]
real_bin = "/usr/bin/git"
"#;

    #[test]
    fn agent_config_parses_with_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(&path, AGENT_TOML);

        let config = load_agent(&path).expect("valid agent");

        assert_eq!(config.agent.id, "assistant");
        assert_eq!(config.agent.mode, AgentMode::Supervised);
        assert_eq!(
            config.agent.workspace,
            PathBuf::from("/tmp/kairo-workspace")
        );
        assert_eq!(
            config.agent.skills,
            vec![PathBuf::from("/tmp/kairo-skills/core-always-on.md")]
        );

        assert_eq!(config.budget.cooldown_secs, 0);
        assert_eq!(
            config.triage.as_ref().expect("triage present").runner,
            "local"
        );
        assert_eq!(config.session, None);
        let runner = config.runner.as_ref().expect("runner present");
        assert_eq!(runner.max_turns, 20);
        assert_eq!(runner.fallback, None);
        assert_eq!(config.effective_delivery(), SessionDelivery::Cli);

        let policy = config.policy.first().expect("policy rule");
        assert_eq!(policy.rate_limit, None);
        assert!(!policy.always_ask);

        let tool = config.tools.get("git").expect("git tool");
        assert!(!tool.allow_interpreter);
        assert!(tool.env_from_vault.is_empty());

        assert_eq!(config.hooks, HooksConfig::default());
    }

    #[test]
    fn agent_with_runner_and_without_session_defaults_to_cli() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(&path, AGENT_TOML);

        let config = load_agent(&path).expect("valid agent");

        assert!(config.session.is_none());
        assert!(config.runner.is_some());
        assert_eq!(config.effective_delivery(), SessionDelivery::Cli);
        assert_eq!(
            config.effective_session(),
            SessionConfig {
                delivery: SessionDelivery::Cli,
                ..SessionConfig::default()
            }
        );
    }

    #[test]
    fn agent_without_session_or_runner_defaults_to_pull() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace("[runner]\ndefault = \"claude\"\n", ""),
        );

        let config = load_agent(&path).expect("pull agent is valid");

        assert!(config.runner.is_none());
        assert_eq!(config.effective_delivery(), SessionDelivery::Pull);
        assert_eq!(config.effective_session(), SessionConfig::default());
    }

    #[test]
    fn agent_accepts_explicit_pull_session_without_runner() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML
                .replace("[runner]\ndefault = \"claude\"\n", "")
                .replace("[triage]", "[session]\ndelivery = \"pull\"\n\n[triage]"),
        );

        let config = load_agent(&path).expect("pull session is valid");

        assert!(config.runner.is_none());
        assert_eq!(config.effective_delivery(), SessionDelivery::Pull);
    }

    #[test]
    fn agent_parses_session_config_with_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace(
                "[runner]",
                "[session]\ndelivery = \"wake\"\nwake_cmd = \"/usr/bin/true\"\n\n[runner]",
            ),
        );

        let config = load_agent(&path).expect("valid session");
        let session = config.session.as_ref().expect("session present");

        assert_eq!(session.delivery, SessionDelivery::Wake);
        assert_eq!(session.wake_cmd.as_deref(), Some("/usr/bin/true"));
        assert_eq!(session.wake_cooldown_secs, 10);
        assert_eq!(session.lease_secs, 300);
        assert_eq!(config.effective_delivery(), SessionDelivery::Wake);
        assert_eq!(config.effective_session(), session.clone());
    }

    #[test]
    fn agent_rejects_wake_delivery_without_a_non_empty_wake_cmd() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for session_block in [
            "[session]\ndelivery = \"wake\"\n",
            "[session]\ndelivery = \"wake\"\nwake_cmd = \"   \"\n",
        ] {
            write(
                &path,
                AGENT_TOML.replace("[runner]", &format!("{session_block}\n[runner]")),
            );
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "wake session '{session_block}' should be rejected"
            );
        }
    }

    #[test]
    fn agent_rejects_cli_delivery_without_runner() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML
                .replace("[runner]\ndefault = \"claude\"\n", "")
                .replace("[triage]", "[session]\ndelivery = \"cli\"\n\n[triage]"),
        );

        let result = load_agent(&path);

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));
    }

    #[test]
    fn agent_rejects_session_lease_below_the_minimum() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace("[runner]", "[session]\nlease_secs = 9\n\n[runner]"),
        );

        let result = load_agent(&path);

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));
    }

    #[test]
    fn agent_rejects_session_lease_above_the_maximum() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace(
                "[runner]",
                &format!(
                    "[session]\nlease_secs = {}\n\n[runner]",
                    MAX_SESSION_LEASE_SECS + 1
                ),
            ),
        );

        let result = load_agent(&path);

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));

        write(
            &path,
            AGENT_TOML.replace(
                "[runner]",
                &format!("[session]\nlease_secs = {MAX_SESSION_LEASE_SECS}\n\n[runner]"),
            ),
        );
        load_agent(&path).expect("maximum session lease is valid");
    }

    #[test]
    fn load_all_agents_reads_directories_in_order_and_skips_others() {
        let dir = tempfile::tempdir().expect("tempdir");
        let agents_dir = dir.path().join("agents");
        fs::create_dir_all(agents_dir.join("zeta")).expect("create zeta");
        write(
            &agents_dir.join("zeta/agent.toml"),
            AGENT_TOML.replace("assistant", "zeta"),
        );
        write(
            &agents_dir.join("alpha/agent.toml"),
            AGENT_TOML.replace("assistant", "alpha"),
        );
        fs::create_dir_all(agents_dir.join("no-config")).expect("create no-config");

        let agents = load_all_agents(&agents_dir).expect("valid agents");
        let ids: Vec<&str> = agents.iter().map(|agent| agent.agent.id.as_str()).collect();

        assert_eq!(ids, vec!["alpha", "zeta"]);
    }

    #[test]
    fn load_all_agents_returns_empty_when_directory_is_missing() {
        let dir = tempfile::tempdir().expect("tempdir");
        let agents =
            load_all_agents(&dir.path().join("does-not-exist")).expect("missing directory");
        assert!(agents.is_empty());
    }

    #[test]
    fn load_agent_rejects_empty_or_path_like_ids() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        let invalid_ids = vec![
            String::new(),
            "   ".to_string(),
            "../escape".to_string(),
            "a/b".to_string(),
            "a:b".to_string(),
            "a b".to_string(),
            "a\\\\b".to_string(),
            "a".repeat(65),
        ];

        for invalid in invalid_ids {
            write(&path, AGENT_TOML.replace("assistant", &invalid));
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "id '{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_accepts_id_at_max_length() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        let id = "a".repeat(64);
        write(&path, AGENT_TOML.replace("assistant", &id));

        let config = load_agent(&path).expect("64-character id is valid");

        assert_eq!(config.agent.id, id);
    }

    #[test]
    fn load_agent_rejects_invalid_limits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        let invalid_limits = [
            ("timeout_secs = 900", "timeout_secs = 0"),
            (
                "default = \"claude\"",
                "default = \"claude\"\nmax_turns = 0",
            ),
            ("max_usd_per_run = 2.5", "max_usd_per_run = -1.0"),
            ("max_usd_per_day = 20.0", "max_usd_per_day = -1.0"),
            ("max_usd_per_run = 2.5", "max_usd_per_run = nan"),
            ("max_usd_per_day = 20.0", "max_usd_per_day = inf"),
        ];

        for (original, replacement) in invalid_limits {
            write(&path, AGENT_TOML.replace(original, replacement));
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "limit '{replacement}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_rejects_invalid_policy_cmds_and_rate_limits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        let invalid_policies = [
            ("cmd = \"git status\"", "cmd = \"   \""),
            ("cmd = \"git status\"", "cmd = \"git [\""),
            (
                "cmd = \"git status\"",
                "cmd = \"git status\"\nrate_limit = \"0/hour\"",
            ),
            (
                "cmd = \"git status\"",
                "cmd = \"git status\"\nrate_limit = \"ten\"",
            ),
        ];

        for (original, replacement) in invalid_policies {
            write(&path, AGENT_TOML.replace(original, replacement));
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "policy '{replacement}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_accepts_valid_rate_limits() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace(
                "cmd = \"git status\"",
                "cmd = \"git status\"\nrate_limit = \"10/hour\"",
            ),
        );

        let config = load_agent(&path).expect("valid rate limit");

        assert_eq!(config.policy[0].rate_limit.as_deref(), Some("10/hour"));
    }

    #[test]
    fn runners_config_rejects_kairo_passthrough_variables() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("runners.toml");

        for reserved in [
            "KAIRO_VAULT_PASSPHRASE",
            "kairo_vault_key_file",
            "KAIRO_HOME",
        ] {
            write(
                &path,
                format!(
                    "[runners.claude]\nkind = \"cli\"\ncommand = \"claude\"\nusage_parser = \"plain\"\nenv_passthrough = [\"{reserved}\"]\n"
                ),
            );
            let result = load_runners_config(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "env_passthrough '{reserved}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_rejects_unsafe_tool_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        let invalid_names = [
            "kairo".to_string(),
            "Kairo".to_string(),
            "../escape".to_string(),
            "a/b".to_string(),
            "a b".to_string(),
            "a:b".to_string(),
            "a".repeat(65),
        ];

        for name in invalid_names {
            write(
                &path,
                AGENT_TOML.replace("[tools.git]", &format!("[tools.\"{name}\"]")),
            );
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "tool name '{name}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_accepts_versioned_tool_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            AGENT_TOML.replace("[tools.git]", "[tools.\"python3.12\"]"),
        );

        let config = load_agent(&path).expect("versioned name is valid");

        assert!(config.tools.contains_key("python3.12"));
    }

    #[test]
    fn load_agent_rejects_duplicate_tool_names_ignoring_case() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        let duplicate = format!("{AGENT_TOML}\n[tools.Git]\nreal_bin = \"/usr/bin/git\"\n");
        write(&path, duplicate);

        let result = load_agent(&path);

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));
    }

    #[cfg(unix)]
    #[test]
    fn load_agent_rejects_secret_tools_that_resolve_to_interpreters() {
        use std::os::unix::fs::symlink;

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        write(
            &path,
            AGENT_TOML.replace(
                "real_bin = \"/usr/bin/git\"",
                "real_bin = \"/bin/sh\"\nenv_from_vault = [\"TOKEN\"]",
            ),
        );
        assert!(
            matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
            "direct interpreter with secrets should be rejected"
        );

        let disguised = dir.path().join("mytool");
        symlink("/bin/sh", &disguised).expect("create symlink to /bin/sh");
        write(
            &path,
            AGENT_TOML.replace(
                "real_bin = \"/usr/bin/git\"",
                &format!(
                    "real_bin = \"{}\"\nenv_from_vault = [\"TOKEN\"]",
                    disguised.display()
                ),
            ),
        );
        assert!(
            matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
            "symlink to interpreter with secrets should be rejected"
        );
    }

    #[test]
    fn load_agent_rejects_parent_dir_or_empty_workspace() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for bad in ["", "..", "workspaces/../sessions", "/tmp/../etc"] {
            write(
                &path,
                AGENT_TOML.replace(
                    "workspace = \"/tmp/kairo-workspace\"",
                    &format!("workspace = \"{bad}\""),
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "workspace '{bad}' should be rejected"
            );
        }
    }

    #[test]
    fn invalid_agents_directory_propagates_load_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("agents/broken/agent.toml"), "not toml");

        let result = load_all_agents(&dir.path().join("agents"));

        assert!(matches!(result, Err(CoreError::TomlParse(_))));
    }

    #[test]
    fn agent_accepts_config_schedules_with_five_and_six_field_crons() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            format!(
                "{AGENT_TOML}\n[[schedules]]\nid = \"five\"\ncron = \"*/5 * * * *\"\nevent_type = \"timer\"\nentity = \"lead:1\"\nreason = \"five\"\n\n[[schedules]]\nid = \"six\"\ncron = \"0 */5 * * * *\"\nevent_type = \"timer\"\npayload_json = '{{\"ok\":true}}'\n"
            ),
        );

        let config = load_agent(&path).expect("valid config schedules");

        assert_eq!(config.schedules.len(), 2);
        assert_eq!(config.schedules[0].id, "five");
        assert_eq!(config.schedules[0].entity.as_deref(), Some("lead:1"));
        assert_eq!(config.schedules[0].reason.as_deref(), Some("five"));
        assert!(config.schedules[0].enabled);
        assert_eq!(config.schedules[1].id, "six");
        assert_eq!(
            config.schedules[1].payload_json.as_deref(),
            Some("{\"ok\":true}")
        );
    }

    #[test]
    fn agent_rejects_invalid_config_schedule_ids_and_duplicates() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for id in ["", "bad id", "a/b", "a:b", "a".repeat(65).as_str()] {
            write(
                &path,
                format!(
                    "{AGENT_TOML}\n[[schedules]]\nid = \"{id}\"\ncron = \"* * * * *\"\nevent_type = \"timer\"\n"
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "id '{id}' should be rejected"
            );
        }

        write(
            &path,
            format!(
                "{AGENT_TOML}\n[[schedules]]\nid = \"Pulse\"\ncron = \"* * * * *\"\nevent_type = \"timer\"\n\n[[schedules]]\nid = \"pulse\"\ncron = \"* * * * *\"\nevent_type = \"timer\"\n"
            ),
        );
        assert!(matches!(
            load_agent(&path),
            Err(CoreError::InvalidConfig(_))
        ));
    }

    #[test]
    fn agent_rejects_invalid_config_schedule_cron_event_type_and_payload() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for (cron, event_type, payload) in [
            ("not a cron", "timer", None),
            ("61 * * * *", "timer", None),
            ("* * * * *", "   ", None),
            ("* * * * *", "timer", Some("{not json}")),
        ] {
            let payload_line = payload
                .map(|payload| format!("payload_json = '{payload}'\n"))
                .unwrap_or_default();
            write(
                &path,
                format!(
                    "{AGENT_TOML}\n[[schedules]]\nid = \"pulse\"\ncron = \"{cron}\"\nevent_type = \"{event_type}\"\n{payload_line}"
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "cron '{cron}', event_type '{event_type}', payload {payload:?} should be rejected"
            );
        }
    }

    #[test]
    fn agent_rejects_config_schedule_payloads_above_the_limit() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        let payload = format!("\"{}\"", "x".repeat(MAX_AGENT_SCHEDULE_PAYLOAD_BYTES));

        write(
            &path,
            format!(
                "{AGENT_TOML}\n[[schedules]]\nid = \"big\"\ncron = \"* * * * *\"\nevent_type = \"timer\"\npayload_json = '{payload}'\n"
            ),
        );

        assert!(matches!(
            load_agent(&path),
            Err(CoreError::InvalidConfig(_))
        ));
    }
}
