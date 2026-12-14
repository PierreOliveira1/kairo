use std::collections::HashSet;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::domain::{now_epoch_ms, AgentMode, WatcherMode};
use crate::error::CoreError;
use crate::time::{
    next_cron_epoch_ms, next_spec_epoch_ms, parse_days_mask, parse_duration_range_secs,
    parse_duration_secs, parse_time_window, parse_timezone, ScheduleSpec, ScheduleTimezone,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KairoPaths {
    home: PathBuf,
}

impl KairoPaths {
    pub fn from_home(home: PathBuf) -> Self {
        Self { home }
    }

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

    pub fn agents_dir(&self) -> PathBuf {
        self.home.join("agents")
    }

    pub fn db_file(&self) -> PathBuf {
        self.home.join("kairo.db")
    }

    pub fn socket_file(&self) -> PathBuf {
        self.home.join("daemon.sock")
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

    pub fn agent_dir(&self, agent_id: &str) -> PathBuf {
        self.agents_dir().join(agent_id)
    }

    pub fn agent_config_file(&self, agent_id: &str) -> PathBuf {
        self.agent_dir(agent_id).join("agent.toml")
    }

    pub fn agent_role_file(&self, agent_id: &str) -> PathBuf {
        self.agent_dir(agent_id).join("ROLE.md")
    }

    pub fn daemon_log_file(&self) -> PathBuf {
        self.home.join("daemon.log")
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct GlobalConfig {
    pub daemon: DaemonConfig,
    pub llm: Option<LlmConfig>,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DaemonConfig {
    pub poll_interval_ms: u64,
    pub lease_secs: u64,
    pub heartbeat_secs: u64,
    pub max_concurrent_runs: usize,
    pub log_format: String,

    pub hygiene_cron: Option<String>,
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
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LlmConfig {
    pub base_url: String,
    pub api_key_env: String,
    pub model: String,
    #[serde(default)]
    pub price_in_per_mtok: f64,
    #[serde(default)]
    pub price_out_per_mtok: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentConfig {
    pub agent: AgentIdentityConfig,
    #[serde(default)]
    pub session: SessionConfig,
    #[serde(default)]
    pub budget: BudgetConfig,
    #[serde(default)]
    pub triage: Option<TriageConfig>,
    #[serde(default)]
    pub schedules: Vec<AgentScheduleConfig>,
    #[serde(default)]
    pub watchers: Vec<AgentWatcherConfig>,
    #[serde(default)]
    pub hooks: HooksConfig,
}

impl AgentConfig {
    pub fn effective_delivery(&self) -> SessionDelivery {
        self.session.delivery
    }

    pub fn effective_session(&self) -> SessionConfig {
        self.session.clone()
    }

    pub fn effective_timezone(&self) -> Result<ScheduleTimezone, CoreError> {
        match self.agent.timezone.as_deref() {
            Some(raw) => parse_timezone(raw),
            None => Ok(ScheduleTimezone::Local),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AgentIdentityConfig {
    pub id: String,
    #[serde(default)]
    pub mode: AgentMode,
    pub workspace: PathBuf,
    #[serde(default)]
    pub skills: Vec<PathBuf>,
    #[serde(default)]
    pub timezone: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct BudgetConfig {
    pub max_usd_per_day: f64,
    pub max_wakeups_chain: u32,
    pub cooldown_secs: u64,
}

impl Default for BudgetConfig {
    fn default() -> Self {
        Self {
            max_usd_per_day: 10.0,
            max_wakeups_chain: 3,
            cooldown_secs: 0,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TriageConfig {
    pub enabled: bool,
    pub model: Option<String>,
    pub prefilter_cmd: Option<String>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionDelivery {
    #[default]
    Pull,
    Wake,
}

pub const MAX_SESSION_LEASE_SECS: u64 = 86_400;
pub const DEFAULT_COALESCE_MAX_EVENTS: usize = 10;
pub const MAX_COALESCE_EVENTS: usize = 50;
pub const DEFAULT_STEER_MIN_PRIORITY: i64 = 80;

const MAX_AGENT_SCHEDULE_PAYLOAD_BYTES: usize = 16 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct SessionConfig {
    pub delivery: SessionDelivery,
    pub wake_cmd: Option<String>,
    pub wake_cooldown_secs: u64,
    pub lease_secs: u64,
    #[serde(default)]
    pub require_attach: bool,
    pub coalesce_max_events: usize,
    pub steer_enabled: bool,
    pub steer_min_priority: i64,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            delivery: SessionDelivery::Pull,
            wake_cmd: None,
            wake_cooldown_secs: 10,
            lease_secs: 1_800,
            require_attach: false,
            coalesce_max_events: DEFAULT_COALESCE_MAX_EVENTS,
            steer_enabled: true,
            steer_min_priority: DEFAULT_STEER_MIN_PRIORITY,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentScheduleConfig {
    pub id: String,
    #[serde(default)]
    pub cron: Option<String>,
    #[serde(default)]
    pub every: Option<String>,
    #[serde(default)]
    pub window: Option<String>,
    #[serde(default)]
    pub active_hours: Option<String>,
    #[serde(default)]
    pub days: Option<String>,
    #[serde(default)]
    pub timezone: Option<String>,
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

impl AgentScheduleConfig {
    pub fn to_spec(&self, agent_timezone: Option<&str>) -> Result<ScheduleSpec, CoreError> {
        let timezone = self.timezone.as_deref().or(agent_timezone);
        match (&self.cron, &self.every, &self.window) {
            (Some(cron), None, None) => {
                if self.active_hours.is_some() || self.days.is_some() {
                    return Err(CoreError::InvalidConfig(format!(
                        "schedules '{}' cannot combine cron with active_hours or days",
                        self.id
                    )));
                }
                let expr = cron.trim();
                if expr.is_empty() {
                    return Err(CoreError::InvalidConfig(format!(
                        "schedules '{}' has an empty cron expression",
                        self.id
                    )));
                }
                Ok(ScheduleSpec::Cron {
                    expr: expr.to_string(),
                    timezone: timezone.map(ToString::to_string),
                })
            }
            (None, Some(every), None) => {
                if self.days.is_some() {
                    return Err(CoreError::InvalidConfig(format!(
                        "schedules '{}' cannot combine every with days",
                        self.id
                    )));
                }
                if let Some(active_hours) = self.active_hours.as_deref() {
                    parse_time_window(active_hours)?;
                }
                let (min_secs, max_secs) = parse_duration_range_secs(every)?;
                Ok(ScheduleSpec::Every {
                    min_secs,
                    max_secs,
                    active_hours: self.active_hours.clone(),
                    timezone: timezone.map(ToString::to_string),
                })
            }
            (None, None, Some(window)) => {
                if self.active_hours.is_some() {
                    return Err(CoreError::InvalidConfig(format!(
                        "schedules '{}' cannot combine window with active_hours",
                        self.id
                    )));
                }
                let parsed = parse_time_window(window)?;
                if let Some(days) = self.days.as_deref() {
                    parse_days_mask(days)?;
                }
                Ok(ScheduleSpec::Window {
                    start: format!(
                        "{:02}:{:02}",
                        parsed.start_minute / 60,
                        parsed.start_minute % 60
                    ),
                    end: format!(
                        "{:02}:{:02}",
                        parsed.end_minute / 60,
                        parsed.end_minute % 60
                    ),
                    days: self.days.clone(),
                    timezone: timezone.map(ToString::to_string),
                })
            }
            _ => Err(CoreError::InvalidConfig(format!(
                "schedules '{}' must set exactly one of cron, every, or window",
                self.id
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentWatcherConfig {
    pub id: String,
    pub cmd: String,
    pub every: String,
    #[serde(default)]
    pub mode: WatcherMode,
    #[serde(default = "default_watcher_event_type")]
    pub event_type: String,
    #[serde(default)]
    pub entity: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub active_hours: Option<String>,
    #[serde(default)]
    pub emit_initial: bool,
    #[serde(default = "default_schedule_enabled")]
    pub enabled: bool,
}

impl AgentWatcherConfig {
    pub fn interval_secs(&self) -> Result<u64, CoreError> {
        let interval = parse_duration_secs(&self.every)?;
        if interval < 10 {
            return Err(CoreError::InvalidConfig(format!(
                "watcher '{}' every '{}' must be at least 10s",
                self.id, self.every
            )));
        }
        Ok(interval)
    }
}

fn default_schedule_enabled() -> bool {
    true
}

fn default_watcher_event_type() -> String {
    "watcher_triggered".to_string()
}

pub const MIN_SOURCE_INTERVAL_SECS: u64 = 5;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceConfig {
    pub id: String,
    pub cmd: String,
    pub every: String,
    #[serde(default = "default_schedule_enabled")]
    pub enabled: bool,
}

impl SourceConfig {
    pub fn interval_secs(&self) -> Result<u64, CoreError> {
        let interval = parse_duration_secs(&self.every)?;
        if interval < MIN_SOURCE_INTERVAL_SECS {
            return Err(CoreError::InvalidConfig(format!(
                "source '{}' every '{}' must be at least {MIN_SOURCE_INTERVAL_SECS}s",
                self.id, self.every
            )));
        }
        Ok(interval)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct HooksConfig {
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
    if let Some(llm) = &config.llm {
        validate_llm_config(llm)?;
    }
    validate_global_sources(&config.sources)?;

    Ok(())
}

fn validate_global_sources(sources: &[SourceConfig]) -> Result<(), CoreError> {
    let mut seen = HashSet::new();

    for (index, source) in sources.iter().enumerate() {
        if !is_valid_schedule_id(&source.id) {
            return Err(CoreError::InvalidConfig(format!(
                "invalid sources[{index}].id '{}' (use 1..=64 characters A-Za-z0-9_-)",
                source.id
            )));
        }
        if !seen.insert(source.id.to_ascii_lowercase()) {
            return Err(CoreError::InvalidConfig(format!(
                "duplicate source id (case-insensitive) '{}'",
                source.id
            )));
        }
        if source.cmd.trim().is_empty() {
            return Err(CoreError::InvalidConfig(format!(
                "sources[{index}].cmd must not be empty"
            )));
        }
        source.interval_secs().map_err(|error| {
            CoreError::InvalidConfig(format!("invalid sources[{index}].every: {error}"))
        })?;
    }

    Ok(())
}

fn validate_llm_config(llm: &LlmConfig) -> Result<(), CoreError> {
    if !(llm.base_url.starts_with("http://") || llm.base_url.starts_with("https://")) {
        return Err(CoreError::InvalidConfig(
            "llm.base_url must start with http:// or https://".to_string(),
        ));
    }
    if llm.api_key_env.trim().is_empty() {
        return Err(CoreError::InvalidConfig(
            "llm.api_key_env must not be empty".to_string(),
        ));
    }
    if llm.api_key_env.starts_with("KAIRO_") {
        return Err(CoreError::InvalidConfig(
            "llm.api_key_env must not start with KAIRO_".to_string(),
        ));
    }
    if llm.model.trim().is_empty() {
        return Err(CoreError::InvalidConfig(
            "llm.model must not be empty".to_string(),
        ));
    }
    if !llm.price_in_per_mtok.is_finite() || llm.price_in_per_mtok < 0.0 {
        return Err(CoreError::InvalidConfig(
            "llm.price_in_per_mtok must be finite and >= 0".to_string(),
        ));
    }
    if !llm.price_out_per_mtok.is_finite() || llm.price_out_per_mtok < 0.0 {
        return Err(CoreError::InvalidConfig(
            "llm.price_out_per_mtok must be finite and >= 0".to_string(),
        ));
    }

    Ok(())
}

pub fn load_agent(path: &Path) -> Result<AgentConfig, CoreError> {
    let raw = fs::read_to_string(path)?;
    let config: AgentConfig = toml::from_str(&raw)?;
    validate_agent_id(&config.agent.id, path)?;
    validate_agent_workspace(&config, path)?;
    validate_agent_session(&config, path)?;
    validate_agent_budget(&config, path)?;
    validate_agent_timezone(&config, path)?;
    validate_agent_schedules(&config, path)?;
    validate_agent_watchers(&config, path)?;
    Ok(config)
}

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

pub fn is_valid_agent_id(id: &str) -> bool {
    (1..=64).contains(&id.len())
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

fn validate_agent_id(id: &str, source: &Path) -> Result<(), CoreError> {
    if !is_valid_agent_id(id) {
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

fn validate_agent_session(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let session = &config.session;

    if session.delivery == SessionDelivery::Wake {
        let has_wake_cmd = session
            .wake_cmd
            .as_deref()
            .is_some_and(|wake_cmd| !wake_cmd.trim().is_empty());
        if !has_wake_cmd {
            return Err(CoreError::InvalidConfig(format!(
                "session.delivery = \"wake\" requires a non-empty session.wake_cmd in {}",
                source.display()
            )));
        }
    }

    if !(10..=MAX_SESSION_LEASE_SECS).contains(&session.lease_secs) {
        return Err(CoreError::InvalidConfig(format!(
            "session.lease_secs ({}) must be between 10 and {MAX_SESSION_LEASE_SECS} in {}",
            session.lease_secs,
            source.display()
        )));
    }
    if !(1..=MAX_COALESCE_EVENTS).contains(&session.coalesce_max_events) {
        return Err(CoreError::InvalidConfig(format!(
            "session.coalesce_max_events ({}) must be between 1 and {MAX_COALESCE_EVENTS} in {}",
            session.coalesce_max_events,
            source.display()
        )));
    }

    Ok(())
}

fn validate_agent_budget(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let budget = &config.budget;

    if !budget.max_usd_per_day.is_finite() || budget.max_usd_per_day < 0.0 {
        return Err(CoreError::InvalidConfig(format!(
            "budget.max_usd_per_day must be finite and >= 0 in {}",
            source.display()
        )));
    }

    Ok(())
}

fn validate_agent_timezone(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    if let Some(timezone) = config.agent.timezone.as_deref() {
        parse_timezone(timezone).map_err(|error| {
            CoreError::InvalidConfig(format!(
                "invalid agent.timezone '{}' in {}: {error}",
                timezone,
                source.display()
            ))
        })?;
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
        let spec = schedule
            .to_spec(config.agent.timezone.as_deref())
            .map_err(|error| {
                CoreError::InvalidConfig(format!(
                    "invalid schedules[{index}] in {}: {error}",
                    source.display()
                ))
            })?;
        next_spec_epoch_ms(&spec, now_epoch_ms()).map_err(|error| {
            CoreError::InvalidConfig(format!(
                "invalid schedules[{index}] in {}: {error}",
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

fn validate_agent_watchers(config: &AgentConfig, source: &Path) -> Result<(), CoreError> {
    let mut seen = HashSet::new();

    for (index, watcher) in config.watchers.iter().enumerate() {
        if !is_valid_schedule_id(&watcher.id) {
            return Err(CoreError::InvalidConfig(format!(
                "invalid watchers[{index}].id '{}' in {} (use 1..=64 characters A-Za-z0-9_-)",
                watcher.id,
                source.display()
            )));
        }
        if !seen.insert(watcher.id.to_ascii_lowercase()) {
            return Err(CoreError::InvalidConfig(format!(
                "duplicate watcher id (case-insensitive) '{}' in {}",
                watcher.id,
                source.display()
            )));
        }
        if watcher.cmd.trim().is_empty() {
            return Err(CoreError::InvalidConfig(format!(
                "watchers[{index}].cmd must not be empty in {}",
                source.display()
            )));
        }
        watcher.interval_secs().map_err(|error| {
            CoreError::InvalidConfig(format!(
                "invalid watchers[{index}].every '{}' in {}: {error}",
                watcher.every,
                source.display()
            ))
        })?;
        if let Some(active_hours) = watcher.active_hours.as_deref() {
            parse_time_window(active_hours).map_err(|error| {
                CoreError::InvalidConfig(format!(
                    "invalid watchers[{index}].active_hours '{}' in {}: {error}",
                    active_hours,
                    source.display()
                ))
            })?;
        }
        if watcher.event_type.trim().is_empty() {
            return Err(CoreError::InvalidConfig(format!(
                "watchers[{index}].event_type must not be empty in {}",
                source.display()
            )));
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
        assert_eq!(paths.agents_dir(), PathBuf::from("/tmp/kairo-home/agents"));
        assert_eq!(paths.db_file(), PathBuf::from("/tmp/kairo-home/kairo.db"));
        assert_eq!(
            paths.socket_file(),
            PathBuf::from("/tmp/kairo-home/daemon.sock")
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
            paths.agent_dir("agent-a"),
            PathBuf::from("/tmp/kairo-home/agents/agent-a")
        );
        assert_eq!(
            paths.agent_config_file("agent-a"),
            PathBuf::from("/tmp/kairo-home/agents/agent-a/agent.toml")
        );
        assert_eq!(
            paths.agent_role_file("agent-a"),
            PathBuf::from("/tmp/kairo-home/agents/agent-a/ROLE.md")
        );
        assert_eq!(
            paths.daemon_log_file(),
            PathBuf::from("/tmp/kairo-home/daemon.log")
        );
    }

    #[test]
    fn agent_ids_follow_the_shared_validation_rule() {
        for valid in ["a", "agent-a", "Agent_1", "a".repeat(64).as_str()] {
            assert!(is_valid_agent_id(valid), "{valid} should be valid");
        }
        for invalid in ["", "a b", "a/b", "a:b", "a.b", "a".repeat(65).as_str()] {
            assert!(!is_valid_agent_id(invalid), "{invalid} should be invalid");
        }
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
    fn global_config_uses_defaults() {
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
        assert_eq!(config.llm, None);
    }

    #[test]
    fn global_config_parses_explicit_values() {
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
hygiene_cron = "0 3 * * *"

[llm]
base_url = "https://api.example.com/v1"
api_key_env = "OPENAI_API_KEY"
model = "gpt-4.1-mini"
price_in_per_mtok = 0.4
price_out_per_mtok = 1.6
"#,
        );

        let config = load_global_config(&path).expect("valid config");

        assert_eq!(config.daemon.poll_interval_ms, 1000);
        assert_eq!(config.daemon.lease_secs, 30);
        assert_eq!(config.daemon.heartbeat_secs, 10);
        assert_eq!(config.daemon.max_concurrent_runs, 2);
        assert_eq!(config.daemon.log_format, "json");
        assert_eq!(config.daemon.hygiene_cron.as_deref(), Some("0 3 * * *"));
        let llm = config.llm.expect("llm present");
        assert_eq!(llm.base_url, "https://api.example.com/v1");
        assert_eq!(llm.api_key_env, "OPENAI_API_KEY");
        assert_eq!(llm.model, "gpt-4.1-mini");
        assert_eq!(llm.price_in_per_mtok, 0.4);
        assert_eq!(llm.price_out_per_mtok, 1.6);
    }

    #[test]
    fn global_config_parses_sources() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(
            &path,
            r#"
[[sources]]
id = "inbox"
cmd = "check-inbox"
every = "30s"

[[sources]]
id = "git"
cmd = "git-watch"
every = "5s"
enabled = false
"#,
        );

        let config = load_global_config(&path).expect("valid sources");
        assert_eq!(config.sources.len(), 2);
        assert_eq!(config.sources[0].id, "inbox");
        assert_eq!(config.sources[0].interval_secs().expect("interval"), 30);
        assert!(config.sources[0].enabled);
        assert_eq!(config.sources[1].id, "git");
        assert_eq!(config.sources[1].interval_secs().expect("interval"), 5);
        assert!(!config.sources[1].enabled);
    }

    #[test]
    fn global_config_rejects_invalid_sources() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");

        for source in [
            "id = \"\"\ncmd = \"check\"\nevery = \"10s\"",
            "id = \"bad id\"\ncmd = \"check\"\nevery = \"10s\"",
            "id = \"a/b\"\ncmd = \"check\"\nevery = \"10s\"",
            "id = \"inbox\"\ncmd = \"   \"\nevery = \"10s\"",
            "id = \"inbox\"\ncmd = \"check\"\nevery = \"2s\"",
            "id = \"inbox\"\ncmd = \"check\"\nevery = \"bad\"",
        ] {
            write(&path, format!("[[sources]]\n{source}\n"));
            assert!(
                matches!(load_global_config(&path), Err(CoreError::InvalidConfig(_))),
                "source '{source}' should be rejected"
            );
        }

        write(
            &path,
            "[[sources]]\nid = \"Inbox\"\ncmd = \"check\"\nevery = \"10s\"\n\n[[sources]]\nid = \"inbox\"\ncmd = \"check\"\nevery = \"10s\"\n",
        );
        assert!(matches!(
            load_global_config(&path),
            Err(CoreError::InvalidConfig(_))
        ));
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
    fn global_config_validates_llm_settings() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");

        let valid = "[llm]\nbase_url = \"https://api.example.com\"\napi_key_env = \"OPENAI_API_KEY\"\nmodel = \"gpt-4.1-mini\"\n";
        let invalid = [
            valid.replace("https://api.example.com", "ftp://example.com"),
            valid.replace("OPENAI_API_KEY", ""),
            valid.replace("OPENAI_API_KEY", "KAIRO_API_KEY"),
            valid.replace("gpt-4.1-mini", "   "),
            format!("{valid}price_in_per_mtok = -1.0\n"),
            format!("{valid}price_out_per_mtok = nan\n"),
        ];

        for config in invalid {
            write(&path, config);
            let result = load_global_config(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "config should be rejected: {}",
                fs::read_to_string(&path).unwrap_or_default()
            );
        }
    }

    #[test]
    fn invalid_global_config_reports_toml_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("config.toml");
        write(&path, "[daemon");

        let result = load_global_config(&path);

        assert!(matches!(result, Err(CoreError::TomlParse(_))));
    }

    const AGENT_TOML: &str = r#"
[agent]
id = "assistant"
workspace = "/tmp/kairo-workspace"
skills = ["/tmp/kairo-skills/core-always-on.md"]

[budget]
max_usd_per_day = 20.0
max_wakeups_chain = 5
"#;

    #[test]
    fn agent_config_parses_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(&path, AGENT_TOML);

        let config = load_agent(&path).expect("valid agent");

        assert_eq!(config.agent.id, "assistant");
        assert_eq!(config.agent.mode, AgentMode::Active);
        assert_eq!(
            config.agent.workspace,
            PathBuf::from("/tmp/kairo-workspace")
        );
        assert_eq!(
            config.agent.skills,
            vec![PathBuf::from("/tmp/kairo-skills/core-always-on.md")]
        );
        assert_eq!(config.session, SessionConfig::default());
        assert_eq!(config.session.delivery, SessionDelivery::Pull);
        assert_eq!(config.session.wake_cooldown_secs, 10);
        assert_eq!(config.session.lease_secs, 1_800);
        assert!(!config.session.require_attach);
        assert_eq!(config.session.coalesce_max_events, 10);
        assert!(config.session.steer_enabled);
        assert_eq!(config.session.steer_min_priority, 80);
        assert_eq!(config.budget.max_usd_per_day, 20.0);
        assert_eq!(config.budget.max_wakeups_chain, 5);
        assert_eq!(config.budget.cooldown_secs, 0);
        assert_eq!(config.triage, None);
        assert!(config.schedules.is_empty());
        assert_eq!(config.hooks, HooksConfig::default());
    }

    #[test]
    fn agent_config_parses_explicit_values() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            r#"
[agent]
id = "assistant"
mode = "paused"
workspace = "/tmp/kairo-workspace"
skills = []

[session]
delivery = "wake"
wake_cmd = "/usr/local/bin/wake"
wake_cooldown_secs = 5
lease_secs = 60
require_attach = true
coalesce_max_events = 25
steer_enabled = false
steer_min_priority = 90

[budget]
max_usd_per_day = 2.5
max_wakeups_chain = 4
cooldown_secs = 30

[triage]
enabled = true
model = "gpt-4.1-mini"
prefilter_cmd = "exit 0"

[[schedules]]
id = "pulse"
cron = "* * * * * *"
event_type = "proactive_check"
reason = "Periodic check"

[hooks]
on_escalation = "https://ops.example.com/escalation"
on_budget_exceeded = "https://ops.example.com/budget"
on_run_failed = "https://ops.example.com/failed"
on_digest_ready = "https://ops.example.com/digest"
"#,
        );

        let config = load_agent(&path).expect("valid agent");

        assert_eq!(config.agent.mode, AgentMode::Paused);
        assert_eq!(config.session.delivery, SessionDelivery::Wake);
        assert_eq!(
            config.session.wake_cmd.as_deref(),
            Some("/usr/local/bin/wake")
        );
        assert_eq!(config.session.wake_cooldown_secs, 5);
        assert_eq!(config.session.lease_secs, 60);
        assert!(config.session.require_attach);
        assert_eq!(config.session.coalesce_max_events, 25);
        assert!(!config.session.steer_enabled);
        assert_eq!(config.session.steer_min_priority, 90);
        assert_eq!(config.budget.max_usd_per_day, 2.5);
        assert_eq!(config.budget.max_wakeups_chain, 4);
        assert_eq!(config.budget.cooldown_secs, 30);
        let triage = config.triage.expect("triage present");
        assert!(triage.enabled);
        assert_eq!(triage.model.as_deref(), Some("gpt-4.1-mini"));
        assert_eq!(triage.prefilter_cmd.as_deref(), Some("exit 0"));
        assert_eq!(config.schedules.len(), 1);
        assert_eq!(config.schedules[0].id, "pulse");
        assert_eq!(
            config.hooks.on_escalation.as_deref(),
            Some("https://ops.example.com/escalation")
        );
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
    fn load_agent_rejects_invalid_workspaces() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for workspace in ["\"\"", "\"../escape\"", "\"workspaces/../escape\""] {
            write(
                &path,
                AGENT_TOML.replace(
                    "workspace = \"/tmp/kairo-workspace\"",
                    &format!("workspace = {workspace}"),
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "workspace {workspace} should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_rejects_wake_delivery_without_a_non_empty_wake_cmd() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for session_block in [
            "[session]\ndelivery = \"wake\"\n",
            "[session]\ndelivery = \"wake\"\nwake_cmd = \"   \"\n",
        ] {
            write(
                &path,
                AGENT_TOML.replace("[budget]", &format!("{session_block}\n[budget]")),
            );
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "wake session '{session_block}' should be rejected"
            );
        }
    }

    #[test]
    fn load_agent_rejects_session_leases_outside_the_allowed_range() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for lease in ["9", "86401"] {
            write(
                &path,
                AGENT_TOML.replace(
                    "[budget]",
                    &format!("[session]\nlease_secs = {lease}\n\n[budget]"),
                ),
            );
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "lease {lease} should be rejected"
            );
        }

        write(
            &path,
            AGENT_TOML.replace(
                "[budget]",
                &format!("[session]\nlease_secs = {MAX_SESSION_LEASE_SECS}\n\n[budget]"),
            ),
        );
        load_agent(&path).expect("maximum session lease is valid");
    }

    #[test]
    fn load_agent_rejects_invalid_coalesce_max_events() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for value in ["0", "51"] {
            write(
                &path,
                AGENT_TOML.replace(
                    "[budget]",
                    &format!("[session]\ncoalesce_max_events = {value}\n\n[budget]"),
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "coalesce_max_events {value} should be rejected"
            );
        }

        write(
            &path,
            AGENT_TOML.replace(
                "[budget]",
                &format!("[session]\ncoalesce_max_events = {MAX_COALESCE_EVENTS}\n\n[budget]"),
            ),
        );
        load_agent(&path).expect("maximum coalesce events is valid");
    }

    #[test]
    fn load_agent_rejects_invalid_daily_budget() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for value in ["-1.0", "nan", "inf"] {
            write(
                &path,
                AGENT_TOML.replace(
                    "max_usd_per_day = 20.0",
                    &format!("max_usd_per_day = {value}"),
                ),
            );
            let result = load_agent(&path);
            assert!(
                matches!(result, Err(CoreError::InvalidConfig(_))),
                "budget {value} should be rejected"
            );
        }
    }

    #[test]
    fn agent_config_accepts_a_timezone_and_defaults_to_local() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        write(&path, AGENT_TOML);
        let config = load_agent(&path).expect("default timezone");
        assert_eq!(config.agent.timezone, None);
        assert_eq!(
            config.effective_timezone().expect("local timezone"),
            ScheduleTimezone::Local
        );

        write(
            &path,
            AGENT_TOML.replace(
                "workspace = \"/tmp/kairo-workspace\"",
                "workspace = \"/tmp/kairo-workspace\"\ntimezone = \"-03:00\"",
            ),
        );
        let config = load_agent(&path).expect("fixed offset timezone");
        assert_eq!(
            config.effective_timezone().expect("offset timezone"),
            ScheduleTimezone::FixedOffsetSecs(-10_800)
        );

        for invalid in ["\"\"", "\"Mars/Olympus\"", "\"03:00\""] {
            write(
                &path,
                AGENT_TOML.replace(
                    "workspace = \"/tmp/kairo-workspace\"",
                    &format!("workspace = \"/tmp/kairo-workspace\"\ntimezone = {invalid}"),
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "timezone {invalid} should be rejected"
            );
        }
    }

    #[test]
    fn config_schedules_build_organic_specs() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            r#"
[agent]
id = "assistant"
workspace = "/tmp/kairo-workspace"
timezone = "-03:00"

[[schedules]]
id = "pulse"
event_type = "partner_checkin"
every = "2h..4h"
active_hours = "09:00-19:00"

[[schedules]]
id = "focus"
event_type = "proactive_check"
window = "09:00-11:30"
days = "mon-fri"

[[schedules]]
id = "cron"
event_type = "timer"
cron = "0 9 * * *"
"#,
        );

        let config = load_agent(&path).expect("valid organic schedules");
        let pulse = config.schedules[0]
            .to_spec(config.agent.timezone.as_deref())
            .expect("every spec");
        assert_eq!(
            pulse,
            ScheduleSpec::Every {
                min_secs: 7_200,
                max_secs: 14_400,
                active_hours: Some("09:00-19:00".to_string()),
                timezone: Some("-03:00".to_string()),
            }
        );

        let focus = config.schedules[1]
            .to_spec(config.agent.timezone.as_deref())
            .expect("window spec");
        assert_eq!(
            focus,
            ScheduleSpec::Window {
                start: "09:00".to_string(),
                end: "11:30".to_string(),
                days: Some("mon-fri".to_string()),
                timezone: Some("-03:00".to_string()),
            }
        );

        let cron = config.schedules[2]
            .to_spec(config.agent.timezone.as_deref())
            .expect("cron spec");
        assert_eq!(
            cron,
            ScheduleSpec::Cron {
                expr: "0 9 * * *".to_string(),
                timezone: Some("-03:00".to_string()),
            }
        );
    }

    #[test]
    fn config_schedules_require_exactly_one_rhythm_mode() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for rhythm in [
            "",
            "cron = \"* * * * *\"\nevery = \"5m\"",
            "every = \"5m\"\nwindow = \"09:00-10:00\"",
            "every = \"bad\"",
            "window = \"bad\"",
            "cron = \"not a cron\"",
            "every = \"5m\"\nactive_hours = \"bad\"",
            "window = \"09:00-10:00\"\ndays = \"funday\"",
            "window = \"09:00-10:00\"\nactive_hours = \"09:00-10:00\"",
            "cron = \"* * * * *\"\ndays = \"mon\"",
        ] {
            write(
                &path,
                format!(
                    "{AGENT_TOML}\n[[schedules]]\nid = \"pulse\"\nevent_type = \"timer\"\n{rhythm}\n"
                ),
            );
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "rhythm '{rhythm}' should be rejected"
            );
        }
    }

    #[test]
    fn agent_config_parses_watchers_and_defaults() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");
        write(
            &path,
            format!(
                "{AGENT_TOML}\n[[watchers]]\nid = \"lead-flow\"\ncmd = \"crm pipeline health --json\"\nevery = \"5m\"\nreason = \"health\"\n\n[[watchers]]\nid = \"inbox\"\ncmd = \"check-inbox\"\nevery = \"30m\"\nmode = \"non_empty\"\nevent_type = \"inbox_signal\"\nactive_hours = \"09:00-18:00\"\nemit_initial = true\n"
            ),
        );

        let config = load_agent(&path).expect("valid watchers");
        assert_eq!(config.watchers.len(), 2);
        assert_eq!(config.watchers[0].mode, WatcherMode::OnChange);
        assert_eq!(config.watchers[0].event_type, "watcher_triggered");
        assert!(!config.watchers[0].emit_initial);
        assert_eq!(config.watchers[1].mode, WatcherMode::NonEmpty);
        assert_eq!(config.watchers[1].event_type, "inbox_signal");
        assert_eq!(
            config.watchers[1].active_hours.as_deref(),
            Some("09:00-18:00")
        );
        assert!(config.watchers[1].emit_initial);
        assert!(config.watchers[1].enabled);
    }

    #[test]
    fn agent_rejects_invalid_watchers() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("agent.toml");

        for watcher in [
            "id = \"\"\ncmd = \"check\"\nevery = \"5m\"",
            "id = \"bad id\"\ncmd = \"check\"\nevery = \"5m\"",
            "id = \"w\"\ncmd = \"   \"\nevery = \"5m\"",
            "id = \"w\"\ncmd = \"check\"\nevery = \"bad\"",
            "id = \"w\"\ncmd = \"check\"\nevery = \"0m\"",
            "id = \"w\"\ncmd = \"check\"\nevery = \"1s\"",
            "id = \"w\"\ncmd = \"check\"\nevery = \"5m\"\nactive_hours = \"bad\"",
            "id = \"w\"\ncmd = \"check\"\nevery = \"5m\"\nevent_type = \"   \"",
        ] {
            write(&path, format!("{AGENT_TOML}\n[[watchers]]\n{watcher}\n"));
            assert!(
                matches!(load_agent(&path), Err(CoreError::InvalidConfig(_))),
                "watcher '{watcher}' should be rejected"
            );
        }

        write(
            &path,
            format!(
                "{AGENT_TOML}\n[[watchers]]\nid = \"Pulse\"\ncmd = \"check\"\nevery = \"5m\"\n\n[[watchers]]\nid = \"pulse\"\ncmd = \"check\"\nevery = \"5m\"\n"
            ),
        );
        assert!(matches!(
            load_agent(&path),
            Err(CoreError::InvalidConfig(_))
        ));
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

    #[test]
    fn invalid_agents_directory_propagates_load_error() {
        let dir = tempfile::tempdir().expect("tempdir");
        write(&dir.path().join("agents/broken/agent.toml"), "not toml");

        let result = load_all_agents(&dir.path().join("agents"));

        assert!(matches!(result, Err(CoreError::TomlParse(_))));
    }
}
