//! Kairo foundation: domain, identifiers, paths, and configuration.

pub mod config;
pub mod domain;
pub mod error;
pub mod ids;
pub mod time;

pub use config::{
    is_valid_agent_id, load_agent, load_all_agents, load_global_config, AgentConfig,
    AgentIdentityConfig, AgentScheduleConfig, BudgetConfig, DaemonConfig, GlobalConfig,
    HooksConfig, KairoPaths, LlmConfig, SessionConfig, SessionDelivery, TriageConfig,
    MAX_SESSION_LEASE_SECS,
};
pub use domain::{
    now_epoch_ms, AgentMode, EntityLock, EventRecord, EventStatus, MemoryKind, MemoryRecord,
    NewEvent, RunCompletion, RunRecord, RunStage, RunStatus, ScheduleRecord,
};
pub use error::CoreError;
pub use ids::{new_event_id, new_memory_id, new_run_id, new_run_token, new_schedule_id};
pub use time::{next_cron_epoch_ms, parse_duration_secs, utc_start_of_day_ms};
