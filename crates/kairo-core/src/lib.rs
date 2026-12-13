//! Kairo foundation: domain, identifiers, paths, and configuration.

pub mod config;
pub mod domain;
pub mod error;
pub mod ids;
pub mod policy;
pub mod time;

pub use config::{
    load_agent, load_all_agents, load_global_config, load_runners_config, AgentConfig,
    AgentIdentityConfig, AgentRunnerConfig, AgentScheduleConfig, BudgetConfig, DaemonConfig,
    GlobalConfig, HooksConfig, KairoPaths, PolicyRule, RunnerSpec, RunnersConfig, SessionConfig,
    SessionDelivery, ToolConfig, TriageConfig, UsageParserKind,
};
pub use domain::{
    now_epoch_ms, AgentMode, ApprovalRecord, ApprovalStatus, EntityLock, EventRecord, EventStatus,
    MemoryKind, MemoryRecord, NewEvent, PolicyEffect, RiskLevel, RunCompletion, RunRecord,
    RunStage, RunStatus, ScheduleRecord, ToolAuditRecord, ToolDecision,
};
pub use error::CoreError;
pub use ids::{
    new_approval_id, new_audit_id, new_event_id, new_memory_id, new_run_id, new_run_token,
    new_schedule_id,
};
pub use policy::{
    compute_approval_hash, evaluate_policy, is_generic_interpreter, match_policy_cmd,
    parse_rate_limit, PolicyOutcome, RateLimitSpec,
};
pub use time::{next_cron_epoch_ms, parse_duration_secs, utc_start_of_day_ms};
