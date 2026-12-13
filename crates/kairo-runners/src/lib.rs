//! Kairo agent runners: CLI and HTTP execution plus usage parsers.

pub mod cli;
pub mod error;
pub mod http;
pub mod triage;
pub mod usage;

pub use cli::{execute_cli_runner, render_args, RunOutput, RunRequest};
pub use error::RunnerError;
pub use http::{execute_openai_compat, HttpRunOutput, HttpRunRequest};
pub use triage::{extract_json_body, parse_triage_decision, TriageDecision, TriageDecisionKind};
pub use usage::{parse_usage, UsageMetrics};
