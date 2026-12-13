//! Domain types shared across Kairo crates.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

macro_rules! string_enum {
    ($(#[$meta:meta])* $name:ident { $($variant:ident => $text:literal),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $($variant),+
        }

        impl $name {
            pub fn as_str(&self) -> &'static str {
                match self {
                    $(Self::$variant => $text),+
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl FromStr for $name {
            type Err = CoreError;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                match value {
                    $($text => Ok(Self::$variant),)+
                    other => Err(CoreError::InvalidEnum {
                        kind: stringify!($name),
                        value: other.to_string(),
                    }),
                }
            }
        }
    };
}

string_enum! {
    AgentMode {
        Paused => "paused",
        Observe => "observe",
        Draft => "draft",
        Supervised => "supervised",
        Autonomous => "autonomous",
    }
}

string_enum! {
    EventStatus {
        Pending => "pending",
        Processing => "processing",
        Done => "done",
        Ignored => "ignored",
        Failed => "failed",
    }
}

string_enum! {
    RunStage {
        Triage => "triage",
        Execute => "execute",
        Hygiene => "hygiene",
    }
}

string_enum! {
    RunStatus {
        Running => "running",
        Done => "done",
        Waiting => "waiting",
        Escalated => "escalated",
        Failed => "failed",
        Timeout => "timeout",
    }
}

string_enum! {
    MemoryKind {
        Fact => "fact",
        Preference => "preference",
        Decision => "decision",
        Lesson => "lesson",
    }
}

string_enum! {
    RiskLevel {
        Low => "low",
        Medium => "medium",
        High => "high",
    }
}

string_enum! {
    ApprovalStatus {
        Pending => "pending",
        Approved => "approved",
        Rejected => "rejected",
        Expired => "expired",
        Executed => "executed",
    }
}

string_enum! {
    PolicyEffect {
        Allow => "allow",
        Ask => "ask",
        Deny => "deny",
    }
}

string_enum! {
    ToolDecision {
        Allow => "allow",
        Ask => "ask",
        Deny => "deny",
        RateLimited => "rate_limited",
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EventRecord {
    pub id: String,
    pub agent_id: String,
    pub event_type: String,
    pub entity_id: Option<String>,
    pub dedup_key: Option<String>,
    pub payload_json: String,
    pub priority: i64,
    pub status: EventStatus,
    pub wakeup_depth: i64,
    pub available_at: i64,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewEvent {
    pub agent_id: String,
    pub event_type: String,
    pub entity_id: Option<String>,
    pub dedup_key: Option<String>,
    pub payload_json: String,
    pub priority: i64,
    pub wakeup_depth: i64,
    pub available_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunRecord {
    pub id: String,
    pub agent_id: String,
    pub event_id: Option<String>,
    pub entity_id: Option<String>,
    pub runner_name: String,
    pub stage: RunStage,
    pub status: RunStatus,
    pub tokens_in: i64,
    pub tokens_cached: i64,
    pub tokens_out: i64,
    pub cost_usd: f64,
    pub summary: Option<String>,
    pub error_text: Option<String>,
    pub started_at: i64,
    pub finished_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RunCompletion {
    pub status: RunStatus,
    pub event_status: EventStatus,
    pub tokens_in: i64,
    pub tokens_cached: i64,
    pub tokens_out: i64,
    pub cost_usd: f64,
    pub summary: Option<String>,
    pub error_text: Option<String>,
    pub finished_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EntityLock {
    pub lock_key: String,
    pub holder_run_id: String,
    pub leased_until: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MemoryRecord {
    pub id: String,
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub kind: MemoryKind,
    pub content: String,
    pub confidence: f64,
    pub source_run_id: Option<String>,
    pub expires_at: Option<i64>,
    pub archived: bool,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ScheduleRecord {
    pub id: String,
    pub agent_id: String,
    pub entity_id: Option<String>,
    pub cron_expr: Option<String>,
    pub next_run_at: i64,
    pub event_type: String,
    pub payload_json: String,
    pub wakeup_depth: i64,
    pub enabled: bool,
    pub created_by_run: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ApprovalRecord {
    pub id: String,
    pub agent_id: String,
    pub run_id: Option<String>,
    pub tool_name: String,
    pub argv_json: String,
    pub payload_hash: String,
    pub summary: String,
    pub risk_level: RiskLevel,
    pub status: ApprovalStatus,
    pub result_json: Option<String>,
    pub expires_at: Option<i64>,
    pub created_at: i64,
    pub decided_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ToolAuditRecord {
    pub id: String,
    pub agent_id: String,
    pub run_id: Option<String>,
    pub tool_name: String,
    pub argv_json: String,
    pub decision: ToolDecision,
    pub exit_code: Option<i32>,
    pub duration_ms: i64,
    pub created_at: i64,
}

pub fn now_epoch_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enums_round_trip_from_str_and_display() {
        assert_eq!(AgentMode::Paused.as_str(), "paused");
        assert_eq!(AgentMode::Supervised.to_string(), "supervised");
        assert_eq!(
            "autonomous".parse::<AgentMode>().expect("agent mode"),
            AgentMode::Autonomous
        );
        assert_eq!(EventStatus::Processing.as_str(), "processing");
        assert_eq!(
            "ignored".parse::<EventStatus>().expect("event status"),
            EventStatus::Ignored
        );
        assert_eq!(
            "timeout".parse::<RunStatus>().expect("run status"),
            RunStatus::Timeout
        );
        assert_eq!(
            "hygiene".parse::<RunStage>().expect("run stage"),
            RunStage::Hygiene
        );
        assert_eq!(
            "lesson".parse::<MemoryKind>().expect("memory kind"),
            MemoryKind::Lesson
        );
        assert_eq!(
            "medium".parse::<RiskLevel>().expect("risk level"),
            RiskLevel::Medium
        );
        assert_eq!(
            "executed".parse::<ApprovalStatus>().expect("approval"),
            ApprovalStatus::Executed
        );
        assert_eq!(
            "deny".parse::<PolicyEffect>().expect("policy effect"),
            PolicyEffect::Deny
        );
        assert_eq!(
            "rate_limited"
                .parse::<ToolDecision>()
                .expect("tool decision"),
            ToolDecision::RateLimited
        );
    }

    #[test]
    fn enum_parsing_rejects_unknown_values() {
        let err = "always_on".parse::<AgentMode>();
        assert!(matches!(
            err,
            Err(CoreError::InvalidEnum {
                kind: "AgentMode",
                ..
            })
        ));

        let err = "running ".parse::<RunStatus>();
        assert!(matches!(
            err,
            Err(CoreError::InvalidEnum {
                kind: "RunStatus",
                ..
            })
        ));
    }

    #[test]
    fn enums_serialize_as_snake_case() {
        let json = serde_json::to_string(&ToolDecision::RateLimited);
        assert_eq!(json.ok().as_deref(), Some("\"rate_limited\""));

        let mode: AgentMode = serde_json::from_str("\"supervised\"").expect("valid enum");
        assert_eq!(mode, AgentMode::Supervised);
    }

    #[test]
    fn now_epoch_ms_is_a_plausible_unix_timestamp() {
        let now = now_epoch_ms();
        // 2024-01-01 in milliseconds; ensures the clock has not reset to 1970.
        assert!(now > 1_704_067_200_000);
    }
}
