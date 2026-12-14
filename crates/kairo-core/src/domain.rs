use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::error::CoreError;

macro_rules! string_enum {
    ($(#[$meta:meta])* $name:ident { $( $(#[$variant_meta:meta])* $variant:ident => $text:literal ),+ $(,)? }) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(rename_all = "snake_case")]
        pub enum $name {
            $( $(#[$variant_meta])* $variant ),+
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
    #[derive(Default)]
    AgentMode {
        #[default]
        Active => "active",
        Paused => "paused",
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
    #[derive(Default)]
    ThreadStatus {
        #[default]
        Open => "open",
        Waiting => "waiting",
        Blocked => "blocked",
        Done => "done",
    }
}

string_enum! {
    #[derive(Default)]
    ThreadPriority {
        Low => "low",
        #[default]
        Normal => "normal",
        High => "high",
    }
}

string_enum! {
    #[derive(Default)]
    WatcherMode {
        #[default]
        OnChange => "on_change",
        NonEmpty => "non_empty",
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
    #[serde(default)]
    pub spec_json: Option<String>,
    pub next_run_at: i64,
    pub event_type: String,
    pub payload_json: String,
    pub wakeup_depth: i64,
    pub enabled: bool,
    pub created_by_run: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ThreadRecord {
    pub id: String,
    pub agent_id: String,
    pub title: String,
    pub status: ThreadStatus,
    pub priority: ThreadPriority,
    pub entity_id: Option<String>,
    pub next_step: Option<String>,
    pub notes: Option<String>,
    pub created_at: i64,
    pub updated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WatcherRecord {
    pub id: String,
    pub agent_id: String,
    pub cmd: String,
    pub interval_secs: u64,
    pub mode: WatcherMode,
    pub event_type: String,
    pub entity_id: Option<String>,
    pub reason: Option<String>,
    pub active_hours: Option<String>,
    pub emit_initial: bool,
    pub last_hash: Option<String>,
    pub last_excerpt: Option<String>,
    pub last_checked_at: Option<i64>,
    pub next_check_at: i64,
    pub enabled: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SourceRecord {
    pub id: String,
    pub cmd: String,
    pub interval_secs: u64,
    pub cursor: Option<String>,
    pub last_checked_at: Option<i64>,
    pub next_check_at: i64,
    pub enabled: bool,
}

pub fn now_epoch_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enums_round_trip_from_str_and_display() {
        assert_eq!(AgentMode::Active.as_str(), "active");
        assert_eq!(AgentMode::Paused.to_string(), "paused");
        assert_eq!(
            "active".parse::<AgentMode>().expect("agent mode"),
            AgentMode::Active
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
            "waiting".parse::<ThreadStatus>().expect("thread status"),
            ThreadStatus::Waiting
        );
        assert_eq!(
            "high".parse::<ThreadPriority>().expect("thread priority"),
            ThreadPriority::High
        );
        assert_eq!(
            "non_empty".parse::<WatcherMode>().expect("watcher mode"),
            WatcherMode::NonEmpty
        );
    }

    #[test]
    fn agent_mode_defaults_to_active() {
        assert_eq!(AgentMode::default(), AgentMode::Active);
    }

    #[test]
    fn new_enums_have_expected_defaults() {
        assert_eq!(ThreadStatus::default(), ThreadStatus::Open);
        assert_eq!(ThreadPriority::default(), ThreadPriority::Normal);
        assert_eq!(WatcherMode::default(), WatcherMode::OnChange);
    }

    #[test]
    fn enum_parsing_rejects_unknown_values() {
        let err = "supervised".parse::<AgentMode>();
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
        let json = serde_json::to_string(&AgentMode::Paused);
        assert_eq!(json.ok().as_deref(), Some("\"paused\""));

        let mode: AgentMode = serde_json::from_str("\"active\"").expect("valid enum");
        assert_eq!(mode, AgentMode::Active);
    }

    #[test]
    fn now_epoch_ms_is_a_plausible_unix_timestamp() {
        let now = now_epoch_ms();

        assert!(now > 1_704_067_200_000);
    }
}
