use kairo_core::{MemoryKind, RunStatus, ThreadPriority, ThreadStatus};
use serde::{Deserialize, Serialize};

pub const MAX_IPC_LINE_BYTES: usize = 1024 * 1024;

pub const HOOK_TIMEOUT_SECS: u64 = 15;

pub const DEFAULT_WAIT_SECS: u64 = 60;

pub const MAX_WAIT_SECS: u64 = 3600;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum IpcRequest {
    Ping,
    MemQuery {
        run_token: String,
        query: String,
        entity_id: Option<String>,
        limit: usize,
    },
    MemPut {
        run_token: String,
        entity_id: Option<String>,
        kind: MemoryKind,
        content: String,
        ttl_secs: Option<u64>,
        confidence: Option<f64>,
    },
    ScheduleAdd {
        run_token: String,
        delay_secs: Option<u64>,
        cron_expr: Option<String>,
        spec_json: Option<String>,
        entity_id: Option<String>,
        event_type: String,
        reason: String,
        payload_json: Option<String>,
    },
    ScheduleCancel {
        run_token: String,
        schedule_id: String,
    },
    ScheduleList {
        run_token: String,
    },
    ClaimWork {
        agent_id: String,
        wait_secs: u64,
        previous_token: Option<String>,
    },
    RunHeartbeat {
        run_token: String,
    },
    RunFinish {
        run_token: String,
        status: RunStatus,
        summary: String,
    },
    ReloadAgents,
    Shutdown,
    AttachSession {
        agent_id: String,
        session_pid: Option<i64>,
        wake_cmd: Option<String>,
    },
    DetachSession {
        agent_id: String,
    },
    ThreadAdd {
        run_token: String,
        title: String,
        priority: ThreadPriority,
        entity_id: Option<String>,
        next_step: Option<String>,
        notes: Option<String>,
    },
    ThreadUpdate {
        run_token: String,
        thread_id: String,
        title: Option<String>,
        status: Option<ThreadStatus>,
        priority: Option<ThreadPriority>,
        entity_id: Option<String>,
        next_step: Option<String>,
        notes: Option<String>,
    },
    ThreadClose {
        run_token: String,
        thread_id: String,
    },
    ThreadList {
        run_token: String,
        status: Option<ThreadStatus>,
        limit: usize,
    },
    DrainInbox {
        run_token: String,
    },
    WatchList {
        run_token: String,
        only_enabled: bool,
    },
    SourceList {
        run_token: String,
        only_enabled: bool,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum IpcResponse {
    Ok { data: serde_json::Value },
    Err { code: String, message: String },
}

impl IpcResponse {
    pub fn ok(data: serde_json::Value) -> Self {
        Self::Ok { data }
    }

    pub fn err(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::Err {
            code: code.into(),
            message: message.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn request_tags_are_snake_case() {
        let json = serde_json::to_string(&IpcRequest::Ping).expect("serialize ping");
        assert_eq!(json, r#"{"op":"ping"}"#);

        let request = IpcRequest::ScheduleAdd {
            run_token: "rt_x".to_string(),
            delay_secs: None,
            cron_expr: None,
            spec_json: Some(r#"{"kind":"every","min_secs":60,"max_secs":120}"#.to_string()),
            entity_id: None,
            event_type: "partner_checkin".to_string(),
            reason: "test".to_string(),
            payload_json: None,
        };
        let json = serde_json::to_string(&request).expect("serialize schedule");
        assert!(json.contains(r#""op":"schedule_add""#));
        assert!(
            json.contains(r#""spec_json":"{\"kind\":\"every\",\"min_secs\":60,\"max_secs\":120}""#)
        );
    }

    #[test]
    fn thread_requests_serialize_as_snake_case() {
        let add = IpcRequest::ThreadAdd {
            run_token: "rt_x".to_string(),
            title: "Follow up".to_string(),
            priority: ThreadPriority::High,
            entity_id: Some("lead:1".to_string()),
            next_step: Some("Send proposal".to_string()),
            notes: None,
        };
        let json = serde_json::to_string(&add).expect("serialize thread add");
        assert!(json.contains(r#""op":"thread_add""#));
        assert!(json.contains(r#""priority":"high""#));

        let update = IpcRequest::ThreadUpdate {
            run_token: "rt_x".to_string(),
            thread_id: "thr_1".to_string(),
            title: None,
            status: Some(ThreadStatus::Waiting),
            priority: None,
            entity_id: None,
            next_step: Some("Review".to_string()),
            notes: None,
        };
        let json = serde_json::to_string(&update).expect("serialize thread update");
        assert!(json.contains(r#""op":"thread_update""#));
        assert!(json.contains(r#""status":"waiting""#));

        let close = IpcRequest::ThreadClose {
            run_token: "rt_x".to_string(),
            thread_id: "thr_1".to_string(),
        };
        assert!(serde_json::to_string(&close)
            .expect("serialize thread close")
            .contains(r#""op":"thread_close""#));

        let list = IpcRequest::ThreadList {
            run_token: "rt_x".to_string(),
            status: Some(ThreadStatus::Open),
            limit: 20,
        };
        let json = serde_json::to_string(&list).expect("serialize thread list");
        assert!(json.contains(r#""op":"thread_list""#));
        assert!(json.contains(r#""status":"open""#));
        assert!(json.contains(r#""limit":20"#));
    }

    #[test]
    fn drain_inbox_request_serializes_as_snake_case() {
        let request = IpcRequest::DrainInbox {
            run_token: "rt_x".to_string(),
        };
        let json = serde_json::to_string(&request).expect("serialize drain_inbox");
        assert_eq!(json, r#"{"op":"drain_inbox","run_token":"rt_x"}"#);
    }

    #[test]
    fn source_list_request_serializes_as_snake_case() {
        let list = IpcRequest::SourceList {
            run_token: "rt_x".to_string(),
            only_enabled: false,
        };
        let json = serde_json::to_string(&list).expect("serialize source list");
        assert!(json.contains(r#""op":"source_list""#));
        assert!(json.contains(r#""only_enabled":false"#));
    }

    #[test]
    fn watcher_requests_serialize_as_snake_case() {
        let list = IpcRequest::WatchList {
            run_token: "rt_x".to_string(),
            only_enabled: true,
        };
        let json = serde_json::to_string(&list).expect("serialize watch list");
        assert!(json.contains(r#""op":"watch_list""#));
        assert!(json.contains(r#""only_enabled":true"#));
    }

    #[test]
    fn response_helpers_use_status_tag() {
        let ok = serde_json::to_string(&IpcResponse::ok(serde_json::json!({"pong": true})))
            .expect("serialize ok");
        assert_eq!(ok, r#"{"status":"ok","data":{"pong":true}}"#);

        let err =
            serde_json::to_string(&IpcResponse::err("bad", "failed")).expect("serialize error");
        assert_eq!(err, r#"{"status":"err","code":"bad","message":"failed"}"#);
    }

    #[test]
    fn claim_work_request_serializes_as_snake_case() {
        let request = IpcRequest::ClaimWork {
            agent_id: "agent-a".to_string(),
            wait_secs: DEFAULT_WAIT_SECS,
            previous_token: Some("rt_previous".to_string()),
        };

        let json = serde_json::to_string(&request).expect("serialize claim_work");
        assert!(json.contains(r#""op":"claim_work""#));
        assert!(json.contains(r#""agent_id":"agent-a""#));
        assert!(json.contains(r#""wait_secs":60"#));
        assert!(json.contains(r#""previous_token":"rt_previous""#));
    }

    #[test]
    fn reload_and_shutdown_requests_serialize_as_snake_case() {
        assert_eq!(
            serde_json::to_string(&IpcRequest::ReloadAgents).expect("serialize reload"),
            r#"{"op":"reload_agents"}"#
        );
        assert_eq!(
            serde_json::to_string(&IpcRequest::Shutdown).expect("serialize shutdown"),
            r#"{"op":"shutdown"}"#
        );
    }

    #[test]
    fn attach_and_detach_session_requests_serialize_as_snake_case() {
        let attach = IpcRequest::AttachSession {
            agent_id: "agent-a".to_string(),
            session_pid: Some(4242),
            wake_cmd: Some("wake".to_string()),
        };
        let json = serde_json::to_string(&attach).expect("serialize attach");
        assert!(json.contains(r#""op":"attach_session""#));
        assert!(json.contains(r#""agent_id":"agent-a""#));
        assert!(json.contains(r#""session_pid":4242"#));
        assert!(json.contains(r#""wake_cmd":"wake""#));

        let detach = IpcRequest::DetachSession {
            agent_id: "agent-a".to_string(),
        };
        let json = serde_json::to_string(&detach).expect("serialize detach");
        assert!(json.contains(r#""op":"detach_session""#));
        assert!(json.contains(r#""agent_id":"agent-a""#));
    }

    #[test]
    fn run_heartbeat_request_serializes_as_snake_case() {
        let request = IpcRequest::RunHeartbeat {
            run_token: "rt_x".to_string(),
        };

        let json = serde_json::to_string(&request).expect("serialize run_heartbeat");
        assert_eq!(json, r#"{"op":"run_heartbeat","run_token":"rt_x"}"#);
    }
}
