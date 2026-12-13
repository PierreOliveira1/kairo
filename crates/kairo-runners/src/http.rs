//! HTTP runner compatible with the OpenAI `chat/completions` API.
//!
//! No error carries the final URL or the API key: network failures go through
//! `without_url()` and non-2xx responses expose only the status code.

use std::time::{Duration, Instant};

use serde_json::{json, Value};

use crate::error::RunnerError;
use crate::usage::UsageMetrics;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HttpRunRequest {
    pub system_prompt: String,
    pub user_prompt: String,
    pub model_override: Option<String>,
    pub json_mode: bool,
    pub timeout_secs: u64,
    pub max_tokens: Option<u32>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct HttpRunOutput {
    pub content: String,
    pub usage: UsageMetrics,
    pub duration_ms: u64,
}

pub async fn execute_openai_compat(
    base_url: &str,
    api_key: &str,
    default_model: &str,
    price_in_per_mtok: f64,
    price_out_per_mtok: f64,
    req: &HttpRunRequest,
) -> Result<HttpRunOutput, RunnerError> {
    let url = format!("{}/chat/completions", base_url.trim_end_matches('/'));

    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(req.timeout_secs.max(1)))
        .build()
        .map_err(|error| RunnerError::HttpError(error.without_url().to_string()))?;

    let model = req.model_override.as_deref().unwrap_or(default_model);
    let mut body = json!({
        "model": model,
        "messages": [
            {"role": "system", "content": &req.system_prompt},
            {"role": "user", "content": &req.user_prompt},
        ],
    });

    if req.json_mode {
        body["response_format"] = json!({"type": "json_object"});
    }
    if let Some(max_tokens) = req.max_tokens {
        body["max_tokens"] = json!(max_tokens);
    }

    let started = Instant::now();
    let response = client
        .post(&url)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {api_key}"))
        .json(&body)
        .send()
        .await
        .map_err(|error| RunnerError::HttpError(error.without_url().to_string()))?;

    let status = response.status();
    if !status.is_success() {
        return Err(RunnerError::HttpError(format!(
            "HTTP status {}",
            status.as_u16()
        )));
    }

    let raw = response
        .text()
        .await
        .map_err(|error| RunnerError::HttpError(error.without_url().to_string()))?;
    let value: Value = serde_json::from_str(&raw)
        .map_err(|_| RunnerError::ParseError("runner response is not valid JSON".to_string()))?;

    let content = value
        .get("choices")
        .and_then(Value::as_array)
        .and_then(|choices| choices.first())
        .and_then(|choice| choice.get("message"))
        .and_then(|message| message.get("content"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            RunnerError::ParseError("missing choices[0].message.content field".to_string())
        })?
        .to_string();

    let usage = value.get("usage");
    let tokens_in = token_count(usage.and_then(|usage| usage.get("prompt_tokens")));
    let tokens_cached = token_count(
        usage
            .and_then(|usage| usage.get("prompt_tokens_details"))
            .and_then(|details| details.get("cached_tokens")),
    );
    let tokens_out = token_count(usage.and_then(|usage| usage.get("completion_tokens")));
    let cost_usd = compute_cost(tokens_in, tokens_out, price_in_per_mtok, price_out_per_mtok);

    Ok(HttpRunOutput {
        content,
        usage: UsageMetrics {
            tokens_in,
            tokens_cached,
            tokens_out,
            cost_usd,
        },
        duration_ms: elapsed_ms(started),
    })
}

fn token_count(value: Option<&Value>) -> i64 {
    let Some(value) = value else {
        return 0;
    };

    let parsed = value.as_i64().or_else(|| {
        value
            .as_f64()
            .filter(|number| number.is_finite())
            .map(|number| number as i64)
    });

    parsed.filter(|number| *number >= 0).unwrap_or(0)
}

fn compute_cost(tokens_in: i64, tokens_out: i64, price_in: f64, price_out: f64) -> f64 {
    let cost = ((tokens_in.max(0) as f64) * price_in.max(0.0)
        + (tokens_out.max(0) as f64) * price_out.max(0.0))
        / 1_000_000.0;

    if cost.is_finite() {
        cost.max(0.0)
    } else {
        f64::MAX
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use tokio::sync::oneshot;

    const API_KEY: &str = "test-key-42";
    const MODEL: &str = "cheap";

    fn request() -> HttpRunRequest {
        HttpRunRequest {
            system_prompt: "be brief".to_string(),
            user_prompt: "triage".to_string(),
            model_override: None,
            json_mode: true,
            timeout_secs: 5,
            max_tokens: Some(64),
        }
    }

    fn completion_body(content: &str) -> String {
        json!({
            "choices": [{"message": {"role": "assistant", "content": content}}],
            "usage": {
                "prompt_tokens": 100,
                "prompt_tokens_details": {"cached_tokens": 20},
                "completion_tokens": 10,
            },
        })
        .to_string()
    }

    async fn execute_against(
        status: &'static str,
        body: String,
    ) -> (Result<HttpRunOutput, RunnerError>, String) {
        let address = start_mock_server(status, body).await;
        let result = execute_openai_compat(
            &format!("http://{address}"),
            API_KEY,
            MODEL,
            2.0,
            8.0,
            &request(),
        )
        .await;
        (result, address)
    }

    async fn start_mock_server(status: &'static str, body: String) -> String {
        let (address, _request) = start_mock_server_capturing(status, body).await;
        address
    }

    async fn start_mock_server_capturing(
        status: &'static str,
        body: String,
    ) -> (String, oneshot::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("mock server bind");
        let address = listener.local_addr().expect("local address");
        let (request_tx, request_rx) = oneshot::channel();

        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept connection");
            let mut buffer = Vec::new();
            let mut chunk = [0u8; 4096];

            let header_end = loop {
                let read = stream.read(&mut chunk).await.expect("read request");
                if read == 0 {
                    return;
                }
                buffer.extend_from_slice(&chunk[..read]);
                if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                    break position + 4;
                }
            };

            let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    if name.eq_ignore_ascii_case("content-length") {
                        value.trim().parse::<usize>().ok()
                    } else {
                        None
                    }
                })
                .unwrap_or(0);

            while buffer.len() < header_end + content_length {
                let read = stream.read(&mut chunk).await.expect("read body");
                if read == 0 {
                    break;
                }
                buffer.extend_from_slice(&chunk[..read]);
            }

            let request = String::from_utf8_lossy(&buffer).to_string();
            let _ = request_tx.send(request);

            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            stream
                .write_all(response.as_bytes())
                .await
                .expect("respond to request");
        });

        (format!("{address}"), request_rx)
    }

    #[tokio::test]
    async fn sends_auth_model_json_mode_and_parses_usage_and_cost() {
        let content = r#"{"decision":"ignore","reason":"noise"}"#;
        let (server, captured) =
            start_mock_server_capturing("200 OK", completion_body(content)).await;

        let mut req = request();
        req.model_override = Some("specific-model".to_string());

        let output =
            execute_openai_compat(&format!("http://{server}/"), API_KEY, MODEL, 2.0, 8.0, &req)
                .await
                .expect("execute HTTP runner");

        assert_eq!(output.content, content);
        assert_eq!(
            output.usage,
            UsageMetrics {
                tokens_in: 100,
                tokens_cached: 20,
                tokens_out: 10,
                cost_usd: (100.0 * 2.0 + 10.0 * 8.0) / 1_000_000.0,
            }
        );

        let raw_request = captured.await.expect("captured request");
        let lower = raw_request.to_ascii_lowercase();
        assert!(
            raw_request.starts_with("POST /chat/completions "),
            "request: {raw_request}"
        );
        assert!(lower.contains("authorization: bearer test-key-42"));
        assert!(raw_request.contains(r#""model":"specific-model""#));
        assert!(raw_request.contains(r#""response_format":{"type":"json_object"}"#));
        assert!(raw_request.contains(r#""max_tokens":64"#));
    }

    #[tokio::test]
    async fn parses_all_triage_decisions_from_openai_compatible_responses() {
        for (content, expected) in [
            (
                r#"{"decision":"ignore","reason":"no action"}"#,
                crate::triage::TriageDecisionKind::Ignore,
            ),
            (
                r#"{"decision":"defer","defer_minutes":30}"#,
                crate::triage::TriageDecisionKind::Defer,
            ),
            (
                r#"{"decision":"execute_fast","runner":"cheap"}"#,
                crate::triage::TriageDecisionKind::ExecuteFast,
            ),
            (
                r#"{"decision":"escalate","runner":"claude","reason":"complex"}"#,
                crate::triage::TriageDecisionKind::Escalate,
            ),
        ] {
            let (result, _address) = execute_against("200 OK", completion_body(content)).await;
            let output = result.expect("valid response");

            let decision =
                crate::triage::parse_triage_decision(&output.content).expect("triage decision");
            assert_eq!(decision.decision, expected);
        }
    }

    #[tokio::test]
    async fn non_2xx_status_does_not_leak_the_key_or_the_url() {
        let (result, address) = execute_against(
            "500 Internal Server Error",
            json!({"error": "boom"}).to_string(),
        )
        .await;

        let error = result.expect_err("status 500 should fail");
        assert!(matches!(error, RunnerError::HttpError(_)));
        let message = error.to_string();
        assert!(message.contains("HTTP status 500"), "message: {message}");
        assert!(
            !message.contains(API_KEY),
            "message leaked the key: {message}"
        );
        assert!(
            !message.contains(&address),
            "message leaked the URL: {message}"
        );
        assert!(!message.contains("127.0.0.1"), "message: {message}");
    }

    #[tokio::test]
    async fn network_failure_does_not_leak_the_url() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("reserve port");
        let address = listener.local_addr().expect("address");
        drop(listener);

        let error = execute_openai_compat(
            &format!("http://{address}"),
            API_KEY,
            MODEL,
            0.0,
            0.0,
            &request(),
        )
        .await
        .expect_err("connection refused should fail");

        assert!(matches!(error, RunnerError::HttpError(_)));
        let message = error.to_string();
        assert!(
            !message.contains(API_KEY),
            "message leaked the key: {message}"
        );
        assert!(
            !message.contains(&address.to_string()),
            "message: {message}"
        );
        assert!(!message.contains("127.0.0.1"), "message: {message}");
    }

    #[tokio::test]
    async fn invalid_json_response_is_a_parse_error() {
        let (result, _address) = execute_against("200 OK", "not json".to_string()).await;

        assert!(matches!(result, Err(RunnerError::ParseError(_))));
    }

    #[tokio::test]
    async fn missing_content_is_a_parse_error() {
        let (result, _address) =
            execute_against("200 OK", json!({"choices": [{"message": {}}]}).to_string()).await;

        assert!(matches!(result, Err(RunnerError::ParseError(_))));
    }

    #[test]
    fn negative_or_malformed_usage_and_prices_are_clamped() {
        assert_eq!(compute_cost(100, 10, 2.0, 8.0), 0.000_28);
        assert_eq!(compute_cost(-100, -10, 2.0, 8.0), 0.0);
        assert_eq!(compute_cost(100, 10, -2.0, -8.0), 0.0);
        assert_eq!(compute_cost(100, 10, f64::NAN, 0.0), 0.0);
        assert_eq!(compute_cost(100, 10, f64::INFINITY, 0.0), f64::MAX);

        assert_eq!(token_count(Some(&json!(-5))), 0);
        assert_eq!(token_count(Some(&json!(7.9))), 7);
        assert_eq!(token_count(None), 0);
    }
}
