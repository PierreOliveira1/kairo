//! Parsers for runner output usage (tokens and cost).

use kairo_core::UsageParserKind;
use serde_json::Value;

#[derive(Debug, Clone, Default, PartialEq)]
pub struct UsageMetrics {
    pub tokens_in: i64,
    pub tokens_cached: i64,
    pub tokens_out: i64,
    pub cost_usd: f64,
}

/// Extracts usage metrics from stdout according to the runner format.
///
/// Malformed lines are ignored: parsing never fails and returns
/// [`UsageMetrics::default`] in the worst case.
pub fn parse_usage(kind: UsageParserKind, stdout: &str) -> UsageMetrics {
    match kind {
        UsageParserKind::ClaudeStreamJson => parse_claude_stream_json(stdout),
        UsageParserKind::OpencodeJson => parse_opencode_json(stdout),
        UsageParserKind::Plain => UsageMetrics::default(),
    }
}

fn parse_claude_stream_json(stdout: &str) -> UsageMetrics {
    let values = json_lines(stdout);

    if let Some(result) = values
        .iter()
        .find(|value| value.get("type").and_then(Value::as_str) == Some("result"))
    {
        let usage = result.get("usage");
        return UsageMetrics {
            tokens_in: value_i64(usage.and_then(|usage| usage.get("input_tokens"))),
            tokens_cached: value_i64(usage.and_then(|usage| usage.get("cache_read_input_tokens"))),
            tokens_out: value_i64(usage.and_then(|usage| usage.get("output_tokens"))),
            cost_usd: value_f64(
                result
                    .get("total_cost_usd")
                    .or_else(|| result.get("cost_usd")),
            ),
        };
    }

    let mut metrics = UsageMetrics::default();
    for value in &values {
        if value.get("type").and_then(Value::as_str) != Some("assistant") {
            continue;
        }
        if let Some(usage) = value.get("usage") {
            metrics.tokens_in = metrics
                .tokens_in
                .saturating_add(value_i64(usage.get("input_tokens")));
            metrics.tokens_cached = metrics
                .tokens_cached
                .saturating_add(value_i64(usage.get("cache_read_input_tokens")));
            metrics.tokens_out = metrics
                .tokens_out
                .saturating_add(value_i64(usage.get("output_tokens")));
        }
    }
    metrics
}

fn parse_opencode_json(stdout: &str) -> UsageMetrics {
    let mut metrics = UsageMetrics::default();

    for line in stdout.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(value) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if value.get("type").and_then(Value::as_str) != Some("step_finish") {
            continue;
        }
        let Some(part) = value.get("part") else {
            continue;
        };
        let tokens = part.get("tokens");

        metrics.tokens_in = metrics
            .tokens_in
            .saturating_add(value_i64(tokens.and_then(|tokens| tokens.get("input"))));
        metrics.tokens_cached = metrics.tokens_cached.saturating_add(value_i64(
            tokens
                .and_then(|tokens| tokens.get("cache").and_then(|cache| cache.get("read")))
                .or_else(|| tokens.and_then(|tokens| tokens.get("cache_read"))),
        ));
        metrics.tokens_out = metrics
            .tokens_out
            .saturating_add(value_i64(tokens.and_then(|tokens| tokens.get("output"))));
        metrics.cost_usd = add_cost(
            metrics.cost_usd,
            value_f64(
                part.get("cost")
                    .or_else(|| part.get("cost_usd"))
                    .or_else(|| value.get("cost_usd")),
            ),
        );
    }

    metrics
}

fn add_cost(total: f64, delta: f64) -> f64 {
    let sum = total + delta;
    if sum.is_finite() {
        sum
    } else {
        f64::MAX
    }
}

fn json_lines(stdout: &str) -> Vec<Value> {
    stdout
        .lines()
        .filter_map(|line| {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                None
            } else {
                serde_json::from_str(trimmed).ok()
            }
        })
        .collect()
}

fn value_i64(value: Option<&Value>) -> i64 {
    value
        .and_then(|value| {
            if let Some(number) = value.as_i64() {
                (number >= 0).then_some(number)
            } else {
                value
                    .as_f64()
                    .filter(|number| number.is_finite() && *number >= 0.0)
                    .map(|number| number as i64)
            }
        })
        .unwrap_or(0)
}

fn value_f64(value: Option<&Value>) -> f64 {
    value
        .and_then(Value::as_f64)
        .filter(|number| number.is_finite() && *number >= 0.0)
        .unwrap_or(0.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn claude_prioritizes_the_result_line() {
        let stdout = r#"
{"type":"system","subtype":"init"}
not-json -- ignore
{"type":"assistant","usage":{"input_tokens":5,"cache_read_input_tokens":1,"output_tokens":2}}
{"type":"result","usage":{"input_tokens":100,"cache_read_input_tokens":20,"output_tokens":50},"total_cost_usd":0.123}
"#;

        assert_eq!(
            parse_usage(UsageParserKind::ClaudeStreamJson, stdout),
            UsageMetrics {
                tokens_in: 100,
                tokens_cached: 20,
                tokens_out: 50,
                cost_usd: 0.123,
            }
        );
    }

    #[test]
    fn claude_fallback_sums_only_assistant_usage() {
        let stdout = r#"
{"type":"assistant","usage":{"input_tokens":10,"cache_read_input_tokens":2,"output_tokens":3}}
{"type":"system","usage":{"input_tokens":9999,"cache_read_input_tokens":9999,"output_tokens":9999}}
garbage
{"type":"assistant","usage":{"input_tokens":5,"cache_read_input_tokens":1,"output_tokens":7}}
"#;

        assert_eq!(
            parse_usage(UsageParserKind::ClaudeStreamJson, stdout),
            UsageMetrics {
                tokens_in: 15,
                tokens_cached: 3,
                tokens_out: 10,
                cost_usd: 0.0,
            }
        );
    }

    #[test]
    fn claude_accepts_cost_usd_alias_and_ignores_garbage() {
        let stdout = "{\"type\":\"result\",\"usage\":{\"input_tokens\":1},\"cost_usd\":0.5}\n???\n";

        assert_eq!(
            parse_usage(UsageParserKind::ClaudeStreamJson, stdout),
            UsageMetrics {
                tokens_in: 1,
                tokens_cached: 0,
                tokens_out: 0,
                cost_usd: 0.5,
            }
        );
    }

    #[test]
    fn opencode_sums_step_finish_lines_and_ignores_model_noise() {
        let stdout = r#"
{"tokens":{"input":9999,"cache_read":9999,"output":9999}}
{"type":"text","part":{"text":"model output"}}
not-json
{"type":"step_finish","part":{"tokens":{"input":100,"output":20,"cache":{"read":5}},"cost":0.01}}
{"type":"step_finish","part":{"tokens":{"input":50,"output":10,"cache_read":2},"cost_usd":0.005}}
"#;

        assert_eq!(
            parse_usage(UsageParserKind::OpencodeJson, stdout),
            UsageMetrics {
                tokens_in: 150,
                tokens_cached: 7,
                tokens_out: 30,
                cost_usd: 0.015,
            }
        );
    }

    #[test]
    fn opencode_ignores_json_without_step_finish() {
        let stdout = r#"
{"tokens":{"input":11,"cache_read":4,"output":22},"cost_usd":0.05}
{"type":"message","part":{"tokens":{"input":7}}}
"#;

        assert_eq!(
            parse_usage(UsageParserKind::OpencodeJson, stdout),
            UsageMetrics::default()
        );
    }

    #[test]
    fn negative_usage_is_discarded() {
        let claude = r#"{"type":"result","usage":{"input_tokens":-500,"cache_read_input_tokens":-2,"output_tokens":-7},"total_cost_usd":-3.0}"#;
        assert_eq!(
            parse_usage(UsageParserKind::ClaudeStreamJson, claude),
            UsageMetrics::default()
        );

        let opencode = r#"{"type":"step_finish","part":{"tokens":{"input":-1,"output":-2,"cache":{"read":-3}},"cost":-0.5}}"#;
        assert_eq!(
            parse_usage(UsageParserKind::OpencodeJson, opencode),
            UsageMetrics::default()
        );
    }

    #[test]
    fn opencode_saturates_token_and_cost_overflow() {
        let max = i64::MAX;
        let line = format!(
            r#"{{"type":"step_finish","part":{{"tokens":{{"input":{max},"output":{max},"cache":{{"read":{max}}}}},"cost":1e308}}}}"#
        );
        let stdout = format!("{line}\n{line}\n");

        assert_eq!(
            parse_usage(UsageParserKind::OpencodeJson, &stdout),
            UsageMetrics {
                tokens_in: i64::MAX,
                tokens_cached: i64::MAX,
                tokens_out: i64::MAX,
                cost_usd: f64::MAX,
            }
        );
    }

    #[test]
    fn malformed_or_unknown_output_returns_default_metrics() {
        assert_eq!(
            parse_usage(UsageParserKind::OpencodeJson, "not json\n{{{"),
            UsageMetrics::default()
        );
        assert_eq!(
            parse_usage(UsageParserKind::ClaudeStreamJson, ""),
            UsageMetrics::default()
        );
        assert_eq!(
            parse_usage(UsageParserKind::Plain, r#"{"tokens":{"input":99}}"#),
            UsageMetrics::default()
        );
    }
}
