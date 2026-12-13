//! Parser for the triage decision returned by a cheap runner.

use serde::{Deserialize, Serialize};

use crate::error::RunnerError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TriageDecisionKind {
    Ignore,
    Defer,
    ExecuteFast,
    Escalate,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriageDecision {
    pub decision: TriageDecisionKind,
    #[serde(default)]
    pub runner: Option<String>,
    #[serde(default)]
    pub reason: String,
    #[serde(default)]
    pub defer_minutes: Option<u64>,
    #[serde(default)]
    pub response: Option<String>,
}

/// Parses the raw output of the triage runner.
///
/// Accepts plain JSON or a markdown block ```` ```json ... ``` ````. The body
/// must be strict JSON.
pub fn parse_triage_decision(raw: &str) -> Result<TriageDecision, RunnerError> {
    let body = extract_json_body(raw);
    if body.is_empty() {
        return Err(RunnerError::ParseError("empty triage response".to_string()));
    }

    serde_json::from_str::<TriageDecision>(body)
        .map_err(|error| RunnerError::ParseError(format!("invalid triage decision: {error}")))
}

/// Extracts the JSON body from a raw response.
///
/// Only strips the markdown block ```` ```json ... ``` ```` when the response
/// starts with the fence. Valid JSON containing triple backticks inside a string
/// is returned intact.
pub fn extract_json_body(raw: &str) -> &str {
    let trimmed = raw.trim();

    if !trimmed.starts_with("```") {
        return trimmed;
    }

    let after_fence = &trimmed[3..];
    let Some(language_end) = after_fence.find('\n') else {
        return trimmed;
    };
    let body = &after_fence[language_end + 1..];

    match body.find("```") {
        Some(fence_end) => body[..fence_end].trim(),
        None => body.trim(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_plain_json_for_every_decision() {
        for (raw, expected) in [
            (
                r#"{"decision":"ignore","reason":"no action"}"#,
                TriageDecisionKind::Ignore,
            ),
            (
                r#"{"decision":"defer","defer_minutes":45,"reason":"wait"}"#,
                TriageDecisionKind::Defer,
            ),
            (
                r#"{"decision":"execute_fast","runner":"cheap"}"#,
                TriageDecisionKind::ExecuteFast,
            ),
            (
                r#"{"decision":"escalate","runner":"claude","reason":"ambiguous"}"#,
                TriageDecisionKind::Escalate,
            ),
        ] {
            let decision = parse_triage_decision(raw).expect("valid decision");
            assert_eq!(decision.decision, expected);
        }
    }

    #[test]
    fn keeps_optional_fields_and_defaults() {
        let decision = parse_triage_decision(
            r#"{"decision":"execute_fast","runner":"cheap","response":"done"}"#,
        )
        .expect("valid decision");

        assert_eq!(decision.runner.as_deref(), Some("cheap"));
        assert_eq!(decision.reason, "");
        assert_eq!(decision.defer_minutes, None);
        assert_eq!(decision.response.as_deref(), Some("done"));
    }

    #[test]
    fn parses_json_inside_markdown_fences() {
        let raw = "```json\n{\"decision\":\"defer\",\"defer_minutes\":10}\n```\n";

        let decision = parse_triage_decision(raw).expect("decision in markdown block");

        assert_eq!(decision.decision, TriageDecisionKind::Defer);
        assert_eq!(decision.defer_minutes, Some(10));
    }

    #[test]
    fn plain_json_with_backticks_inside_a_string_is_kept_intact() {
        let raw =
            r#"{"decision":"escalate","runner":"claude","reason":"use ```json in the example"}"#;

        let decision = parse_triage_decision(raw).expect("valid JSON with triple backticks");

        assert_eq!(decision.decision, TriageDecisionKind::Escalate);
        assert_eq!(decision.reason, "use ```json in the example");
        assert_eq!(extract_json_body(raw), raw);
    }

    #[test]
    fn text_before_a_fence_is_not_stripped() {
        let raw = "Here is the decision:\n```json\n{\"decision\":\"ignore\"}\n```\n";

        assert!(parse_triage_decision(raw).is_err());
        assert_eq!(extract_json_body(raw), raw.trim());
    }

    #[test]
    fn parses_fence_without_language_tag() {
        let raw = "```\n{\"decision\":\"ignore\"}\n```";

        let decision = parse_triage_decision(raw).expect("block without language");

        assert_eq!(decision.decision, TriageDecisionKind::Ignore);
    }

    #[test]
    fn rejects_invalid_json_unknown_decisions_and_empty_output() {
        for invalid in [
            "",
            "   ",
            "not json",
            "```json\n{not json}\n```",
            r#"{"decision":"maybe"}"#,
            r#"{"reason":"no decision"}"#,
            r#"{"decision":42}"#,
        ] {
            let result = parse_triage_decision(invalid);
            assert!(
                matches!(result, Err(RunnerError::ParseError(_))),
                "output '{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn rejects_empty_markdown_block() {
        let result = parse_triage_decision("```json\n\n```");

        assert!(matches!(result, Err(RunnerError::ParseError(_))));
    }
}
