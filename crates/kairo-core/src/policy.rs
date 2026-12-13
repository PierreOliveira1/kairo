//! Fail-closed policy engine: token/glob matching, rate limits, and approval
//! requirements per agent mode.
//!
//! No rule is interpreted by a shell: the policy `cmd` and the call `argv` are
//! compared element by element, preventing an argument containing a space from
//! bypassing a rule intended for two arguments.

use std::path::Path;

use globset::{Glob, GlobMatcher};
use sha2::{Digest, Sha256};

use crate::config::{AgentConfig, PolicyRule};
use crate::domain::{AgentMode, PolicyEffect, RiskLevel};
use crate::error::CoreError;
use crate::time::parse_duration_secs;

/// Generic interpreters that can load anything from arguments or the
/// environment, so they cannot receive vault secrets without explicit
/// authorization (`allow_interpreter = true`).
const GENERIC_INTERPRETERS: &[&str] = &[
    "sh",
    "bash",
    "zsh",
    "dash",
    "fish",
    "ksh",
    "csh",
    "tcsh",
    "python",
    "python2",
    "python3",
    "perl",
    "ruby",
    "node",
    "nodejs",
    "deno",
    "bun",
    "php",
    "lua",
    "awk",
    "gawk",
    "mawk",
    "curl",
    "wget",
    "nc",
    "ncat",
    "socat",
    "env",
    "xargs",
    "osascript",
    "tclsh",
    "expect",
    "pwsh",
    "rscript",
    "busybox",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RateLimitSpec {
    pub max_calls: u64,
    pub window_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolicyOutcome {
    Allow {
        rule_cmd: String,
    },
    Ask {
        rule_cmd: String,
        risk: RiskLevel,
        rate_limited: bool,
        reason: String,
    },
    Deny {
        reason: String,
    },
}

/// Parses `"<N>/<window>"`, where the window is `second`, `minute`, `hour`,
/// `day`, or a duration such as `30s`, `15m`, `24h`, or `7d`.
pub fn parse_rate_limit(raw: &str) -> Result<RateLimitSpec, CoreError> {
    let trimmed = raw.trim();
    let (count_text, window_text) = trimmed
        .split_once('/')
        .ok_or_else(|| invalid_rate_limit(raw))?;

    if window_text.contains('/') {
        return Err(invalid_rate_limit(raw));
    }

    let max_calls: u64 = count_text
        .trim()
        .parse()
        .map_err(|_| invalid_rate_limit(raw))?;
    if max_calls == 0 {
        return Err(invalid_rate_limit(raw));
    }

    let window_secs = match window_text.trim() {
        "second" => 1,
        "minute" => 60,
        "hour" => 3_600,
        "day" => 86_400,
        other => parse_duration_secs(other).map_err(|_| invalid_rate_limit(raw))?,
    };

    Ok(RateLimitSpec {
        max_calls,
        window_secs,
    })
}

fn invalid_rate_limit(raw: &str) -> CoreError {
    CoreError::InvalidConfig(format!(
        "invalid rate limit '{raw}': use '<N>/<second|minute|hour|day|duration>' with N >= 1"
    ))
}

/// Returns true when the binary is a generic interpreter.
///
/// The basename is lowercased and stripped of the `.exe` suffix and numeric
/// version suffixes (`python3.12` becomes `python`).
pub fn is_generic_interpreter(bin_path: &Path) -> bool {
    let Some(name) = bin_path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };

    let lowered = name.to_ascii_lowercase();
    let without_exe = lowered.strip_suffix(".exe").unwrap_or(&lowered);
    let base = without_exe
        .trim_end_matches(|character: char| character.is_ascii_digit() || character == '.');

    !base.is_empty() && GENERIC_INTERPRETERS.contains(&base)
}

/// Immutable approval hash using length prefixes + NUL to remove
/// concatenation ambiguities between the three fields.
pub fn compute_approval_hash(agent_id: &str, tool_name: &str, argv_json: &str) -> String {
    let material = format!(
        "{}:{}\0{}:{}\0{}:{}",
        agent_id.len(),
        agent_id,
        tool_name.len(),
        tool_name,
        argv_json.len(),
        argv_json
    );

    hex::encode(Sha256::digest(material.as_bytes()))
}

pub fn match_policy_cmd(
    pattern: &str,
    tool_name: &str,
    argv: &[String],
) -> Result<bool, CoreError> {
    let tokens: Vec<&str> = pattern.split_whitespace().collect();
    if tokens.is_empty() {
        return Err(CoreError::InvalidConfig("empty policy rule".to_string()));
    }

    if pattern.trim() == "*" {
        return Ok(true);
    }

    if !compile_glob(tokens[0], pattern)?.is_match(tool_name) {
        return Ok(false);
    }

    let rest = &tokens[1..];
    if rest.is_empty() {
        return Ok(argv.is_empty());
    }

    let (fixed, has_trailing_star) = {
        let has_trailing_star = rest.last().is_some_and(|token| *token == "*");
        let fixed = if has_trailing_star {
            &rest[..rest.len() - 1]
        } else {
            rest
        };
        (fixed, has_trailing_star)
    };

    if argv.len() < fixed.len() || (!has_trailing_star && argv.len() != fixed.len()) {
        return Ok(false);
    }

    for (token, argument) in fixed.iter().zip(argv.iter()) {
        if !compile_glob(token, pattern)?.is_match(argument) {
            return Ok(false);
        }
    }

    Ok(true)
}

pub(crate) fn validate_policy_cmd(pattern: &str) -> Result<(), CoreError> {
    let tokens: Vec<&str> = pattern.split_whitespace().collect();
    if tokens.is_empty() {
        return Err(CoreError::InvalidConfig("empty policy rule".to_string()));
    }

    for token in tokens {
        compile_glob(token, pattern)?;
    }

    Ok(())
}

fn compile_glob(token: &str, pattern: &str) -> Result<GlobMatcher, CoreError> {
    Glob::new(token)
        .map(|glob| glob.compile_matcher())
        .map_err(|error| {
            CoreError::InvalidConfig(format!("invalid policy rule '{pattern}': {error}"))
        })
}

/// Evaluates a tool call in strict, fail-closed order: tool declaration,
/// secrets in interpreters, pause, first matching rule, effect, mode matrix,
/// and rate limit.
pub fn evaluate_policy<F, E>(
    mode: AgentMode,
    agent: &AgentConfig,
    tool_name: &str,
    argv: &[String],
    count_recent_calls: F,
) -> Result<PolicyOutcome, E>
where
    F: FnOnce(u64) -> Result<u64, E>,
{
    let Some(tool) = agent.tools.get(tool_name) else {
        return Ok(PolicyOutcome::Deny {
            reason: "tool not declared for the agent".to_string(),
        });
    };

    if !tool.env_from_vault.is_empty()
        && is_generic_interpreter(&tool.real_bin)
        && !tool.allow_interpreter
    {
        return Ok(PolicyOutcome::Deny {
            reason: "vault secrets blocked in a generic interpreter".to_string(),
        });
    }

    if mode == AgentMode::Paused {
        return Ok(PolicyOutcome::Deny {
            reason: "agent is paused".to_string(),
        });
    }

    let rule = match first_matching_rule(agent, tool_name, argv) {
        Ok(rule) => rule,
        Err(error) => {
            return Ok(PolicyOutcome::Deny {
                reason: format!("invalid policy rule: {error}"),
            });
        }
    };
    let Some(rule) = rule else {
        return Ok(PolicyOutcome::Deny {
            reason: "no policy rule allowed the command".to_string(),
        });
    };

    if rule.effect == PolicyEffect::Deny {
        return Ok(PolicyOutcome::Deny {
            reason: "blocked by policy".to_string(),
        });
    }

    let outcome = decide_for_mode(mode, rule);
    if !matches!(&outcome, PolicyOutcome::Allow { .. }) {
        return Ok(outcome);
    }

    let Some(raw_limit) = rule.rate_limit.as_deref() else {
        return Ok(outcome);
    };

    let spec = match parse_rate_limit(raw_limit) {
        Ok(spec) => spec,
        Err(error) => {
            return Ok(PolicyOutcome::Deny {
                reason: format!("invalid rate limit: {error}"),
            });
        }
    };

    let count = count_recent_calls(spec.window_secs)?;
    if count >= spec.max_calls {
        return Ok(PolicyOutcome::Ask {
            rule_cmd: rule.cmd.clone(),
            risk: RiskLevel::Medium,
            rate_limited: true,
            reason: format!("rate limit exceeded ({count}/{raw_limit})"),
        });
    }

    Ok(outcome)
}

fn first_matching_rule<'a>(
    agent: &'a AgentConfig,
    tool_name: &str,
    argv: &[String],
) -> Result<Option<&'a PolicyRule>, CoreError> {
    for rule in &agent.policy {
        if match_policy_cmd(&rule.cmd, tool_name, argv)? {
            return Ok(Some(rule));
        }
    }
    Ok(None)
}

fn decide_for_mode(mode: AgentMode, rule: &PolicyRule) -> PolicyOutcome {
    if rule.always_ask {
        return match mode {
            AgentMode::Paused | AgentMode::Observe => PolicyOutcome::Deny {
                reason: "always_ask rule does not run in observe mode".to_string(),
            },
            _ => PolicyOutcome::Ask {
                rule_cmd: rule.cmd.clone(),
                risk: RiskLevel::High,
                rate_limited: false,
                reason: "rule marked as always_ask".to_string(),
            },
        };
    }

    match mode {
        AgentMode::Paused => PolicyOutcome::Deny {
            reason: "agent is paused".to_string(),
        },
        AgentMode::Observe => {
            if rule.read_only && rule.effect == PolicyEffect::Allow {
                PolicyOutcome::Allow {
                    rule_cmd: rule.cmd.clone(),
                }
            } else {
                PolicyOutcome::Deny {
                    reason: "observe mode allows only read_only rules".to_string(),
                }
            }
        }
        AgentMode::Draft => {
            if rule.read_only && rule.effect == PolicyEffect::Allow {
                PolicyOutcome::Allow {
                    rule_cmd: rule.cmd.clone(),
                }
            } else {
                PolicyOutcome::Ask {
                    rule_cmd: rule.cmd.clone(),
                    risk: RiskLevel::Medium,
                    rate_limited: false,
                    reason: "draft mode requires approval for write actions".to_string(),
                }
            }
        }
        AgentMode::Supervised => match rule.effect {
            PolicyEffect::Allow => PolicyOutcome::Allow {
                rule_cmd: rule.cmd.clone(),
            },
            _ => PolicyOutcome::Ask {
                rule_cmd: rule.cmd.clone(),
                risk: RiskLevel::Medium,
                rate_limited: false,
                reason: "approval required by policy".to_string(),
            },
        },
        AgentMode::Autonomous => PolicyOutcome::Allow {
            rule_cmd: rule.cmd.clone(),
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::collections::HashMap;
    use std::path::PathBuf;

    use crate::config::{
        AgentIdentityConfig, AgentRunnerConfig, BudgetConfig, HooksConfig, ToolConfig,
    };

    fn rule(cmd: &str, effect: PolicyEffect, read_only: bool) -> PolicyRule {
        PolicyRule {
            cmd: cmd.to_string(),
            effect,
            read_only,
            always_ask: false,
            rate_limit: None,
        }
    }

    fn git_tool() -> ToolConfig {
        ToolConfig {
            real_bin: PathBuf::from("/usr/bin/git"),
            env_from_vault: Vec::new(),
            allow_interpreter: false,
        }
    }

    fn agent_with(policy: Vec<PolicyRule>, tools: Vec<(&str, ToolConfig)>) -> AgentConfig {
        AgentConfig {
            agent: AgentIdentityConfig {
                id: "agent-a".to_string(),
                mode: AgentMode::Supervised,
                workspace: PathBuf::from("/tmp/kairo-workspace"),
                skills: Vec::new(),
            },
            budget: BudgetConfig {
                max_usd_per_run: 1.0,
                max_usd_per_day: 5.0,
                max_wakeups_chain: 3,
                timeout_secs: 60,
                cooldown_secs: 0,
            },
            triage: None,
            session: None,
            runner: Some(AgentRunnerConfig {
                default: "claude".to_string(),
                fallback: None,
                max_turns: 1,
            }),
            tools: tools
                .into_iter()
                .map(|(name, tool)| (name.to_string(), tool))
                .collect::<HashMap<_, _>>(),
            policy,
            hooks: HooksConfig::default(),
            schedules: Vec::new(),
        }
    }

    fn evaluate(
        mode: AgentMode,
        agent: &AgentConfig,
        tool_name: &str,
        argv: &[&str],
        count: u64,
    ) -> PolicyOutcome {
        let argv: Vec<String> = argv.iter().map(|argument| argument.to_string()).collect();
        evaluate_policy(mode, agent, tool_name, &argv, |_| {
            Ok::<u64, CoreError>(count)
        })
        .expect("policy evaluation")
    }

    fn deny_reason(outcome: PolicyOutcome) -> String {
        match outcome {
            PolicyOutcome::Deny { reason } => reason,
            other => panic!("expected Deny, got {other:?}"),
        }
    }

    fn ask_parts(outcome: PolicyOutcome) -> (String, RiskLevel, bool, String) {
        match outcome {
            PolicyOutcome::Ask {
                rule_cmd,
                risk,
                rate_limited,
                reason,
            } => (rule_cmd, risk, rate_limited, reason),
            other => panic!("expected Ask, got {other:?}"),
        }
    }

    #[test]
    fn undeclared_tool_is_denied_before_any_policy_rule() {
        let agent = agent_with(
            vec![rule("git *", PolicyEffect::Allow, true)],
            vec![("git", git_tool())],
        );

        assert_eq!(
            deny_reason(evaluate(AgentMode::Autonomous, &agent, "rm", &["-rf"], 0)),
            "tool not declared for the agent"
        );
    }

    #[test]
    fn paused_agent_is_denied_even_with_allow_rule() {
        let agent = agent_with(
            vec![rule("git *", PolicyEffect::Allow, true)],
            vec![("git", git_tool())],
        );

        assert_eq!(
            deny_reason(evaluate(AgentMode::Paused, &agent, "git", &["status"], 0)),
            "agent is paused"
        );
    }

    #[test]
    fn tool_without_matching_rule_is_denied_fail_closed() {
        let agent = agent_with(
            vec![rule("git status", PolicyEffect::Allow, true)],
            vec![("git", git_tool())],
        );

        assert_eq!(
            deny_reason(evaluate(
                AgentMode::Autonomous,
                &agent,
                "git",
                &["status", "--short"],
                0
            )),
            "no policy rule allowed the command"
        );

        let empty_agent = agent_with(Vec::new(), vec![("git", git_tool())]);
        assert_eq!(
            deny_reason(evaluate(
                AgentMode::Autonomous,
                &empty_agent,
                "git",
                &["status"],
                0
            )),
            "no policy rule allowed the command"
        );
    }

    #[test]
    fn explicit_deny_rule_blocks_and_first_matching_rule_wins() {
        let deny_agent = agent_with(
            vec![
                rule("git push *", PolicyEffect::Deny, false),
                rule("git *", PolicyEffect::Allow, true),
            ],
            vec![("git", git_tool())],
        );
        assert_eq!(
            deny_reason(evaluate(
                AgentMode::Autonomous,
                &deny_agent,
                "git",
                &["push", "origin", "main"],
                0
            )),
            "blocked by policy"
        );

        let allow_first = agent_with(
            vec![
                rule("git *", PolicyEffect::Allow, true),
                rule("git push *", PolicyEffect::Deny, false),
            ],
            vec![("git", git_tool())],
        );
        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &allow_first,
                "git",
                &["push", "origin", "main"],
                0
            ),
            PolicyOutcome::Allow {
                rule_cmd: "git *".to_string()
            }
        );
    }

    #[test]
    fn observe_mode_allows_only_read_only_allow_rules() {
        let agent = agent_with(
            vec![
                rule("git status", PolicyEffect::Allow, true),
                rule("git push *", PolicyEffect::Allow, false),
                rule("git log", PolicyEffect::Ask, true),
            ],
            vec![("git", git_tool())],
        );

        assert_eq!(
            evaluate(AgentMode::Observe, &agent, "git", &["status"], 0),
            PolicyOutcome::Allow {
                rule_cmd: "git status".to_string()
            }
        );
        assert_eq!(
            deny_reason(evaluate(
                AgentMode::Observe,
                &agent,
                "git",
                &["push", "origin", "main"],
                0
            )),
            "observe mode allows only read_only rules"
        );
        assert_eq!(
            deny_reason(evaluate(AgentMode::Observe, &agent, "git", &["log"], 0)),
            "observe mode allows only read_only rules"
        );
    }

    #[test]
    fn draft_mode_allows_read_only_and_asks_for_writes() {
        let read_only_ask = rule("git log", PolicyEffect::Ask, true);

        let agent = agent_with(
            vec![
                rule("git status", PolicyEffect::Allow, true),
                rule("git push *", PolicyEffect::Allow, false),
                read_only_ask,
            ],
            vec![("git", git_tool())],
        );

        assert_eq!(
            evaluate(AgentMode::Draft, &agent, "git", &["status"], 0),
            PolicyOutcome::Allow {
                rule_cmd: "git status".to_string()
            }
        );

        let (rule_cmd, risk, rate_limited, reason) = ask_parts(evaluate(
            AgentMode::Draft,
            &agent,
            "git",
            &["push", "origin", "main"],
            0,
        ));
        assert_eq!(rule_cmd, "git push *");
        assert_eq!(risk, RiskLevel::Medium);
        assert!(!rate_limited);
        assert_eq!(reason, "draft mode requires approval for write actions");

        let (_, risk, _, _) = ask_parts(evaluate(AgentMode::Draft, &agent, "git", &["log"], 0));
        assert_eq!(risk, RiskLevel::Medium);
    }

    #[test]
    fn supervised_mode_allows_allow_and_asks_on_ask_rules() {
        let mut ask_rule = rule("git push *", PolicyEffect::Ask, false);
        let agent = agent_with(
            vec![
                rule("git status", PolicyEffect::Allow, true),
                ask_rule.clone(),
            ],
            vec![("git", git_tool())],
        );

        assert_eq!(
            evaluate(AgentMode::Supervised, &agent, "git", &["status"], 0),
            PolicyOutcome::Allow {
                rule_cmd: "git status".to_string()
            }
        );

        let (_, risk, _, reason) = ask_parts(evaluate(
            AgentMode::Supervised,
            &agent,
            "git",
            &["push", "origin", "main"],
            0,
        ));
        assert_eq!(risk, RiskLevel::Medium);
        assert_eq!(reason, "approval required by policy");

        ask_rule.always_ask = true;
        let high_agent = agent_with(vec![ask_rule], vec![("git", git_tool())]);
        let (_, risk, _, _) = ask_parts(evaluate(
            AgentMode::Supervised,
            &high_agent,
            "git",
            &["push", "origin", "main"],
            0,
        ));
        assert_eq!(risk, RiskLevel::High);
    }

    #[test]
    fn autonomous_mode_allows_ask_rules_unless_always_ask() {
        let agent = agent_with(
            vec![
                rule("git push *", PolicyEffect::Ask, false),
                rule("git clean *", PolicyEffect::Allow, false),
            ],
            vec![("git", git_tool())],
        );

        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &agent,
                "git",
                &["push", "origin", "main"],
                0
            ),
            PolicyOutcome::Allow {
                rule_cmd: "git push *".to_string()
            }
        );
        assert_eq!(
            evaluate(AgentMode::Autonomous, &agent, "git", &["clean", "-fdx"], 0),
            PolicyOutcome::Allow {
                rule_cmd: "git clean *".to_string()
            }
        );

        let mut always = rule("git reset *", PolicyEffect::Allow, false);
        always.always_ask = true;
        let cautious = agent_with(vec![always], vec![("git", git_tool())]);
        let (rule_cmd, risk, rate_limited, reason) = ask_parts(evaluate(
            AgentMode::Autonomous,
            &cautious,
            "git",
            &["reset", "--hard"],
            0,
        ));
        assert_eq!(rule_cmd, "git reset *");
        assert_eq!(risk, RiskLevel::High);
        assert!(!rate_limited);
        assert_eq!(reason, "rule marked as always_ask");
    }

    #[test]
    fn always_ask_requires_approval_in_execution_modes_and_denies_observe() {
        let mut allow = rule("git push *", PolicyEffect::Allow, true);
        allow.always_ask = true;
        let agent = agent_with(vec![allow], vec![("git", git_tool())]);
        let argv = ["push", "origin", "main"];

        for mode in [
            AgentMode::Draft,
            AgentMode::Supervised,
            AgentMode::Autonomous,
        ] {
            let (rule_cmd, risk, rate_limited, reason) =
                ask_parts(evaluate(mode, &agent, "git", &argv, 0));
            assert_eq!(rule_cmd, "git push *");
            assert_eq!(risk, RiskLevel::High);
            assert!(!rate_limited);
            assert_eq!(reason, "rule marked as always_ask");
        }

        assert_eq!(
            deny_reason(evaluate(AgentMode::Observe, &agent, "git", &argv, 0)),
            "always_ask rule does not run in observe mode"
        );
        assert_eq!(
            deny_reason(evaluate(AgentMode::Paused, &agent, "git", &argv, 0)),
            "agent is paused"
        );
    }

    #[test]
    fn rate_limit_escalates_allowed_commands_to_ask() {
        let mut allow = rule("git push *", PolicyEffect::Allow, false);
        allow.rate_limit = Some("2/hour".to_string());
        let agent = agent_with(vec![allow], vec![("git", git_tool())]);

        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &agent,
                "git",
                &["push", "origin", "main"],
                1
            ),
            PolicyOutcome::Allow {
                rule_cmd: "git push *".to_string()
            }
        );

        let observed_window = Cell::new(0);
        let outcome = evaluate_policy(
            AgentMode::Autonomous,
            &agent,
            "git",
            &["push".to_string(), "origin".to_string(), "main".to_string()],
            |window| {
                observed_window.set(window);
                Ok::<u64, CoreError>(2)
            },
        )
        .expect("policy evaluation");

        assert_eq!(observed_window.get(), 3_600);
        let (rule_cmd, risk, rate_limited, reason) = ask_parts(outcome);
        assert_eq!(rule_cmd, "git push *");
        assert_eq!(risk, RiskLevel::Medium);
        assert!(rate_limited);
        assert_eq!(reason, "rate limit exceeded (2/2/hour)");
    }

    #[test]
    fn invalid_rate_limit_denies_without_consulting_the_counter() {
        let mut allow = rule("git push *", PolicyEffect::Allow, false);
        allow.rate_limit = Some("0/hour".to_string());
        let agent = agent_with(vec![allow], vec![("git", git_tool())]);
        let counter_called = Cell::new(false);

        let outcome = evaluate_policy(
            AgentMode::Autonomous,
            &agent,
            "git",
            &["push".to_string()],
            |_| {
                counter_called.set(true);
                Ok::<u64, CoreError>(0)
            },
        )
        .expect("policy evaluation");

        assert!(!counter_called.get());
        assert!(deny_reason(outcome).starts_with("invalid rate limit"));
    }

    #[test]
    fn counter_errors_propagate_instead_of_allowing() {
        let mut allow = rule("git push *", PolicyEffect::Allow, false);
        allow.rate_limit = Some("2/hour".to_string());
        let agent = agent_with(vec![allow], vec![("git", git_tool())]);

        let result: Result<PolicyOutcome, CoreError> = evaluate_policy(
            AgentMode::Autonomous,
            &agent,
            "git",
            &["push".to_string()],
            |_| Err(CoreError::InvalidConfig("database unavailable".to_string())),
        );

        assert!(matches!(result, Err(CoreError::InvalidConfig(_))));
    }

    #[test]
    fn vault_secrets_in_generic_interpreters_require_explicit_authorization() {
        let interpreter = |allow_interpreter: bool| ToolConfig {
            real_bin: PathBuf::from("/usr/local/bin/python3.12"),
            env_from_vault: vec!["OPENAI_API_KEY".to_string()],
            allow_interpreter,
        };
        let policy = vec![rule("python *", PolicyEffect::Allow, false)];

        let blocked = agent_with(policy.clone(), vec![("python", interpreter(false))]);
        assert_eq!(
            deny_reason(evaluate(
                AgentMode::Autonomous,
                &blocked,
                "python",
                &["-c", "print(1)"],
                0
            )),
            "vault secrets blocked in a generic interpreter"
        );

        let allowed = agent_with(policy, vec![("python", interpreter(true))]);
        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &allowed,
                "python",
                &["-c", "print(1)"],
                0
            ),
            PolicyOutcome::Allow {
                rule_cmd: "python *".to_string()
            }
        );

        let no_secrets = agent_with(
            vec![rule("python *", PolicyEffect::Allow, false)],
            vec![(
                "python",
                ToolConfig {
                    real_bin: PathBuf::from("/usr/local/bin/python3.12"),
                    env_from_vault: Vec::new(),
                    allow_interpreter: false,
                },
            )],
        );
        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &no_secrets,
                "python",
                &["-c", "print(1)"],
                0
            ),
            PolicyOutcome::Allow {
                rule_cmd: "python *".to_string()
            }
        );

        let git_with_secrets = agent_with(
            vec![rule("git *", PolicyEffect::Allow, false)],
            vec![(
                "git",
                ToolConfig {
                    real_bin: PathBuf::from("/usr/bin/git"),
                    env_from_vault: vec!["GIT_TOKEN".to_string()],
                    allow_interpreter: false,
                },
            )],
        );
        assert_eq!(
            evaluate(
                AgentMode::Autonomous,
                &git_with_secrets,
                "git",
                &["status"],
                0
            ),
            PolicyOutcome::Allow {
                rule_cmd: "git *".to_string()
            }
        );
    }

    #[test]
    fn policy_matching_never_joins_arguments_with_spaces() {
        let split = vec!["push".to_string(), "origin main".to_string()];
        assert!(
            !match_policy_cmd("git push origin main", "git", &split).expect("valid rule"),
            "a single argument must not match two rule tokens"
        );

        let separate = vec!["push".to_string(), "origin".to_string(), "main".to_string()];
        assert!(match_policy_cmd("git push origin main", "git", &separate).expect("valid rule"));

        assert!(match_policy_cmd("git *", "git", &split).expect("valid rule"));
        assert!(!match_policy_cmd("git push", "git", &split).expect("valid rule"));

        let path_argument = vec!["src/file.rs".to_string()];
        assert!(
            match_policy_cmd("git *", "git", &path_argument).expect("valid rule"),
            "'*' must cover paths within a single argument"
        );
    }

    #[test]
    fn policy_matching_supports_exact_and_trailing_star_rules() {
        assert!(match_policy_cmd("*", "qualquer", &["x".to_string()]).expect("full wildcard"));

        assert!(match_policy_cmd("git", "git", &[]).expect("no arguments"));
        assert!(!match_policy_cmd("git", "git", &["status".to_string()]).expect("exact rule"));

        assert!(match_policy_cmd("git status", "git", &["status".to_string()]).expect("exact"));
        assert!(!match_policy_cmd(
            "git status",
            "git",
            &["status".to_string(), "--short".to_string()]
        )
        .expect("without star no extra args are accepted"));

        assert!(
            match_policy_cmd("git status *", "git", &["status".to_string()])
                .expect("star accepts zero extra arguments")
        );
        assert!(match_policy_cmd(
            "git status *",
            "git",
            &["status".to_string(), "--short".to_string()]
        )
        .expect("star accepts extra arguments"));

        assert!(match_policy_cmd("git gl*b", "git", &["glob".to_string()]).expect("glob"));
        assert!(!match_policy_cmd("git gl*b", "git", &["log".to_string()]).expect("glob"));
    }

    #[test]
    fn policy_matching_rejects_empty_and_invalid_patterns() {
        assert!(matches!(
            match_policy_cmd("", "git", &[]),
            Err(CoreError::InvalidConfig(_))
        ));
        assert!(matches!(
            match_policy_cmd("   ", "git", &[]),
            Err(CoreError::InvalidConfig(_))
        ));
        assert!(matches!(
            match_policy_cmd("git [", "git", &["x".to_string()]),
            Err(CoreError::InvalidConfig(_))
        ));
        assert!(matches!(
            match_policy_cmd("[", "git", &[]),
            Err(CoreError::InvalidConfig(_))
        ));
        assert!(validate_policy_cmd("git status").is_ok());
        assert!(validate_policy_cmd("git *").is_ok());
        assert!(validate_policy_cmd("").is_err());
        assert!(validate_policy_cmd("git [").is_err());
    }

    #[test]
    fn rate_limit_accepts_named_windows_and_durations() {
        assert_eq!(
            parse_rate_limit("10/hour").expect("hour"),
            RateLimitSpec {
                max_calls: 10,
                window_secs: 3_600
            }
        );
        assert_eq!(
            parse_rate_limit("5/minute").expect("minute"),
            RateLimitSpec {
                max_calls: 5,
                window_secs: 60
            }
        );
        assert_eq!(
            parse_rate_limit("3/30s").expect("duration"),
            RateLimitSpec {
                max_calls: 3,
                window_secs: 30
            }
        );
        assert_eq!(
            parse_rate_limit("2/second").expect("second"),
            RateLimitSpec {
                max_calls: 2,
                window_secs: 1
            }
        );
        assert_eq!(
            parse_rate_limit(" 1 / day ").expect("day with spaces"),
            RateLimitSpec {
                max_calls: 1,
                window_secs: 86_400
            }
        );
    }

    #[test]
    fn rate_limit_rejects_zero_missing_and_invalid_windows() {
        for invalid in [
            "",
            "0/hour",
            "10",
            "10/",
            "/hour",
            "abc/hour",
            "2/forever",
            "1/hour/extra",
            "-1/hour",
        ] {
            assert!(
                matches!(parse_rate_limit(invalid), Err(CoreError::InvalidConfig(_))),
                "rate limit '{invalid}' should be rejected"
            );
        }
    }

    #[test]
    fn generic_interpreter_detection_normalizes_versioned_basenames() {
        for path in [
            "/usr/bin/sh",
            "/bin/bash",
            "/usr/local/bin/python3.12",
            "/usr/local/bin/node20",
            "/opt/homebrew/bin/ruby.exe",
            "curl",
        ] {
            assert!(
                is_generic_interpreter(Path::new(path)),
                "'{path}' should be a generic interpreter"
            );
        }

        for path in [
            "/usr/bin/git",
            "/usr/local/bin/pythonista",
            "/usr/bin/opencode",
            "",
        ] {
            assert!(
                !is_generic_interpreter(Path::new(path)),
                "'{path}' should not be a generic interpreter"
            );
        }
    }

    #[test]
    fn approval_hash_is_sha256_hex_and_ambiguous_inputs_differ() {
        let hash = compute_approval_hash("agent-a", "git", r#"["status"]"#);

        assert_eq!(hash.len(), 64);
        assert!(hash.bytes().all(|byte| byte.is_ascii_hexdigit()));
        assert_eq!(
            hash,
            compute_approval_hash("agent-a", "git", r#"["status"]"#)
        );
        assert_ne!(
            compute_approval_hash("ab", "c", "[]"),
            compute_approval_hash("a", "bc", "[]")
        );
        assert_ne!(
            compute_approval_hash("agent-a", "git", r#"["status"]"#),
            compute_approval_hash("agent-a", "git", r#"["status","--short"]"#)
        );
    }
}
