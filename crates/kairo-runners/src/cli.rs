//! Execution of generic CLI runners without an intermediate shell.

use std::collections::HashMap;
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use kairo_core::UsageParserKind;
use kairo_sandbox::{configure_sandboxed_child, wait_child_killing_group, LandlockPolicy};
use tokio::process::Command;

use crate::error::RunnerError;
use crate::usage::{parse_usage, UsageMetrics};

#[derive(Debug, Clone)]
pub struct RunRequest {
    pub run_id: String,
    pub agent_id: String,
    pub prompt: String,
    pub working_dir: PathBuf,
    pub env: HashMap<String, String>,
    pub env_clear: bool,
    pub max_turns: u32,
    pub timeout_secs: u64,
    /// Landlock policy applied to the child on Linux (ignored on other OSes).
    pub landlock_policy: Option<LandlockPolicy>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RunOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
    pub usage: UsageMetrics,
    pub timed_out: bool,
    pub duration_ms: u64,
}

/// Replaces Kairo templates in each argument, element by element.
///
/// Substitution is single-pass so external values (such as the prompt) are not
/// interpreted again as templates.
pub fn render_args(args: &[String], req: &RunRequest) -> Vec<String> {
    args.iter().map(|arg| render_arg(arg, req)).collect()
}

fn render_arg(arg: &str, req: &RunRequest) -> String {
    let mut rendered = String::with_capacity(arg.len());
    let mut remaining = arg;

    while let Some(start) = remaining.find("{{") {
        rendered.push_str(&remaining[..start]);
        let candidate = &remaining[start..];

        let Some(end) = candidate.find("}}") else {
            rendered.push_str(candidate);
            return rendered;
        };

        let token = &candidate[..=end + 1];
        match token {
            "{{prompt}}" => rendered.push_str(&req.prompt),
            "{{max_turns}}" => rendered.push_str(&req.max_turns.to_string()),
            "{{run_id}}" => rendered.push_str(&req.run_id),
            "{{agent_id}}" => rendered.push_str(&req.agent_id),
            _ => rendered.push_str(token),
        }
        remaining = &candidate[end + 2..];
    }

    rendered.push_str(remaining);
    rendered
}

pub async fn execute_cli_runner(
    command: &str,
    args: &[String],
    usage_parser: UsageParserKind,
    env_passthrough: &[String],
    req: &RunRequest,
) -> Result<RunOutput, RunnerError> {
    let rendered_args = render_args(args, req);

    let mut cmd = Command::new(command);
    cmd.args(&rendered_args)
        .current_dir(&req.working_dir)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    configure_sandboxed_child(&mut cmd, req.landlock_policy.clone()).map_err(RunnerError::Io)?;

    if req.env_clear {
        cmd.env_clear();
        for key in env_passthrough {
            if let Some(value) = std::env::var_os(key) {
                cmd.env(key, value);
            }
        }
    }
    for (key, value) in &req.env {
        cmd.env(key, value);
    }

    let started = Instant::now();
    let child = cmd.spawn().map_err(|source| RunnerError::SpawnFailed {
        command: command.to_string(),
        source,
    })?;

    let output = wait_child_killing_group(child, Duration::from_secs(req.timeout_secs))
        .await
        .map_err(RunnerError::Io)?;
    let duration_ms = elapsed_ms(started);

    if output.timed_out {
        return Ok(RunOutput {
            exit_code: None,
            stdout: String::new(),
            stderr: "timeout".to_string(),
            usage: UsageMetrics::default(),
            timed_out: true,
            duration_ms,
        });
    }

    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    let stderr = String::from_utf8_lossy(&output.stderr).into_owned();

    Ok(RunOutput {
        exit_code: output.exit_code,
        usage: parse_usage(usage_parser, &stdout),
        stdout,
        stderr,
        timed_out: false,
        duration_ms,
    })
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn request(prompt: &str) -> RunRequest {
        RunRequest {
            run_id: "run_01".to_string(),
            agent_id: "agent-01".to_string(),
            prompt: prompt.to_string(),
            working_dir: PathBuf::from("."),
            env: HashMap::new(),
            env_clear: false,
            max_turns: 7,
            timeout_secs: 30,
            landlock_policy: None,
        }
    }

    #[test]
    fn render_args_replaces_all_templates() {
        let args = vec![
            "-p".to_string(),
            "{{prompt}}".to_string(),
            "--max-turns".to_string(),
            "{{max_turns}}".to_string(),
            "run={{run_id}}".to_string(),
            "agent={{agent_id}}".to_string(),
            "{{unknown}}".to_string(),
        ];

        assert_eq!(
            render_args(&args, &request("hello world")),
            vec![
                "-p".to_string(),
                "hello world".to_string(),
                "--max-turns".to_string(),
                "7".to_string(),
                "run=run_01".to_string(),
                "agent=agent-01".to_string(),
                "{{unknown}}".to_string(),
            ]
        );
    }

    #[test]
    fn render_args_does_not_reinterpret_prompt_templates() {
        let args = vec!["{{prompt}}".to_string()];
        let rendered = render_args(&args, &request("literal {{run_id}}"));

        assert_eq!(rendered, vec!["literal {{run_id}}".to_string()]);
    }

    #[cfg(unix)]
    fn write_script(dir: &std::path::Path, name: &str, body: &str) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        std::fs::write(&path, body).expect("write script");
        let mut permissions = std::fs::metadata(&path)
            .expect("script metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&path, permissions).expect("make script executable");
        path
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn execute_cli_runner_captures_output_and_usage() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(
            dir.path(),
            "mock.sh",
            "#!/bin/sh\nprintf '%s\\n' \"agent=$KAIRO_AGENT_ID\"\nprintf '%s\\n' '{\"type\":\"result\",\"usage\":{\"input_tokens\":10,\"cache_read_input_tokens\":2,\"output_tokens\":4},\"total_cost_usd\":0.002}'\n",
        );

        let mut req = request("test prompt");
        req.working_dir = dir.path().to_path_buf();
        req.env_clear = true;
        req.env
            .insert("KAIRO_AGENT_ID".to_string(), "agent-01".to_string());

        let output = execute_cli_runner(
            script.to_str().expect("script is UTF-8"),
            &["--prompt".to_string(), "{{prompt}}".to_string()],
            UsageParserKind::ClaudeStreamJson,
            &[],
            &req,
        )
        .await
        .expect("run mock");

        assert!(!output.timed_out);
        assert_eq!(output.exit_code, Some(0));
        assert!(output.stdout.contains("agent=agent-01"));
        assert_eq!(
            output.usage,
            UsageMetrics {
                tokens_in: 10,
                tokens_cached: 2,
                tokens_out: 4,
                cost_usd: 0.002,
            }
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn execute_cli_runner_reports_timeout() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(dir.path(), "slow.sh", "#!/bin/sh\nsleep 2\n");

        let mut req = request("slow");
        req.working_dir = dir.path().to_path_buf();
        req.timeout_secs = 1;

        let output = execute_cli_runner(
            script.to_str().expect("script is UTF-8"),
            &[],
            UsageParserKind::Plain,
            &[],
            &req,
        )
        .await
        .expect("run slow script");

        assert!(output.timed_out);
        assert_eq!(output.exit_code, None);
        assert_eq!(output.stderr, "timeout");
        assert_eq!(output.usage, UsageMetrics::default());
        assert!(output.duration_ms >= 1_000);
    }

    #[tokio::test]
    async fn execute_cli_runner_maps_spawn_failure() {
        let req = request("x");
        let error = execute_cli_runner(
            "/path/that/does/not/exist/kairo-runner",
            &[],
            UsageParserKind::Plain,
            &[],
            &req,
        )
        .await
        .expect_err("spawn should fail");

        assert!(matches!(error, RunnerError::SpawnFailed { .. }));
    }
}
