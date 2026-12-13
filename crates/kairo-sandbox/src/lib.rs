//! Kairo execution sandbox: a `PATH` restricted to symlinks pointing at the
//! Kairo binary, a private per-run temporary directory, and an isolated environment.

mod error;
pub mod landlock_fs;
pub mod process;

use std::collections::{HashMap, HashSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};

pub use error::SandboxError;
pub use landlock_fs::{prepare_landlock, LandlockPolicy, PreparedLandlock};
pub use process::{
    configure_process_group, configure_sandboxed_child, kill_process_group,
    wait_child_killing_group, ChildWaitOutput, KillProcessGroupOnDrop,
};

const KAIRO_SHIM: &str = "kairo";
const MAX_TOOL_NAME_LEN: usize = 64;

#[derive(Debug)]
pub struct RunSandbox {
    run_tmp_dir: PathBuf,
    bin_dir: PathBuf,
    workspace_dir: PathBuf,
}

impl RunSandbox {
    /// Prepares the run temporary directory and tool symlinks pointing at the
    /// Kairo binary (`argv[0]` decides the routing).
    pub fn prepare(
        run_tmp_dir: &Path,
        kairo_bin: &Path,
        tool_names: &[String],
        workspace_dir: &Path,
    ) -> Result<Self, SandboxError> {
        let kairo_bin = fs::canonicalize(kairo_bin)?;

        for name in tool_names {
            if !is_valid_tool_name(name) {
                return Err(SandboxError::InvalidToolName { name: name.clone() });
            }
        }

        let mut seen = HashSet::new();
        for name in tool_names {
            if !seen.insert(name.to_ascii_lowercase()) {
                return Err(SandboxError::InvalidToolName { name: name.clone() });
            }
        }

        create_private_dir(run_tmp_dir)?;
        let bin_dir = run_tmp_dir.join("bin");
        if bin_dir.exists() {
            fs::remove_dir_all(&bin_dir)?;
        }
        create_private_dir(&bin_dir)?;

        create_symlink(&kairo_bin, &bin_dir.join(KAIRO_SHIM))?;
        for name in tool_names {
            create_symlink(&kairo_bin, &bin_dir.join(name))?;
        }

        fs::create_dir_all(workspace_dir)?;

        Ok(Self {
            run_tmp_dir: run_tmp_dir.to_path_buf(),
            bin_dir,
            workspace_dir: workspace_dir.to_path_buf(),
        })
    }

    pub fn restricted_path(&self) -> String {
        format!("{}:/usr/bin:/bin", self.bin_dir.display())
    }

    pub fn run_tmp_dir(&self) -> &Path {
        &self.run_tmp_dir
    }

    pub fn bin_dir(&self) -> &Path {
        &self.bin_dir
    }

    pub fn build_agent_env(
        &self,
        agent_id: &str,
        run_id: &str,
        run_token: &str,
        socket_path: &Path,
    ) -> HashMap<String, String> {
        HashMap::from([
            ("PATH".to_string(), self.restricted_path()),
            ("HOME".to_string(), self.workspace_dir.display().to_string()),
            ("TMPDIR".to_string(), self.run_tmp_dir.display().to_string()),
            ("KAIRO_AGENT_ID".to_string(), agent_id.to_string()),
            ("KAIRO_RUN_ID".to_string(), run_id.to_string()),
            ("KAIRO_RUN_TOKEN".to_string(), run_token.to_string()),
            (
                "KAIRO_SOCKET".to_string(),
                socket_path.display().to_string(),
            ),
        ])
    }

    /// Resolves a command in the daemon environment before applying
    /// `env_clear()` to the child: explicit path or lookup in the current `PATH`.
    pub fn resolve_command_path(command: &str) -> Result<PathBuf, SandboxError> {
        if command.is_empty() {
            return Err(SandboxError::CommandNotFound {
                command: command.to_string(),
            });
        }

        if has_path_separator(command) {
            let path = Path::new(command);
            if !path.is_file() {
                return Err(SandboxError::CommandNotFound {
                    command: command.to_string(),
                });
            }
            return fs::canonicalize(path).map_err(|_| SandboxError::CommandNotFound {
                command: command.to_string(),
            });
        }

        let Some(path_value) = env::var_os("PATH") else {
            return Err(SandboxError::CommandNotFound {
                command: command.to_string(),
            });
        };

        for directory in env::split_paths(&path_value) {
            if directory.as_os_str().is_empty() {
                continue;
            }
            let candidate = directory.join(command);
            if candidate.is_file() && is_executable(&candidate) {
                return Ok(candidate);
            }
        }

        Err(SandboxError::CommandNotFound {
            command: command.to_string(),
        })
    }
}

impl Drop for RunSandbox {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.run_tmp_dir);
    }
}

fn is_valid_tool_name(name: &str) -> bool {
    (1..=MAX_TOOL_NAME_LEN).contains(&name.len())
        && !name.eq_ignore_ascii_case(KAIRO_SHIM)
        && name != "."
        && name != ".."
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn has_path_separator(command: &str) -> bool {
    command.contains('/') || (cfg!(windows) && command.contains('\\'))
}

#[cfg(unix)]
fn create_private_dir(path: &Path) -> Result<(), SandboxError> {
    use std::os::unix::fs::PermissionsExt;

    fs::create_dir_all(path)?;
    fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
    Ok(())
}

#[cfg(not(unix))]
fn create_private_dir(path: &Path) -> Result<(), SandboxError> {
    fs::create_dir_all(path)?;
    Ok(())
}

#[cfg(unix)]
fn create_symlink(target: &Path, link: &Path) -> Result<(), SandboxError> {
    std::os::unix::fs::symlink(target, link)?;
    Ok(())
}

#[cfg(windows)]
fn create_symlink(target: &Path, link: &Path) -> Result<(), SandboxError> {
    std::os::windows::fs::symlink_file(target, link)?;
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn create_symlink(_target: &Path, _link: &Path) -> Result<(), SandboxError> {
    Err(SandboxError::Io(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlinks are not supported on this platform",
    )))
}

#[cfg(unix)]
fn is_executable(path: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt;

    fs::metadata(path)
        .map(|metadata| metadata.permissions().mode() & 0o111 != 0)
        .unwrap_or(false)
}

#[cfg(not(unix))]
fn is_executable(path: &Path) -> bool {
    path.is_file()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fake_kairo(dir: &Path) -> PathBuf {
        let path = dir.join("kairo-bin");
        fs::write(&path, "#!/bin/sh\nexit 0\n").expect("write fake binary");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&path, fs::Permissions::from_mode(0o755)).expect("make executable");
        }
        path
    }

    #[test]
    fn prepare_creates_private_bin_dir_with_kairo_and_tool_symlinks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kairo_bin = fake_kairo(dir.path());
        let run_tmp = dir.path().join("run-1");
        let workspace = dir.path().join("workspace");
        let tools = vec!["git".to_string(), "python3.12".to_string()];

        let sandbox =
            RunSandbox::prepare(&run_tmp, &kairo_bin, &tools, &workspace).expect("prepare sandbox");

        let expected_target = fs::canonicalize(&kairo_bin).expect("canonical target");
        for name in ["kairo", "git", "python3.12"] {
            let link = sandbox.bin_dir().join(name);
            let metadata = fs::symlink_metadata(&link).expect("symlink exists");
            assert!(
                metadata.file_type().is_symlink(),
                "'{name}' should be a symlink"
            );
            assert_eq!(fs::read_link(&link).expect("read symlink"), expected_target);
        }

        assert_eq!(sandbox.run_tmp_dir(), run_tmp.as_path());
        assert!(workspace.is_dir());

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let run_mode = fs::metadata(&run_tmp)
                .expect("run metadata")
                .permissions()
                .mode()
                & 0o777;
            let bin_mode = fs::metadata(sandbox.bin_dir())
                .expect("bin metadata")
                .permissions()
                .mode()
                & 0o777;
            assert_eq!(run_mode, 0o700);
            assert_eq!(bin_mode, 0o700);
        }

        assert_eq!(
            sandbox.restricted_path(),
            format!("{}:/usr/bin:/bin", sandbox.bin_dir().display())
        );
    }

    #[test]
    fn prepare_rejects_unsafe_tool_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kairo_bin = fake_kairo(dir.path());
        let long_name = "a".repeat(MAX_TOOL_NAME_LEN + 1);

        for name in [
            "../x",
            "a/b",
            "kairo",
            "Kairo",
            ".",
            "..",
            "a b",
            long_name.as_str(),
        ] {
            let result = RunSandbox::prepare(
                &dir.path().join("run-invalid"),
                &kairo_bin,
                &[name.to_string()],
                &dir.path().join("workspace"),
            );

            assert!(
                matches!(result, Err(SandboxError::InvalidToolName { .. })),
                "name '{name}' should be rejected"
            );
        }
    }

    #[test]
    fn prepare_rejects_duplicate_tool_names_ignoring_case() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kairo_bin = fake_kairo(dir.path());

        let result = RunSandbox::prepare(
            &dir.path().join("run-duplicate"),
            &kairo_bin,
            &["git".to_string(), "Git".to_string()],
            &dir.path().join("workspace"),
        );

        assert!(matches!(result, Err(SandboxError::InvalidToolName { .. })));
    }

    #[test]
    fn drop_removes_the_run_tmp_dir() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kairo_bin = fake_kairo(dir.path());
        let run_tmp = dir.path().join("run-drop");

        let sandbox = RunSandbox::prepare(
            &run_tmp,
            &kairo_bin,
            &["git".to_string()],
            &dir.path().join("workspace"),
        )
        .expect("prepare sandbox");
        assert!(run_tmp.exists());

        drop(sandbox);

        assert!(!run_tmp.exists());
    }

    #[test]
    fn build_agent_env_only_exposes_the_isolated_variables() {
        let dir = tempfile::tempdir().expect("tempdir");
        let kairo_bin = fake_kairo(dir.path());
        let run_tmp = dir.path().join("run-env");
        let workspace = dir.path().join("workspace");
        let socket = Path::new("/tmp/kairo-daemon.sock");

        let sandbox =
            RunSandbox::prepare(&run_tmp, &kairo_bin, &[], &workspace).expect("prepare sandbox");
        let agent_env = sandbox.build_agent_env("agent-a", "run_123", "rt_token", socket);

        let restricted_path = sandbox.restricted_path();
        assert_eq!(agent_env.len(), 7);
        assert_eq!(
            agent_env.get("PATH").map(String::as_str),
            Some(restricted_path.as_str())
        );
        assert_eq!(
            agent_env.get("HOME").map(String::as_str),
            Some(workspace.display().to_string().as_str())
        );
        assert_eq!(
            agent_env.get("TMPDIR").map(String::as_str),
            Some(run_tmp.display().to_string().as_str())
        );
        assert_eq!(
            agent_env.get("KAIRO_AGENT_ID").map(String::as_str),
            Some("agent-a")
        );
        assert_eq!(
            agent_env.get("KAIRO_RUN_ID").map(String::as_str),
            Some("run_123")
        );
        assert_eq!(
            agent_env.get("KAIRO_RUN_TOKEN").map(String::as_str),
            Some("rt_token")
        );
        assert_eq!(
            agent_env.get("KAIRO_SOCKET").map(String::as_str),
            Some("/tmp/kairo-daemon.sock")
        );
    }

    #[test]
    fn resolve_command_path_finds_executables_on_the_current_path() {
        let resolved = RunSandbox::resolve_command_path("sh").expect("sh on PATH");

        assert!(resolved.is_file());
        assert_eq!(
            resolved.file_name().and_then(|name| name.to_str()),
            Some("sh")
        );
    }

    #[test]
    fn resolve_command_path_returns_absolute_for_explicit_paths() {
        let dir = tempfile::tempdir().expect("tempdir");
        let binary = fake_kairo(dir.path());
        let command = binary.to_str().expect("UTF-8 path");

        let resolved = RunSandbox::resolve_command_path(command).expect("explicit path");

        assert!(resolved.is_absolute());
        assert_eq!(
            resolved,
            fs::canonicalize(&binary).expect("canonical target")
        );
    }

    #[test]
    fn resolve_command_path_rejects_missing_commands() {
        assert!(matches!(
            RunSandbox::resolve_command_path("kairo-nonexistent-command-xyz"),
            Err(SandboxError::CommandNotFound { .. })
        ));
        assert!(matches!(
            RunSandbox::resolve_command_path("/path/that/does/not/exist"),
            Err(SandboxError::CommandNotFound { .. })
        ));
        assert!(matches!(
            RunSandbox::resolve_command_path(""),
            Err(SandboxError::CommandNotFound { .. })
        ));
    }
}
