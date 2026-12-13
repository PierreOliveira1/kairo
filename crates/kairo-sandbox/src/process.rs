//! Process-group isolation: `setsid` in the child and `killpg` on cancellation.
//!
//! Without this, killing the immediate process leaves grandchildren (for example
//! `sh -c 'sleep 30 &'`) alive after the run ends. With its own group and the
//! drop guard, the whole tree dies on timeout, lease loss, or panic. The group is
//! also killed when the leader exits normally, so no grandchild survives the run
//! or keeps the output pipes open.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

use crate::landlock_fs::{prepare_landlock, LandlockPolicy};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildWaitOutput {
    pub exit_code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub timed_out: bool,
}

pub fn configure_process_group(cmd: &mut Command) {
    let _ = configure_sandboxed_child(cmd, None);
}

/// Configures `setsid` and, on Linux, restricts the child with the Landlock policy.
///
/// The Landlock ruleset is built **in the parent process**, before `fork`; the
/// child `pre_exec` runs only `setsid` and `restrict_self`.
pub fn configure_sandboxed_child(
    cmd: &mut Command,
    landlock: Option<LandlockPolicy>,
) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        let prepared = match landlock {
            Some(policy) => Some(prepare_landlock(&policy)?),
            None => None,
        };
        let mut prepared = prepared;

        // `pre_exec` runs between `fork` and `exec`, where only async-signal-safe
        // calls are allowed. `setsid` is a syscall and `restrict_self` runs only
        // `prctl(PR_SET_NO_NEW_PRIVS)` + `landlock_restrict_self`; the ruleset,
        // paths, and masks were already prepared in the parent before the fork.
        // SAFETY: the closure allocates no memory, opens no paths, does not touch
        // the shared heap, and does not use the Tokio runtime.
        unsafe {
            cmd.pre_exec(move || {
                nix::unistd::setsid()
                    .map_err(|error| std::io::Error::from_raw_os_error(error as i32))?;
                if let Some(prepared) = prepared.take() {
                    prepared.restrict_self()?;
                }
                Ok(())
            });
        }
        Ok(())
    }

    #[cfg(not(unix))]
    {
        let _ = (cmd, landlock);
        Ok(())
    }
}

/// Sends `SIGKILL` to the whole process group led by `pid`.
///
/// `pid` is the child pid created with [`configure_process_group`], which is also
/// the pgid after `setsid`. Never sends a signal for `pid <= 1`.
pub fn kill_process_group(pid: u32) {
    #[cfg(unix)]
    {
        if pid <= 1 {
            return;
        }
        let Ok(raw_pid) = i32::try_from(pid) else {
            return;
        };
        let pgid = nix::unistd::Pid::from_raw(raw_pid);
        let _ = nix::sys::signal::killpg(pgid, nix::sys::signal::Signal::SIGKILL);
    }

    #[cfg(not(unix))]
    {
        let _ = pid;
    }
}

/// Kills the process group on drop unless disarmed.
///
/// Use [`KillProcessGroupOnDrop::disarm`] only when there are no processes left
/// in the group; [`wait_child_killing_group`] never disarms.
#[derive(Debug)]
pub struct KillProcessGroupOnDrop {
    pid: Option<u32>,
}

impl KillProcessGroupOnDrop {
    pub fn new(pid: Option<u32>) -> Self {
        Self {
            pid: pid.filter(|pid| *pid > 1),
        }
    }

    pub fn disarm(&mut self) {
        self.pid = None;
    }
}

impl Drop for KillProcessGroupOnDrop {
    fn drop(&mut self) {
        if let Some(pid) = self.pid.take() {
            kill_process_group(pid);
        }
    }
}

/// Waits for the leader and always kills the process group at the end.
///
/// stdout/stderr pipes are read in concurrent tasks so a background grandchild
/// cannot block run completion by holding the pipe. On success the group is
/// killed as soon as the leader exits; on timeout it is killed and the output is
/// discarded.
pub async fn wait_child_killing_group(
    mut child: Child,
    timeout: Duration,
) -> std::io::Result<ChildWaitOutput> {
    let pid = child.id();
    let guard = KillProcessGroupOnDrop::new(pid);
    let stdout_task = spawn_reader(child.stdout.take());
    let stderr_task = spawn_reader(child.stderr.take());

    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(status) => {
            let status = status?;
            // The leader exited; any grandchild in the same group must exit too
            // (including those that would still hold the pipes open).
            drop(guard);
            let stdout = collect_reader(stdout_task).await;
            let stderr = collect_reader(stderr_task).await;
            Ok(ChildWaitOutput {
                exit_code: status.code(),
                stdout,
                stderr,
                timed_out: false,
            })
        }
        Err(_) => {
            drop(guard);
            let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
            abort_reader(stdout_task);
            abort_reader(stderr_task);
            Ok(ChildWaitOutput {
                exit_code: None,
                stdout: Vec::new(),
                stderr: Vec::new(),
                timed_out: true,
            })
        }
    }
}

struct PipeReader {
    task: JoinHandle<std::io::Result<()>>,
    buffer: Arc<Mutex<Vec<u8>>>,
}

fn spawn_reader<R>(pipe: Option<R>) -> Option<PipeReader>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    pipe.map(|mut pipe| {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let shared = Arc::clone(&buffer);
        let task = tokio::spawn(async move {
            let mut chunk = [0u8; 8192];
            loop {
                let read = pipe.read(&mut chunk).await?;
                if read == 0 {
                    break;
                }
                let mut guard = shared
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.extend_from_slice(&chunk[..read]);
            }
            Ok(())
        });
        PipeReader { task, buffer }
    })
}

async fn collect_reader(reader: Option<PipeReader>) -> Vec<u8> {
    let Some(mut reader) = reader else {
        return Vec::new();
    };
    let finished = tokio::time::timeout(Duration::from_secs(2), &mut reader.task).await;
    if finished.is_err() {
        reader.task.abort();
    }
    let mut guard = reader
        .buffer
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::take(&mut *guard)
}

fn abort_reader(reader: Option<PipeReader>) {
    if let Some(reader) = reader {
        reader.task.abort();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use std::path::Path;
    use std::process::Stdio;
    use std::time::Instant;

    #[cfg(unix)]
    fn write_script(dir: &Path, name: &str, body: &str) -> std::path::PathBuf {
        use std::os::unix::fs::PermissionsExt;

        let path = dir.join(name);
        std::fs::write(&path, body).expect("write script");
        let mut permissions = std::fs::metadata(&path)
            .expect("script metadata")
            .permissions();
        permissions.set_mode(0o755);
        std::fs::set_permissions(&path, permissions).expect("chmod the script");
        path
    }

    #[cfg(unix)]
    fn process_exists(pid: i32) -> bool {
        nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None).is_ok()
    }

    #[cfg(unix)]
    async fn wait_for_file(path: &Path) -> String {
        for _ in 0..500 {
            if let Ok(contents) = std::fs::read_to_string(path) {
                let trimmed = contents.trim().to_string();
                if !trimmed.is_empty() {
                    return trimmed;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("file {} did not appear", path.display());
    }

    #[test]
    fn guard_without_a_pid_is_a_noop() {
        drop(KillProcessGroupOnDrop::new(None));
        drop(KillProcessGroupOnDrop::new(Some(0)));
        drop(KillProcessGroupOnDrop::new(Some(1)));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn dropping_the_guard_kills_the_grandchild_process() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("grandchild.pid");
        let script = write_script(
            dir.path(),
            "tree.sh",
            &format!(
                "#!/bin/sh\nsleep 30 &\necho $! > '{}'\nwait\n",
                pid_file.display()
            ),
        );

        let mut cmd = Command::new(&script);
        configure_process_group(&mut cmd);
        let child = cmd.spawn().expect("start process tree");
        let pid = child.id().expect("leader pid");

        let grandchild_pid: i32 = wait_for_file(&pid_file)
            .await
            .parse()
            .expect("grandchild pid");
        assert!(process_exists(grandchild_pid), "grandchild should be alive");

        drop(KillProcessGroupOnDrop::new(Some(pid)));
        let mut child = child;
        let _ = tokio::time::timeout(Duration::from_secs(5), child.wait()).await;

        let mut dead = false;
        for _ in 0..25 {
            if !process_exists(grandchild_pid) {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            dead,
            "grandchild {grandchild_pid} should have been killed by killpg"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn disarmed_guard_keeps_the_process_alive() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(dir.path(), "short.sh", "#!/bin/sh\nexit 0\n");

        let mut cmd = Command::new(&script);
        configure_process_group(&mut cmd);
        let child = cmd.spawn().expect("start script");
        let pid = child.id().expect("leader pid");
        let mut guard = KillProcessGroupOnDrop::new(Some(pid));
        guard.disarm();

        let mut child = child;
        let status = tokio::time::timeout(Duration::from_secs(5), child.wait())
            .await
            .expect("script finished")
            .expect("script status");
        assert!(status.success());
        drop(guard);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn success_kills_a_background_grandchild_and_returns_its_exit_code() {
        let dir = tempfile::tempdir().expect("tempdir");
        let pid_file = dir.path().join("background.pid");
        let script = write_script(
            dir.path(),
            "background.sh",
            &format!(
                "#!/bin/sh\nsleep 30 >/dev/null 2>&1 &\necho $! > '{}'\nexit 0\n",
                pid_file.display()
            ),
        );

        let mut cmd = Command::new(&script);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        configure_process_group(&mut cmd);
        let child = cmd.spawn().expect("start script");

        let output = wait_child_killing_group(child, Duration::from_secs(5))
            .await
            .expect("wait for script");
        assert_eq!(output.exit_code, Some(0));
        assert!(!output.timed_out);

        let grandchild_pid: i32 = wait_for_file(&pid_file)
            .await
            .parse()
            .expect("grandchild pid");
        let mut dead = false;
        for _ in 0..25 {
            if !process_exists(grandchild_pid) {
                dead = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            dead,
            "grandchild {grandchild_pid} should die after the leader exits"
        );
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn success_does_not_wait_for_a_grandchild_holding_stdout_open() {
        let dir = tempfile::tempdir().expect("tempdir");
        let script = write_script(
            dir.path(),
            "pipe-holder.sh",
            "#!/bin/sh\nsleep 30 &\nexit 0\n",
        );

        let mut cmd = Command::new(&script);
        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        configure_process_group(&mut cmd);
        let child = cmd.spawn().expect("start script");

        let started = Instant::now();
        let output = wait_child_killing_group(child, Duration::from_secs(30))
            .await
            .expect("wait for script");
        let elapsed = started.elapsed();

        assert_eq!(output.exit_code, Some(0));
        assert!(!output.timed_out);
        assert!(
            elapsed < Duration::from_secs(2),
            "the grandchild held stdout for {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn collect_reader_preserves_partial_output_when_pipe_never_closes() {
        use tokio::io::AsyncWriteExt;

        let (mut writer, reader) = tokio::io::duplex(256);
        let task = spawn_reader(Some(reader));
        writer
            .write_all(b"usage-line\n")
            .await
            .expect("write partial line");
        writer.flush().await.expect("flush");

        // Keep `writer` open on purpose to simulate an escaped process that
        // holds the pipe after the leader exits.
        let bytes = collect_reader(task).await;
        drop(writer);

        assert_eq!(bytes, b"usage-line\n");
    }
}
