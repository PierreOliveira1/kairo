use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChildProcessOutput {
    pub exit_code: Option<i32>,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
    pub timed_out: bool,
    pub stdout_truncated: bool,
}

pub fn configure_process_group(cmd: &mut Command) {
    #[cfg(unix)]
    {
        // SAFETY: setsid is async-signal-safe, allocates no memory, and opens no paths.
        unsafe {
            cmd.pre_exec(|| {
                nix::unistd::setsid()
                    .map_err(|error| std::io::Error::from_raw_os_error(error as i32))?;
                Ok(())
            });
        }
    }

    #[cfg(not(unix))]
    {
        let _ = cmd;
    }
}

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

pub async fn wait_child_killing_group(
    child: Child,
    timeout: Duration,
) -> std::io::Result<ChildProcessOutput> {
    wait_child_killing_group_bounded(child, timeout, None).await
}

pub async fn wait_child_killing_group_bounded(
    mut child: Child,
    timeout: Duration,
    max_output_bytes: Option<usize>,
) -> std::io::Result<ChildProcessOutput> {
    let pid = child.id();
    let guard = KillProcessGroupOnDrop::new(pid);
    let stdout_task = spawn_reader(child.stdout.take(), max_output_bytes);
    let stderr_task = spawn_reader(child.stderr.take(), max_output_bytes);

    match tokio::time::timeout(timeout, child.wait()).await {
        Ok(status) => {
            let status = status?;

            drop(guard);
            let (stdout, stdout_truncated) = collect_reader(stdout_task).await;
            let (stderr, _) = collect_reader(stderr_task).await;
            Ok(ChildProcessOutput {
                exit_code: status.code(),
                stdout,
                stderr,
                timed_out: false,
                stdout_truncated,
            })
        }
        Err(_) => {
            drop(guard);
            let _ = tokio::time::timeout(Duration::from_secs(1), child.wait()).await;
            abort_reader(stdout_task);
            abort_reader(stderr_task);
            Ok(ChildProcessOutput {
                exit_code: None,
                stdout: Vec::new(),
                stderr: Vec::new(),
                timed_out: true,
                stdout_truncated: false,
            })
        }
    }
}

struct PipeReader {
    task: JoinHandle<std::io::Result<()>>,
    buffer: Arc<Mutex<Vec<u8>>>,
    truncated: Arc<AtomicBool>,
}

fn spawn_reader<R>(pipe: Option<R>, max_bytes: Option<usize>) -> Option<PipeReader>
where
    R: tokio::io::AsyncRead + Unpin + Send + 'static,
{
    pipe.map(|mut pipe| {
        let buffer = Arc::new(Mutex::new(Vec::new()));
        let shared = Arc::clone(&buffer);
        let truncated = Arc::new(AtomicBool::new(false));
        let shared_truncated = Arc::clone(&truncated);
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
                match max_bytes {
                    Some(limit) => {
                        let remaining = limit.saturating_sub(guard.len());
                        if remaining > 0 {
                            guard.extend_from_slice(&chunk[..read.min(remaining)]);
                        }
                        if read > remaining {
                            shared_truncated.store(true, Ordering::Relaxed);
                        }
                    }
                    None => guard.extend_from_slice(&chunk[..read]),
                }
            }
            Ok(())
        });
        PipeReader {
            task,
            buffer,
            truncated,
        }
    })
}

async fn collect_reader(reader: Option<PipeReader>) -> (Vec<u8>, bool) {
    let Some(mut reader) = reader else {
        return (Vec::new(), false);
    };
    let finished = tokio::time::timeout(Duration::from_secs(2), &mut reader.task).await;
    if finished.is_err() {
        reader.task.abort();
    }
    let truncated = reader.truncated.load(Ordering::Relaxed);
    let mut guard = reader
        .buffer
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    (std::mem::take(&mut *guard), truncated)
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

    #[cfg(unix)]
    #[tokio::test]
    async fn bounded_reader_caps_a_large_streaming_output() {
        let mut cmd = Command::new("/bin/sh");
        cmd.args(["-c", "head -c 5000000 /dev/zero | tr '\\0' a"])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let child = cmd.spawn().expect("start bounded output");

        let output =
            wait_child_killing_group_bounded(child, Duration::from_secs(10), Some(16 * 1024))
                .await
                .expect("wait for bounded output");

        assert_eq!(output.exit_code, Some(0));
        assert_eq!(output.stdout.len(), 16 * 1024);
        assert!(output.stdout_truncated);
    }

    #[tokio::test]
    async fn collect_reader_preserves_partial_output_when_pipe_never_closes() {
        use tokio::io::AsyncWriteExt;

        let (mut writer, reader) = tokio::io::duplex(256);
        let task = spawn_reader(Some(reader), None);
        writer
            .write_all(b"usage-line\n")
            .await
            .expect("write partial line");
        writer.flush().await.expect("flush");

        let (bytes, truncated) = collect_reader(task).await;
        drop(writer);

        assert_eq!(bytes, b"usage-line\n");
        assert!(!truncated);
    }
}
