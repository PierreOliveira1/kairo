//! Landlock filesystem policy for Linux.
//!
//! On kernels without Landlock enforcement degrades gracefully: no process is
//! restricted and the run continues (process-group isolation and the restricted
//! `PATH` still apply).
//!
//! The ruleset is always prepared in the parent process, before
//! `fork`/`spawn`. The child, inside `pre_exec`, runs only `setsid` and
//! `restrict_self` (`prctl` and `landlock_restrict_self` syscalls), without
//! opening paths or allocating memory.

use std::path::{Path, PathBuf};

/// Paths allowed for the agent process.
///
/// `read_only_paths` covers libraries, executables, system files, and read
/// devices used by runtimes. `read_write_paths` covers the workspace, the run
/// temporary directory, and `/dev/null` (stdio "ignore").
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LandlockPolicy {
    pub read_only_paths: Vec<PathBuf>,
    pub read_write_paths: Vec<PathBuf>,
}

impl LandlockPolicy {
    /// Builds the default policy for an agent.
    ///
    /// `extra_read_paths` must include the home skills directory, the agent
    /// skill paths, and the runner and Kairo binary directories. The whole home
    /// directory is never included.
    pub fn for_agent(workspace: &Path, run_tmp_dir: &Path, extra_read_paths: &[PathBuf]) -> Self {
        let mut read_only_paths = Vec::with_capacity(8 + extra_read_paths.len());
        for path in [
            "/usr",
            "/bin",
            "/lib",
            "/lib64",
            "/etc",
            "/dev/zero",
            "/dev/urandom",
            "/dev/random",
        ] {
            read_only_paths.push(PathBuf::from(path));
        }
        for path in extra_read_paths {
            read_only_paths.push(path.clone());
        }
        deduplicate(&mut read_only_paths);

        let mut read_write_paths = vec![
            workspace.to_path_buf(),
            run_tmp_dir.to_path_buf(),
            PathBuf::from("/dev/null"),
        ];
        deduplicate(&mut read_write_paths);

        Self {
            read_only_paths,
            read_write_paths,
        }
    }
}

fn deduplicate(paths: &mut Vec<PathBuf>) {
    let mut seen = std::collections::HashSet::with_capacity(paths.len());
    paths.retain(|path| seen.insert(path.clone()));
}

#[cfg(target_os = "linux")]
pub struct PreparedLandlock {
    ruleset: landlock::RulesetCreated,
}

#[cfg(not(target_os = "linux"))]
pub struct PreparedLandlock;

/// Builds the Landlock ruleset in the parent process.
///
/// All path opening (`openat`), ruleset creation, and path conversion to
/// `CString` happens here, before `fork`. The result carries only descriptors
/// with `O_CLOEXEC` and the access masks.
#[cfg(target_os = "linux")]
pub fn prepare_landlock(policy: &LandlockPolicy) -> std::io::Result<PreparedLandlock> {
    use landlock::{
        path_beneath_rules, Access, AccessFs, CompatLevel, Compatible, Ruleset, RulesetAttr,
        RulesetCreatedAttr, ABI,
    };

    // V3 covers truncate/rename used by editors and common tools.
    let abi = ABI::V3;
    let ruleset = Ruleset::default()
        .set_compatibility(CompatLevel::BestEffort)
        .handle_access(AccessFs::from_all(abi))
        .map_err(landlock_error)?
        .create()
        .map_err(landlock_error)?
        .add_rules(path_beneath_rules(
            &policy.read_only_paths,
            AccessFs::from_read(abi),
        ))
        .map_err(landlock_error)?
        .add_rules(path_beneath_rules(
            &policy.read_write_paths,
            AccessFs::from_all(abi),
        ))
        .map_err(landlock_error)?;

    Ok(PreparedLandlock { ruleset })
}

#[cfg(not(target_os = "linux"))]
pub fn prepare_landlock(_policy: &LandlockPolicy) -> std::io::Result<PreparedLandlock> {
    Ok(PreparedLandlock)
}

impl PreparedLandlock {
    /// Applies the ruleset to the current process.
    ///
    /// Must be called in the child, inside `pre_exec`, right before `exec`.
    /// On Linux it runs only `prctl(PR_SET_NO_NEW_PRIVS)` and
    /// `landlock_restrict_self`: it opens no paths, allocates no `CString`, and
    /// creates no threads.
    #[cfg(target_os = "linux")]
    pub fn restrict_self(self) -> std::io::Result<()> {
        self.ruleset.restrict_self().map(|_| ()).map_err(|_| {
            // Error without allocating a `Box`: spawn reports EPERM and the run
            // fails closed. Landlock details cannot be formatted here.
            std::io::Error::from_raw_os_error(nix::errno::Errno::EPERM as i32)
        })
    }

    #[cfg(not(target_os = "linux"))]
    pub fn restrict_self(self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(target_os = "linux")]
fn landlock_error(error: landlock::RulesetError) -> std::io::Error {
    std::io::Error::other(error)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_for_agent_has_standard_reads_and_scoped_writes() {
        let workspace = Path::new("/srv/kairo/workspaces/agent-a");
        let run_tmp = Path::new("/srv/kairo/tmp/runs/run_1");
        let extras = vec![
            PathBuf::from("/srv/kairo/skills"),
            PathBuf::from("/srv/kairo/skills"),
            PathBuf::from("/opt/kairo/bin"),
            PathBuf::from("/opt/runner/bin"),
        ];

        let policy = LandlockPolicy::for_agent(workspace, run_tmp, &extras);

        for required in [
            "/usr",
            "/bin",
            "/lib",
            "/lib64",
            "/etc",
            "/dev/zero",
            "/dev/urandom",
            "/dev/random",
        ] {
            assert!(
                policy
                    .read_only_paths
                    .iter()
                    .any(|path| path == Path::new(required)),
                "missing standard path: {required}"
            );
        }
        assert!(
            !policy
                .read_only_paths
                .iter()
                .any(|path| path == Path::new("/dev/null")),
            "/dev/null requires write access"
        );
        assert!(policy
            .read_only_paths
            .contains(&PathBuf::from("/srv/kairo/skills")));
        assert!(policy
            .read_only_paths
            .contains(&PathBuf::from("/opt/kairo/bin")));
        assert!(policy
            .read_only_paths
            .contains(&PathBuf::from("/opt/runner/bin")));
        assert_eq!(
            policy
                .read_only_paths
                .iter()
                .filter(|path| path.as_path() == Path::new("/srv/kairo/skills"))
                .count(),
            1,
            "extra paths must be deduplicated"
        );
        assert_eq!(
            policy.read_write_paths,
            vec![
                workspace.to_path_buf(),
                run_tmp.to_path_buf(),
                PathBuf::from("/dev/null"),
            ]
        );
    }

    #[test]
    fn policy_without_extras_still_lists_system_paths() {
        let policy = LandlockPolicy::for_agent(Path::new("/w"), Path::new("/t"), &[]);

        assert_eq!(policy.read_only_paths.len(), 8);
        assert_eq!(policy.read_write_paths.len(), 3);
        assert_eq!(policy.read_write_paths[2], PathBuf::from("/dev/null"));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn landlock_policy_allows_dev_null_and_skills_but_denies_the_kairo_home() {
        if !landlock_available() {
            // Kernel without Landlock: the graceful fallback is the expected
            // behavior and there is no restriction to test.
            return;
        }

        let dir = tempfile::tempdir().expect("tempdir");
        let workspace = dir.path().join("workspace");
        let run_tmp = dir.path().join("run-tmp");
        let skills = dir.path().join("skills");
        std::fs::create_dir_all(&workspace).expect("create workspace");
        std::fs::create_dir_all(&run_tmp).expect("create run tmp");
        std::fs::create_dir_all(&skills).expect("create skills");
        let skill = skills.join("core.md");
        std::fs::write(&skill, "loaded skill").expect("write skill");
        let home_db = dir.path().join("kairo.db");
        std::fs::write(&home_db, "secret").expect("write kairo.db");

        let policy = LandlockPolicy::for_agent(&workspace, &run_tmp, &[skills]);

        let allowed = run_restricted(
            &format!(
                "echo x > /dev/null && cat '{}' > /dev/null",
                skill.display()
            ),
            &policy,
        );
        assert!(
            allowed.success(),
            "Landlock should allow /dev/null and the skill"
        );

        let denied = run_restricted(
            &format!("cat '{}' > /dev/null 2>&1", home_db.display()),
            &policy,
        );
        assert!(
            !denied.success(),
            "Landlock should deny reading kairo.db outside the workspace"
        );
    }

    #[cfg(target_os = "linux")]
    fn landlock_available() -> bool {
        // SAFETY: Landlock version query syscall with no memory arguments; the
        // return value is just an integer.
        let version = unsafe {
            nix::libc::syscall(
                nix::libc::SYS_landlock_create_ruleset,
                std::ptr::null::<std::ffi::c_void>(),
                0usize,
                1u32,
            )
        };
        version >= 0
    }

    #[cfg(target_os = "linux")]
    fn run_restricted(script: &str, policy: &LandlockPolicy) -> std::process::ExitStatus {
        use std::os::unix::process::CommandExt;

        let prepared = prepare_landlock(policy).expect("build ruleset in the parent");
        let mut prepared = Some(prepared);
        let mut command = std::process::Command::new("/bin/sh");
        command.arg("-c").arg(script);
        // SAFETY: the ruleset was already built in the parent; the closure runs
        // only `restrict_self`, which does prctl + landlock_restrict_self without allocating.
        unsafe {
            command.pre_exec(move || {
                if let Some(prepared) = prepared.take() {
                    prepared.restrict_self()?;
                }
                Ok(())
            });
        }
        command.status().expect("run restricted child")
    }
}
