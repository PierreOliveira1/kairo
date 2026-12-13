//! Idempotent initialization of a Kairo home.

use std::fs;
use std::path::Path;

use anyhow::Context;
use kairo_core::KairoPaths;
use kairo_db::DbHandle;

const CONFIG_TOML: &str = r#"[daemon]
poll_interval_ms = 500
lease_secs = 60
heartbeat_secs = 20
max_concurrent_runs = 4
log_format = "pretty"

# Optional OpenAI-compatible model for triage and memory hygiene.
# [llm]
# base_url = "https://api.openai.com/v1"
# api_key_env = "OPENAI_API_KEY"
# model = "gpt-4.1-mini"
# price_in_per_mtok = 0.4
# price_out_per_mtok = 1.6
"#;

const AGENT_TOML: &str = r#"[agent]
id = "example"
mode = "active"
workspace = "workspaces/example"
skills = ["skills/core-always-on.md", "skills/memory-hygiene.md"]

[session]
delivery = "pull"
lease_secs = 300

[budget]
max_usd_per_day = 10.0
max_wakeups_chain = 3
cooldown_secs = 0
"#;

const CORE_ALWAYS_ON_SKILL: &str = include_str!("../../../skills/core-always-on.md");
const MEMORY_HYGIENE_SKILL: &str = include_str!("../../../skills/memory-hygiene.md");

/// Creates the minimal home structure and initializes the database.
///
/// Existing files are never overwritten.
pub async fn init_home(paths: &KairoPaths) -> anyhow::Result<()> {
    #[cfg(unix)]
    let home_existed = paths.home().exists();

    fs::create_dir_all(paths.home())
        .with_context(|| format!("create home {}", paths.home().display()))?;

    #[cfg(unix)]
    if !home_existed {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(paths.home(), fs::Permissions::from_mode(0o700))
            .with_context(|| format!("restrict home {}", paths.home().display()))?;
    }

    fs::create_dir_all(paths.agents_dir().join("example")).context("create agents/example")?;
    fs::create_dir_all(paths.skills_dir()).context("create skills")?;
    fs::create_dir_all(paths.workspaces_dir().join("example")).context("create workspaces")?;
    fs::create_dir_all(paths.sessions_dir()).context("create sessions")?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(paths.sessions_dir(), fs::Permissions::from_mode(0o700)).with_context(
            || {
                format!(
                    "restrict sessions directory {}",
                    paths.sessions_dir().display()
                )
            },
        )?;
    }

    write_if_missing(&paths.config_file(), CONFIG_TOML)?;
    write_if_missing(
        &paths.agents_dir().join("example").join("agent.toml"),
        AGENT_TOML,
    )?;
    write_if_missing(
        &paths.skills_dir().join("core-always-on.md"),
        CORE_ALWAYS_ON_SKILL,
    )?;
    write_if_missing(
        &paths.skills_dir().join("memory-hygiene.md"),
        MEMORY_HYGIENE_SKILL,
    )?;

    let db = DbHandle::open(&paths.db_file())
        .await
        .context("initialize the Kairo database")?;
    drop(db);
    Ok(())
}

fn write_if_missing(path: &Path, contents: &str) -> anyhow::Result<()> {
    if path.exists() {
        return Ok(());
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::write(path, contents).with_context(|| format!("write {}", path.display()))?;
    Ok(())
}
