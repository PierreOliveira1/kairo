use std::fs;
use std::path::{Path, PathBuf};

use anyhow::Context;
use kairo_core::KairoPaths;

const KAIRO_CLI_SKILL: &str = include_str!("../../../skills/kairo-cli-skill.md");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallClient {
    Claude,
    Codex,
    Antigravity,
    Opencode,
    Agents,
    All,
}

pub async fn run_install(
    paths: &KairoPaths,
    client: InstallClient,
    custom_dir: Option<PathBuf>,
) -> anyhow::Result<Vec<PathBuf>> {
    crate::init::init_home(paths).await?;

    let targets = match custom_dir {
        Some(dir) => vec![dir.join("kairo/SKILL.md")],
        None => default_targets(client)?,
    };

    for target in &targets {
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)
                .with_context(|| format!("create skill directory {}", parent.display()))?;
        }
        if fs::read_to_string(target).ok().as_deref() != Some(KAIRO_CLI_SKILL) {
            fs::write(target, KAIRO_CLI_SKILL)
                .with_context(|| format!("write skill {}", target.display()))?;
        }
    }

    Ok(targets)
}

fn default_targets(client: InstallClient) -> anyhow::Result<Vec<PathBuf>> {
    let home = std::env::var_os("HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .context("resolve HOME to install the Kairo skill")?;
    Ok(default_targets_for_home(&home, client))
}

fn default_targets_for_home(home: &Path, client: InstallClient) -> Vec<PathBuf> {
    let claude = home.join(".claude/skills/kairo/SKILL.md");
    let codex = home.join(".codex/skills/kairo/SKILL.md");
    let antigravity = home.join(".gemini/config/skills/kairo/SKILL.md");
    let opencode = home.join(".config/opencode/skills/kairo/SKILL.md");
    let agents = home.join(".agents/skills/kairo/SKILL.md");

    match client {
        InstallClient::Claude => vec![claude],
        InstallClient::Codex => vec![codex],
        InstallClient::Antigravity => vec![antigravity],
        InstallClient::Opencode => vec![opencode],
        InstallClient::Agents => vec![agents],
        InstallClient::All => vec![claude, codex, antigravity, opencode, agents],
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    static ENV_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    #[tokio::test]
    async fn default_targets_cover_each_client_and_all_in_order() {
        let _lock = ENV_LOCK.lock().await;
        let dir = tempfile::tempdir().expect("tempdir");
        let previous = std::env::var_os("HOME");
        std::env::set_var("HOME", dir.path());

        let claude = dir.path().join(".claude/skills/kairo/SKILL.md");
        let codex = dir.path().join(".codex/skills/kairo/SKILL.md");
        let antigravity = dir.path().join(".gemini/config/skills/kairo/SKILL.md");
        let opencode = dir.path().join(".config/opencode/skills/kairo/SKILL.md");
        let agents = dir.path().join(".agents/skills/kairo/SKILL.md");

        assert_eq!(
            default_targets(InstallClient::Claude).expect("claude"),
            vec![claude.clone()]
        );
        assert_eq!(
            default_targets(InstallClient::Codex).expect("codex"),
            vec![codex.clone()]
        );
        assert_eq!(
            default_targets(InstallClient::Antigravity).expect("antigravity"),
            vec![antigravity.clone()]
        );
        assert_eq!(
            default_targets(InstallClient::Opencode).expect("opencode"),
            vec![opencode.clone()]
        );
        assert_eq!(
            default_targets(InstallClient::Agents).expect("agents"),
            vec![agents.clone()]
        );
        assert_eq!(
            default_targets(InstallClient::All).expect("all"),
            vec![claude, codex, antigravity, opencode, agents]
        );

        match previous {
            Some(value) => std::env::set_var("HOME", value),
            None => std::env::remove_var("HOME"),
        }
    }

    #[tokio::test]
    async fn install_is_idempotent_and_writes_the_skill() {
        let dir = tempfile::tempdir().expect("tempdir");
        let home = KairoPaths::from_home(dir.path().join("home"));
        let target_root = dir.path().join("skills");

        let first = run_install(&home, InstallClient::Claude, Some(target_root.clone()))
            .await
            .expect("first install");
        assert_eq!(first, vec![target_root.join("kairo/SKILL.md")]);
        let content = fs::read_to_string(&first[0]).expect("read skill");
        assert!(content.contains("name: kairo"));
        assert!(content.contains("kairo attach <id>"));
        assert!(home.config_file().is_file());

        let second = run_install(&home, InstallClient::All, Some(target_root.clone()))
            .await
            .expect("second install");
        assert_eq!(second, first);
        assert_eq!(fs::read_to_string(&second[0]).expect("read skill"), content);
    }
}
