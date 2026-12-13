//! Installs the conversational Kairo skill for supported live-session clients.

use std::fs;
use std::path::PathBuf;

use anyhow::Context;
use kairo_core::KairoPaths;

const KAIRO_CLI_SKILL: &str = include_str!("../../../skills/kairo-cli-skill.md");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstallClient {
    Claude,
    Agents,
    All,
}

/// Installs the skill and initializes the home idempotently.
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

    let claude = home.join(".claude/skills/kairo/SKILL.md");
    let agents = home.join(".agents/skills/kairo/SKILL.md");

    Ok(match client {
        InstallClient::Claude => vec![claude],
        InstallClient::Agents => vec![agents],
        InstallClient::All => vec![claude, agents],
    })
}

#[cfg(test)]
mod tests {
    use super::*;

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
