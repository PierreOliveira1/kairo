use clap::Parser;
use kairo_cli::cli::Cli;
use kairo_cli::run_cli;
use kairo_core::{load_global_config, KairoPaths};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    init_tracing(&cli);
    run_cli(cli).await
}

fn init_tracing(cli: &Cli) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let log_format = KairoPaths::resolve(cli.home.clone())
        .ok()
        .and_then(|paths| load_global_config(&paths.config_file()).ok())
        .map(|config| config.daemon.log_format)
        .unwrap_or_else(|| "pretty".to_string());

    if log_format == "json" {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .json()
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_writer(std::io::stderr)
            .compact()
            .try_init();
    }
}
