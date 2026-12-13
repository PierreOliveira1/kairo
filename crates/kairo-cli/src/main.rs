use clap::Parser;
use kairo_cli::cli::Cli;
use kairo_cli::run_cli;
use kairo_cli::shim;
use kairo_core::{load_global_config, KairoPaths};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut raw_args = std::env::args_os();
    let argv0 = raw_args
        .next()
        .map(|value| value.to_string_lossy().into_owned())
        .unwrap_or_else(|| "kairo".to_string());

    if let Some(tool_name) = shim::detect_shim_tool_name(&argv0) {
        let argv: Vec<String> = raw_args
            .map(|value| value.to_string_lossy().into_owned())
            .collect();
        let code = shim::run_shim(&tool_name, argv).await;
        std::process::exit(code);
    }

    let cli = Cli::parse();
    init_tracing(&cli);
    let code = run_cli(cli).await?;
    if code != 0 {
        std::process::exit(code);
    }
    Ok(())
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
