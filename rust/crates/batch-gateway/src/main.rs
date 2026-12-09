//! `batch-gateway`: the OpenAI-compatible Files and Batch API gateway.

use std::path::PathBuf;

use anyhow::Context as _;
use batch_gateway::{app, config::Config, shutdown, telemetry::Telemetry};
use clap::Parser;

/// Command line arguments.
#[derive(Debug, Parser)]
#[command(version, about)]
struct Args {
    /// Path of the YAML configuration file.
    #[arg(long, env = "BATCH_GATEWAY_CONFIG")]
    config: PathBuf,
    /// Validate the configuration and exit without starting any role.
    #[arg(long)]
    check: bool,
}

fn main() -> anyhow::Result<()> {
    let args = Args::parse();
    let config = Config::load(&args.config, |name| std::env::var(name).ok())
        .with_context(|| format!("load {}", args.config.display()))?;
    let validated = config
        .validate()
        .with_context(|| format!("validate {}", args.config.display()))?;
    app::preflight(&config).context("check roles")?;
    if args.check {
        return Ok(());
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("start the Tokio runtime")?
        .block_on(async move {
            let rust_log = std::env::var("RUST_LOG").ok();
            let telemetry = Telemetry::init(&config.logging, &config.tracing, rust_log.as_deref())
                .context("set up logging")?;
            let result = run(&config, validated).await;
            telemetry.shutdown();
            result
        })
}

/// Start every role and run until SIGTERM or SIGINT.
async fn run(config: &Config, validated: batch_gateway::config::Validated) -> anyhow::Result<()> {
    let running = app::start(config, validated)
        .await
        .context("start batch-gateway")?;
    running
        .run_until(shutdown::os_signal())
        .await
        .context("run batch-gateway")
}
