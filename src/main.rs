use std::{env, path::PathBuf};

use anyhow::Result;
use clap::Parser;
use diagstream::{config::RuntimeConfig, run_agent};

#[derive(Parser, Debug)]
#[command(name = "windows-health-agent")]
#[command(about = "Streams host health metrics to Kafka")]
struct Args {
    /// Optional TOML config file. Environment variables override file values.
    #[arg(long, env = "AGENT_CONFIG")]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string()))
        .init();

    let args = Args::parse();
    let cfg = RuntimeConfig::load(args.config)?;

    run_agent(cfg).await
}
