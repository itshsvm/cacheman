use anyhow::Result;
use clap::Parser;
use tracing_subscriber::EnvFilter;

mod aof;
mod config;
mod protocol;
mod server;
mod store;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::try_from_default_env().unwrap_or_else(|_| "cacheman=info".into()))
        .init();
    let cfg = config::Config::parse();
    server::run(cfg).await
}
