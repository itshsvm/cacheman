use clap::Parser;
use std::path::PathBuf;

#[derive(Clone, Debug, Parser)]
#[command(name = "cacheman", version, about = "Cacheman async cache server")]
pub struct Config {
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,
    #[arg(short, long, default_value_t = 6380)]
    pub port: u16,
    #[arg(long, default_value = "data/cacheman.aof")]
    pub aof: PathBuf,
    #[arg(long, default_value_t = 64)]
    pub max_memory_mb: usize,
    #[arg(long, env = "CACHEMAN_PASSWORD")]
    pub password: Option<String>,
    #[arg(long)]
    pub tls_cert: Option<PathBuf>,
    #[arg(long)]
    pub tls_key: Option<PathBuf>,
    #[arg(long, default_value_t = 5)]
    pub maintenance_seconds: u64,
    /// Cacheman-to-Cacheman upstream for experimental full-sync replication.
    #[arg(long)]
    pub replica_of: Option<String>,
}
