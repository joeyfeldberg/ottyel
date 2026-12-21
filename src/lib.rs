pub mod app;
pub mod commands;
mod compare;
pub mod config;
pub mod domain;
mod findings;
pub mod ingest;
pub mod mcp;
pub mod preferences;
pub mod query;
pub mod store;
pub mod ui;

#[cfg(test)]
pub(crate) mod testing;

use anyhow::Result;
use clap::Parser;

pub async fn run() -> Result<()> {
    let cli = config::Cli::parse();
    app::run(cli).await
}
