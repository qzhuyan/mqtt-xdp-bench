mod config;
mod engine;
mod mqtt;
mod scheduler;
mod session;
mod stats;
mod xdp;

use anyhow::Result;
use clap::Parser;
use std::{
    process::ExitCode,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

fn main() -> Result<ExitCode> {
    let cfg = config::Config::new(config::Args::parse())?;
    let signals = Arc::new(AtomicUsize::new(0));
    let interrupt = signals.clone();
    ctrlc::set_handler(move || {
        interrupt.fetch_add(1, Ordering::Relaxed);
    })?;
    let (stats, interrupted) = engine::run(&cfg, &signals)?;
    Ok(if interrupted {
        ExitCode::from(130)
    } else if stats.errors > 0 {
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    })
}
