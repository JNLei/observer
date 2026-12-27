//! The bounded process-crash trial of [`storage_bench::process_crash`]. Run it
//! through `scripts/bench-crash.sh`, which verifies the pinned binaries first.

use anyhow::{bail, ensure, Result};
use std::path::PathBuf;
use storage_bench::process_crash::{self, Binaries};
use tokio::signal::unix::{signal, SignalKind};

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<PathBuf> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let Ok([loki, loki_config, clickhouse, victoriatraces, out]) = <[PathBuf; 5]>::try_from(args)
    else {
        bail!(
            "usage: storage-crash <loki> <loki.yaml> <clickhouse> <victoria-traces> <report.json>"
        );
    };
    let binaries = Binaries {
        loki,
        loki_config,
        clickhouse,
        victoriatraces,
    };
    // Cancelled from outside, drop the run: each store's `Drop` then kills and
    // reaps the child it owns. SIGKILL of this process still leaves it.
    let mut terminate = signal(SignalKind::terminate())?;
    let mut interrupt = signal(SignalKind::interrupt())?;
    let passed = tokio::select! {
        passed = process_crash::run(&binaries, &out) => passed?,
        _ = terminate.recv() => bail!("cancelled by SIGTERM"),
        _ = interrupt.recv() => bail!("cancelled by SIGINT"),
    };
    ensure!(passed, "not passed; see {}", out.display());
    Ok(())
}
