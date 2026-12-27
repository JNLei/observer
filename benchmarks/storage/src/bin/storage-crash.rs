//! The bounded process-crash trial of [`storage_bench::process_crash`]. Run it
//! through `scripts/bench-crash.sh`, which verifies the pinned binaries first.

use anyhow::{bail, ensure, Result};
use std::path::PathBuf;
use storage_bench::process_crash::{self, Binaries};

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
    let passed = process_crash::run(&binaries, &out).await?;
    ensure!(passed, "not passed; see {}", out.display());
    Ok(())
}
