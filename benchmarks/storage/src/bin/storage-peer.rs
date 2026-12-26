//! `storage-peer`: the exploratory OpenObserve peer run. See
//! `scripts/bench-peer.sh`.

use anyhow::{bail, Context, Result};
use std::path::PathBuf;
use storage_bench::peer::{self, Plan};

const USAGE: &str = "usage: storage-peer --clickhouse <bin> --openobserve <bin> --out <dir> \
                     [--trials 3] [--rate 500] [--seconds 60] [--burst 8000]";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1).peekable();
    // The candidate side of a run, started by the runner itself.
    if args.peek().is_some_and(|a| a == "observer-child") {
        return peer::observer_child().await;
    }
    let (mut clickhouse, mut openobserve, mut out) = (None, None, None);
    let (mut trials, mut rate, mut seconds, mut burst) = (3, 500, 60, 8000);
    while let Some(flag) = args.next() {
        let value = args.next().context(USAGE)?;
        match flag.as_str() {
            "--clickhouse" => clickhouse = Some(PathBuf::from(value)),
            "--openobserve" => openobserve = Some(PathBuf::from(value)),
            "--out" => out = Some(PathBuf::from(value)),
            "--trials" => trials = value.parse()?,
            "--rate" => rate = value.parse()?,
            "--seconds" => seconds = value.parse()?,
            "--burst" => burst = value.parse()?,
            _ => bail!("unknown argument {flag}; {USAGE}"),
        }
    }
    let (Some(clickhouse), Some(openobserve), Some(out)) = (clickhouse, openobserve, out) else {
        bail!(USAGE);
    };
    peer::run(Plan {
        clickhouse,
        openobserve,
        out,
        trials,
        rate,
        seconds,
        burst,
    })
    .await
}
