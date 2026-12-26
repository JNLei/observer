//! Runs one cell of TEST-064, or its midnight kill test, and writes the report
//! as one line of JSON.

use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;
use std::path::PathBuf;
use storage_bench::clickhouse_server::MEMORY_LIMIT;
use storage_bench::contract::Signal;
use storage_bench::layout::{self, CellConfig, Layout, MidnightConfig};

const USAGE: &str = "usage: storage-layout cell|midnight --bin <clickhouse> --signal logs|spans \
                     --layout l1|l2|l3|l4 --out <report.json> \
                     [cell: --rows <n> --repeat <n> --queries <n> --small-inserts <n> \
                     --replay yes|no --codec <codec> --memory <bytes>] [midnight: --kills <n>] \
                     [--seed <n>]";

#[tokio::main]
async fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let mode = args.next().context(USAGE)?;
    let mut flags = BTreeMap::new();
    while let Some(flag) = args.next() {
        flags.insert(flag, args.next().context(USAGE)?);
    }
    let text = |name: &str| flags.get(name).context(USAGE);
    let number = |name: &str, otherwise: u64| -> Result<u64> {
        flags.get(name).map_or(Ok(otherwise), |v| {
            v.parse().with_context(|| format!("{name} {v}"))
        })
    };
    let binary = PathBuf::from(text("--bin")?);
    let signal = match text("--signal")?.as_str() {
        "logs" => Signal::Logs,
        "spans" => Signal::Spans,
        _ => bail!(USAGE),
    };
    let layout = Layout::parse(text("--layout")?).context(USAGE)?;
    let out = PathBuf::from(text("--out")?);
    let directory = std::env::temp_dir().join(format!("obs-ly-{}", std::process::id()));
    let seed = number("--seed", 42)?;
    let server_directory = directory.clone();
    let report = match mode.as_str() {
        "cell" => {
            layout::cell(CellConfig {
                binary,
                directory,
                signal,
                layout,
                rows: number("--rows", 4_000_000)?,
                repeat: number("--repeat", 0)?,
                seed,
                queries: number("--queries", 1000)?,
                small_inserts: number("--small-inserts", 5000)?,
                replay: flags.get("--replay").is_some_and(|v| v == "yes"),
                codec: flags.get("--codec").cloned(),
                memory: number("--memory", MEMORY_LIMIT)?,
            })
            .await
        }
        "midnight" => {
            layout::midnight(MidnightConfig {
                binary,
                directory,
                signal,
                layout,
                seed,
                kills: number("--kills", 60)?,
            })
            .await
        }
        _ => bail!(USAGE),
    };
    // A failed run leaves its server's data; keep the end of its error log
    // here and remove the rest, so that one layout is on disk at a time.
    let report = report.inspect_err(|_| {
        let log = std::fs::read_to_string(server_directory.join("error.log"));
        let lines: Vec<&str> = log.as_deref().unwrap_or("").lines().collect();
        for line in &lines[lines.len().saturating_sub(20)..] {
            eprintln!("server: {line}");
        }
        let _ = std::fs::remove_dir_all(&server_directory);
    })?;
    std::fs::write(&out, format!("{report}\n"))?;
    Ok(())
}
