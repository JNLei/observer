//! p1-bench: generator, durable recording sink and reconciler for the P1
//! Collector comparison rig. One binary, three subcommands, no Observer product
//! code. Loopback and temporary directories only.

mod gen;
mod registry;
mod routes;
mod sink;

use p1_bench::{reconcile, record, wire};

use anyhow::{anyhow, bail, Result};
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::time::Duration;

fn parse_args() -> Result<(String, HashMap<String, Vec<String>>)> {
    let mut it = std::env::args().skip(1);
    let command = it
        .next()
        .ok_or_else(|| anyhow!("usage: p1-bench <gen|sink|reconcile> [--flag value]..."))?;
    let mut flags: HashMap<String, Vec<String>> = HashMap::new();
    let mut current: Option<String> = None;
    for arg in it {
        if let Some(rest) = arg.strip_prefix("--") {
            if let Some((k, v)) = rest.split_once('=') {
                flags.entry(k.to_string()).or_default().push(v.to_string());
                current = None;
            } else {
                current = Some(rest.to_string());
                flags.entry(rest.to_string()).or_default();
            }
        } else if let Some(k) = current.take() {
            flags.entry(k).or_default().push(arg);
        } else {
            bail!("unexpected positional argument {arg}");
        }
    }
    Ok((command, flags))
}

fn one(flags: &HashMap<String, Vec<String>>, key: &str) -> Option<String> {
    flags.get(key).and_then(|v| v.last().cloned())
}

fn required(flags: &HashMap<String, Vec<String>>, key: &str) -> Result<String> {
    one(flags, key).ok_or_else(|| anyhow!("missing --{key}"))
}

fn parse<T: std::str::FromStr>(
    flags: &HashMap<String, Vec<String>>,
    key: &str,
    default: T,
) -> Result<T> {
    match one(flags, key) {
        Some(v) => v.parse().map_err(|_| anyhow!("invalid --{key} value {v}")),
        None => Ok(default),
    }
}

/// A positive-count switch of `gen`. Naming it without a value is an error:
/// falling back to 1 would send other sequences than the scenario asked for.
fn count_switch(flags: &HashMap<String, Vec<String>>, key: &str) -> Result<u64> {
    if flags.get(key).is_some_and(Vec::is_empty) {
        bail!("--{key} needs a value");
    }
    parse(flags, key, 1u64)
}

/// The corpus variant, which `gen` and `reconcile` must be given alike.
fn corpus(flags: &HashMap<String, Vec<String>>) -> Result<record::Corpus> {
    Ok(record::Corpus {
        plain_body: parse(flags, "plain-body", false)?,
        nested_secret: parse(flags, "nested-secret", false)?,
        sparse_fields: parse(flags, "sparse-fields", false)?,
    })
}

/// `--attempt-registry --max-handle-ms N` turns the sink's attempt registry on.
/// Either flag alone is an error: a silently ignored one would weaken evidence.
fn attempt_registry(flags: &HashMap<String, Vec<String>>) -> Result<Option<Duration>> {
    match (flags.get("attempt-registry"), flags.get("max-handle-ms")) {
        (None, None) => Ok(None),
        (None, Some(_)) => bail!("--max-handle-ms requires --attempt-registry"),
        (Some(v), _) if !v.is_empty() => bail!("--attempt-registry takes no value"),
        (Some(_), _) => {
            let ms: NonZeroU32 = required(flags, "max-handle-ms")?
                .parse()
                .map_err(|_| anyhow!("--max-handle-ms must be a positive integer"))?;
            Ok(Some(Duration::from_millis(ms.get().into())))
        }
    }
}

/// `--routes` turns sink routes on and `--arrivals` turns arrival rows on. Both
/// need `--trust-stamps`, so neither ever keys on a client's tenant claim.
fn stamped_switch(flags: &HashMap<String, Vec<String>>, name: &str) -> Result<bool> {
    match flags.get(name) {
        None => Ok(false),
        Some(v) if !v.is_empty() => bail!("--{name} takes no value"),
        Some(_) if !flags.contains_key("trust-stamps") => {
            bail!("--{name} requires --trust-stamps")
        }
        Some(_) => Ok(true),
    }
}

fn main() -> Result<()> {
    let (command, flags) = parse_args()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    match command.as_str() {
        "gen" => runtime.block_on(gen::run(gen::GenArgs {
            run: required(&flags, "run")?,
            seed: parse(&flags, "seed", 0u64)?,
            arm: required(&flags, "arm")?,
            tenant: required(&flags, "tenant")?,
            signal: required(&flags, "signal")?,
            records: parse(&flags, "records", 1u64)?,
            batch: parse(&flags, "batch", 100usize)?,
            endpoint: required(&flags, "endpoint")?,
            ledger: PathBuf::from(required(&flags, "ledger")?),
            token: one(&flags, "token"),
            concurrency: parse(&flags, "concurrency", 4usize)?,
            rate: one(&flags, "rate")
                .map(|v| v.parse::<f64>().map_err(|e| anyhow!("invalid --rate: {e}")))
                .transpose()?,
            gzip: parse(&flags, "gzip", false)?,
            first_seq: count_switch(&flags, "first-seq")?,
            copies: count_switch(&flags, "copies")?,
            corpus: corpus(&flags)?,
            summary: parse(&flags, "summary", false)?,
        })),
        "sink" => runtime.block_on(sink::run(sink::SinkArgs {
            db: PathBuf::from(required(&flags, "db")?),
            listen: required(&flags, "listen")?,
            control: required(&flags, "control")?,
            mode: one(&flags, "mode").unwrap_or_else(|| "ok".to_string()),
            run: required(&flags, "run")?,
            tenant_a: one(&flags, "tenant-a"),
            tenant_b: one(&flags, "tenant-b"),
            reject_modulus: parse(&flags, "reject-modulus", 0u64)?,
            trust_stamps: flags.contains_key("trust-stamps"),
            attempt_registry: attempt_registry(&flags)?,
            routes: stamped_switch(&flags, "routes")?,
            arrivals: stamped_switch(&flags, "arrivals")?,
        })),
        "reconcile" => {
            let seed: u64 = parse(&flags, "seed", 0)?;
            let arm = required(&flags, "arm")?;
            let run = required(&flags, "run")?;
            let output = required(&flags, "output")?;
            let ledger_files = flags.get("ledger").cloned().unwrap_or_default();
            if ledger_files.is_empty() {
                bail!("reconcile requires at least one --ledger path");
            }
            let mut intents = Vec::new();
            let mut results = Vec::new();
            for path in &ledger_files {
                let text = std::fs::read_to_string(path)
                    .map_err(|e| anyhow!("reading ledger {path}: {e}"))?;
                for line in text.lines() {
                    let line = line.trim();
                    if line.is_empty() {
                        continue;
                    }
                    let doc: serde_json::Value = serde_json::from_str(line)
                        .map_err(|e| anyhow!("parsing ledger line in {path}: {e}"))?;
                    let kind = doc.get("kind").and_then(|k| k.as_str()).unwrap_or("");
                    match kind {
                        "intent" => intents.push(reconcile::Intent {
                            tenant: doc["tenant"].as_str().unwrap_or("").to_string(),
                            signal: doc["signal"].as_str().unwrap_or("").to_string(),
                            first_seq: doc["first_seq"].as_u64().unwrap_or(0),
                            last_seq: doc["last_seq"].as_u64().unwrap_or(0),
                        }),
                        "result" => results.push(reconcile::ResultLine {
                            tenant: doc["tenant"].as_str().unwrap_or("").to_string(),
                            signal: doc["signal"].as_str().unwrap_or("").to_string(),
                            first_seq: doc["first_seq"].as_u64().unwrap_or(0),
                            last_seq: doc["last_seq"].as_u64().unwrap_or(0),
                            http_status: doc["http_status"].as_u64().unwrap_or(0) as u16,
                            rejected: doc["rejected"].as_u64().unwrap_or(0) as usize,
                            outcome: doc["outcome"].as_str().unwrap_or("unknown").to_string(),
                        }),
                        other => bail!("unknown ledger line kind {other:?} in {path}"),
                    }
                }
            }
            let db_path = required(&flags, "db")?;
            let conn = rusqlite::Connection::open_with_flags(
                &db_path,
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )
            .map_err(|e| anyhow!("opening sink db {db_path}: {e}"))?;
            let mut stmt = conn
                .prepare("SELECT tenant, signal, seq, run, record_id, content FROM deliveries ORDER BY id")
                .map_err(|e| anyhow!("querying sink db: {e}"))?;
            let deliveries = stmt
                .query_map([], |row| {
                    Ok(reconcile::Delivery {
                        tenant: row.get(0)?,
                        signal: row.get(1)?,
                        seq: row.get::<_, i64>(2)? as u64,
                        run: row.get(3)?,
                        record_id: row.get(4)?,
                        content: row.get(5)?,
                    })
                })
                .map_err(|e| anyhow!("reading sink db: {e}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| anyhow!("reading sink db rows: {e}"))?;
            let mut stmt = conn
                .prepare("SELECT tenant, signal, seq FROM rejections ORDER BY tenant, signal, seq")
                .map_err(|e| anyhow!("querying sink rejections: {e}"))?;
            let rejections = stmt
                .query_map([], |row| {
                    Ok(reconcile::Rejection {
                        tenant: row.get(0)?,
                        signal: row.get(1)?,
                        seq: row.get::<_, i64>(2)? as u64,
                    })
                })
                .map_err(|e| anyhow!("reading sink rejections: {e}"))?
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| anyhow!("reading sink rejections rows: {e}"))?;
            let verdict = reconcile::reconcile(
                seed,
                &arm,
                &run,
                &intents,
                &results,
                &deliveries,
                &rejections,
                corpus(&flags)?,
            );
            let out = serde_json::to_string_pretty(&verdict)?;
            std::fs::write(&output, format!("{out}\n"))?;
            println!("{out}");
            Ok(())
        }
        other => bail!("unknown command {other}"),
    }
}
