//! A bounded time range, then one trace from it, then one record from that
//! trace, over the adapter contract (TEST-011 preparation). A surrogate: it
//! runs no agent orchestration core. Every adapter gets the same seeded rows,
//! and each step is compared with what was written. Adapter bounds (time
//! limits, response caps, query shapes) stay inside the adapters.

use crate::bbolt_server::BboltServer;
use crate::clickhouse::encode_data;
use crate::clickhouse_server::ClickHouseServer;
use crate::contract::{
    Adapter, BatchId, Call, Data, Page, RecordId, Row, Signal, StoredRow, TenantId, TraceId, Window,
};
use crate::harness::LokiHarness;
use crate::loki::Loki;
use crate::recovery::status_name;
use crate::suite::{log_rows, logical, same, span_rows, trace_of, Config};
use crate::victoriatraces_server::VictoriaTracesServer;
use anyhow::{bail, ensure, Context, Result};
use p1_bench::record::Corpus;
use serde::Serialize;
use serde_json::{json, Value as Json};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::time::Duration;
use tokio::time::{sleep, timeout, Instant};

/// Corpus owner and record count of the caller and of the other tenant. Record
/// and trace IDs collide across tenants; the other tenant also holds a third
/// span tree that the caller does not.
const OWNERS: [(&str, u64); 2] = [("a", 16), ("b", 24)];
/// Above every row written here, so a truncated reply is a failure.
const LIMIT: usize = 64;
const CASE_LIMIT: Duration = Duration::from_secs(120);

/// One returned row. `sha256` covers the whole typed record.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Record {
    pub id: String,
    pub time_ns: u64,
    pub sha256: String,
}

/// What one adapter returned for one signal. Equal for adapters given the same
/// seed and time base.
#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Chain {
    pub signal: Signal,
    /// Of the rows written for both tenants.
    pub input_sha256: String,
    pub time_range: Vec<Record>,
    pub trace_id: String,
    pub trace: Vec<Record>,
    pub record: Record,
    /// Lookups, each answered with an empty page.
    pub denied: Vec<&'static str>,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn records(rows: &[StoredRow]) -> Vec<Record> {
    rows.iter()
        .map(|row| Record {
            id: row.id.as_str().into(),
            time_ns: row.time_ns,
            sha256: hex(&Sha256::digest(encode_data(&row.data))),
        })
        .collect()
}

/// A page that had room for every match, holding exactly `written`.
fn exactly(page: Page, written: &[Row], step: &str) -> Result<Vec<StoredRow>> {
    ensure!(!page.truncated, "{step}: truncated");
    let rows = logical(page.rows);
    same(written, &rows).with_context(|| step.to_owned())?;
    Ok(rows)
}

fn denied(page: Page, lookup: &str) -> Result<()> {
    ensure!(
        page.rows.is_empty() && !page.truncated,
        "cross-tenant denial failed: {lookup} returned {} rows",
        page.rows.len()
    );
    Ok(())
}

fn traced(rows: &[Row], trace: TraceId) -> Result<Vec<Row>> {
    let mut found = Vec::new();
    for row in rows {
        if trace_of(row)? == trace {
            found.push(row.clone());
        }
    }
    Ok(found)
}

/// Refuse a time base that the fixture's times, or the end of its window, would
/// overflow. Touches no store.
fn check_time_base(config: &Config) -> Result<()> {
    let unbased = Config {
        time_base_ns: 0,
        ..config.clone()
    };
    let mut last = 0;
    for (owner, count) in OWNERS {
        for row in log_rows(&unbased, Corpus::default(), owner, count)? {
            if let Data::Log(log) = row.data {
                let record = log.record;
                last = last
                    .max(record.time_unix_nano)
                    .max(record.observed_time_unix_nano);
            }
        }
        for row in span_rows(&unbased, Corpus::default(), owner, count)? {
            if let Data::Span(span) = row.data {
                let span = span.span;
                last = span
                    .events
                    .iter()
                    .map(|event| event.time_unix_nano)
                    .fold(last.max(span.end_time_unix_nano), u64::max);
            }
        }
    }
    // The window ends one past the latest time.
    let largest = u64::MAX - last - 1;
    ensure!(
        config.time_base_ns <= largest,
        "time base {} ns is too large: the fixture's times fit only up to {largest} ns",
        config.time_base_ns
    );
    Ok(())
}

async fn chain<A: Adapter>(adapter: &A, config: &Config, signal: Signal) -> Result<Chain> {
    let rows = match signal {
        Signal::Logs => log_rows,
        Signal::Spans => span_rows,
    };
    let name = status_name(signal);
    let tenant = |who: &str| TenantId::new(format!("{}-{name}-{who}", config.namespace));
    let [own, other, empty] = [tenant("a")?, tenant("b")?, tenant("empty")?];
    let [(a, a_count), (b, b_count)] = OWNERS;
    let written = rows(config, Corpus::default(), a, a_count)?;
    let foreign = rows(config, Corpus::default(), b, b_count)?;

    // One window for every call, holding both tenants' rows.
    let times = || written.iter().chain(&foreign).map(|r| r.data.time_ns());
    let window = Window {
        start_ns: times().min().context("no rows")?,
        end_ns: times().max().context("no rows")? + 1,
    };

    let mut input = Sha256::new();
    for (tenant, batch) in [(&own, &written), (&other, &foreign)] {
        for row in batch {
            let data = encode_data(&row.data);
            input.update((data.len() as u64).to_be_bytes());
            input.update(row.id.as_str());
            input.update(data);
        }
        adapter
            .write(Call::new(tenant), &BatchId::new("chain")?, batch)
            .await
            .context("write")?;
    }
    // Both tenants must be visible, or an empty page below would prove nothing.
    for (tenant, batch) in [(&own, &written), (&other, &foreign)] {
        let started = Instant::now();
        loop {
            let page = adapter
                .time_range(Call::new(tenant), signal, window, LIMIT)
                .await
                .context("waiting for a write")?;
            if logical(page.rows).len() >= batch.len() {
                break;
            }
            ensure!(
                started.elapsed() <= config.settle_wait,
                "a write never became visible"
            );
            sleep(Duration::from_millis(100)).await;
        }
    }

    // Time range, then a trace seen in it, then a record seen in that trace.
    // The seed picks both, from what the adapter returned.
    let call = Call::new(&own);
    let page = adapter.time_range(call, signal, window, LIMIT).await?;
    let ranged = exactly(page, &written, "time range")?;
    let pick = |len: usize| (config.seed % len as u64) as usize;
    let picked = &ranged[pick(ranged.len())];
    let trace = trace_of(&Row {
        id: picked.id.clone(),
        data: picked.data.clone(),
    })?;
    let page = adapter.trace(call, signal, trace, window, LIMIT).await?;
    let in_trace = exactly(page, &traced(&written, trace)?, "trace")?;
    let id: RecordId = in_trace[pick(in_trace.len())].id.clone();
    let page = adapter.record(call, signal, &id, window, LIMIT).await?;
    let wanted: Vec<Row> = written.iter().filter(|r| r.id == id).cloned().collect();
    let record = exactly(page, &wanted, "record")?;

    // The same ID and trace in the other tenant are that tenant's own rows.
    let page = adapter
        .time_range(Call::new(&other), signal, window, LIMIT)
        .await?;
    exactly(page, &foreign, "other tenant's time range")?;

    // A record and a trace only the other tenant holds: it finds them, the
    // caller does not.
    let only = foreign.last().context("no foreign row")?;
    let only_trace = trace_of(only)?;
    ensure!(traced(&written, only_trace)?.is_empty(), "trace is shared");
    let theirs = Call::new(&other);
    let page = adapter
        .trace(theirs, signal, only_trace, window, LIMIT)
        .await?;
    exactly(page, &traced(&foreign, only_trace)?, "other tenant's trace")?;
    let page = adapter
        .record(theirs, signal, &only.id, window, LIMIT)
        .await?;
    exactly(page, std::slice::from_ref(only), "other tenant's record")?;
    denied(
        adapter
            .trace(call, signal, only_trace, window, LIMIT)
            .await?,
        "foreign trace",
    )?;
    denied(
        adapter
            .record(call, signal, &only.id, window, LIMIT)
            .await?,
        "foreign record",
    )?;
    // A tenant that wrote nothing gets nothing at any step.
    let none = Call::new(&empty);
    denied(
        adapter.time_range(none, signal, window, LIMIT).await?,
        "empty tenant time range",
    )?;
    denied(
        adapter.trace(none, signal, trace, window, LIMIT).await?,
        "empty tenant trace",
    )?;
    denied(
        adapter.record(none, signal, &id, window, LIMIT).await?,
        "empty tenant record",
    )?;

    Ok(Chain {
        signal,
        input_sha256: hex(&input.finalize()),
        time_range: records(&ranged),
        trace_id: hex(&trace.0),
        trace: records(&in_trace),
        record: records(&record).pop().context("no record")?,
        denied: vec![
            "foreign trace",
            "foreign record",
            "empty tenant time range",
            "empty tenant trace",
            "empty tenant record",
        ],
    })
}

/// One chain per signal the adapter declares.
pub async fn chains<A: Adapter>(adapter: &A, config: &Config) -> Result<Vec<Chain>> {
    let signals = adapter.declarations().signals;
    ensure!(!signals.is_empty(), "no signals declared");
    check_time_base(config)?;
    let mut found = Vec::new();
    for &signal in signals {
        let one = timeout(CASE_LIMIT, chain(adapter, config, signal))
            .await
            .context("case deadline")
            .and_then(|result| result)
            .with_context(|| status_name(signal))?;
        found.push(one);
    }
    Ok(found)
}

async fn report<A: Adapter>(adapter: &A, config: &Config) -> Result<Json> {
    Ok(json!({
        "evidence": "TEST-011 surrogate: adapter reads only, no agent orchestration core",
        "sync_attribution": "UNVERIFIED",
        "seed": config.seed,
        "time_base_ns": config.time_base_ns,
        "declarations": adapter.declarations(),
        "chains": chains(adapter, config).await?,
    }))
}

/// Start the pinned store in `directory` and report its chains.
pub async fn run(
    store: &str,
    binary: &Path,
    loki_config: Option<&Path>,
    directory: &Path,
    config: &Config,
) -> Result<Json> {
    check_time_base(config)?;
    match store {
        "loki" => {
            let loki_config = loki_config.context("Loki config required")?;
            let server = LokiHarness::start(binary, loki_config, directory).await?;
            report(&Loki::new(server.socket()), config).await
        }
        "clickhouse" => {
            let server = ClickHouseServer::start(binary, directory).await?;
            report(&server.adapter(), config).await
        }
        "bbolt" => {
            let server = BboltServer::start(binary, directory).await?;
            report(&server.adapter(), config).await
        }
        "victoriatraces" => {
            let server = VictoriaTracesServer::start(binary, directory).await?;
            report(&server.adapter(), config).await
        }
        other => bail!("unknown store {other}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controls::{Broken, Fault, SpansOnly};
    use crate::memory::Memory;

    fn config(namespace: &str, seed: u64) -> Config {
        Config {
            namespace: namespace.into(),
            seed,
            time_base_ns: 1_700_000_000_000_000_000,
            settle_wait: Duration::from_secs(5),
        }
    }

    /// Both signals, logs only, spans only and late visibility stand in for the
    /// pinned adapter choices.
    #[tokio::test]
    async fn adapter_choices_return_identical_typed_chains() {
        let full = chains(&Memory::default(), &config("full", 42))
            .await
            .unwrap();
        let [logs, spans] = &full[..] else {
            panic!("{full:?}");
        };
        assert_eq!((logs.time_range.len(), spans.time_range.len()), (16, 16));
        assert_eq!(spans.trace.len(), 8);
        assert!(spans.trace.contains(&spans.record));

        let logs_only = chains(&Memory::minimal(), &config("logs", 42))
            .await
            .unwrap();
        assert_eq!(logs_only, std::slice::from_ref(logs));
        let memory = Memory::default();
        let spans_only = chains(&SpansOnly(&memory), &config("spans", 42))
            .await
            .unwrap();
        assert_eq!(spans_only, std::slice::from_ref(spans));
        let late = Memory::lagging(Duration::from_millis(200));
        assert_eq!(chains(&late, &config("late", 42)).await.unwrap(), full);
    }

    #[tokio::test]
    async fn the_seed_changes_the_inputs() {
        let first = chains(&Memory::default(), &config("one", 42))
            .await
            .unwrap();
        let second = chains(&Memory::default(), &config("two", 43))
            .await
            .unwrap();
        for (a, b) in first.iter().zip(&second) {
            assert_ne!(a.input_sha256, b.input_sha256);
            assert_ne!(a.record, b.record);
        }
    }

    #[tokio::test]
    async fn a_time_base_is_refused_only_when_the_fixture_cannot_fit() {
        // The latest fixture time is the end of span 24 of seed 42.
        let last = 42 * 1_000_000 + 24 * 10_000 + 500 + 24;
        let edge = |time_base_ns| Config {
            time_base_ns,
            ..config("edge", 42)
        };
        let largest = u64::MAX - last - 1;

        let found = chains(&Memory::default(), &edge(largest)).await.unwrap();
        assert_eq!(found.len(), 2);

        let memory = Memory::default();
        let error = chains(&memory, &edge(largest + 1)).await.unwrap_err();
        assert!(error.to_string().contains("too large"), "{error:#}");
        let tenant = TenantId::new("edge-logs-a").unwrap();
        let everything = Window {
            start_ns: 0,
            end_ns: u64::MAX,
        };
        let page = memory
            .time_range(Call::new(&tenant), Signal::Logs, everything, LIMIT)
            .await
            .unwrap();
        assert!(page.rows.is_empty(), "wrote before refusing");

        // Refused before any store is started or its directory made.
        let directory = std::env::temp_dir().join(format!("obs-tr-{}", std::process::id()));
        let missing = Path::new("no-such-binary");
        let error = run("clickhouse", missing, None, &directory, &edge(u64::MAX))
            .await
            .unwrap_err();
        assert!(error.to_string().contains("too large"), "{error:#}");
        assert!(!directory.exists());
    }

    #[tokio::test]
    async fn an_adapter_that_drops_the_tenant_filter_fails() {
        let memory = Memory::default();
        let broken = Broken::new(&memory, Fault::DropsTenantFilter);
        assert!(chains(&broken, &config("leak", 42)).await.is_err());
    }
}
