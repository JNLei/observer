//! What the shared suite cannot show about the bbolt arm: kills while writes are
//! in flight, and the process-crash bar of acknowledge, kill, reopen, compare
//! and only then replay.
//!
//! A killed process leaves the operating system's cache intact, so nothing here
//! says anything about host, power or disk failure, or about sync order.

use crate::bbolt::{signal_name, Bbolt};
use crate::bbolt_server::BboltServer;
use crate::clickhouse_proofs::Proof;
use crate::contract::{
    Adapter, BatchId, Call, Data, RecordId, Row, Signal, StoreError, StoredRow, TenantId, TraceId,
    Window,
};
use crate::controls::{Broken, Fault};
use crate::process_crash::{self, Process, Trial};
use crate::suite::{log_rows, same, span_rows, Config};
use anyhow::{ensure, Context, Result};
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue};
use p1_bench::record::Corpus;
use serde_json::{json, Value as Json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const KILLS: u32 = 30;
const KILL_BUDGET: Duration = Duration::from_secs(120);
/// Rows of one batch written under load.
const ROWS: u64 = 8;
/// Batches read at once; their rows fit one page.
const CHUNK: usize = 100;
const SIGNALS: [Signal; 2] = [Signal::Logs, Signal::Spans];
const OWNERS: [&str; 2] = ["a", "b"];
const ROUNDS: u32 = 3;
const HOUR_NS: u64 = 3_600_000_000_000;
const TIME_BASE_NS: u64 = 1_700_000_000_000_000_000;

impl Process for BboltServer {
    fn kill(&mut self) -> Result<()> {
        self.kill()
    }
    async fn spawn(&mut self) -> Result<()> {
        self.spawn().await
    }
}

fn config(namespace: &str) -> Config {
    Config {
        namespace: namespace.into(),
        seed: 42,
        time_base_ns: TIME_BASE_NS,
        settle_wait: Duration::ZERO,
    }
}

/// One writer's records: one tenant and signal. Every stream uses the same
/// record IDs, trace IDs and times, and both tenants the same batch IDs; only
/// the body or span name says whose a row is.
#[derive(Clone)]
struct Stream {
    owner: &'static str,
    signal: Signal,
    tenant: TenantId,
    template: Vec<Row>,
}

impl Stream {
    fn all() -> Result<Vec<Stream>> {
        let config = config("load");
        let mut streams = Vec::new();
        for signal in SIGNALS {
            for owner in OWNERS {
                let rows = match signal {
                    Signal::Logs => log_rows,
                    Signal::Spans => span_rows,
                };
                streams.push(Stream {
                    owner,
                    signal,
                    tenant: TenantId::new(format!("load-{owner}"))?,
                    template: rows(&config, Corpus::default(), owner, ROWS)?,
                });
            }
        }
        Ok(streams)
    }

    fn time(n: u64) -> u64 {
        TIME_BASE_NS + n * 1000
    }

    fn trace(n: u64) -> TraceId {
        TraceId((u128::from(n) + 1).to_be_bytes())
    }

    /// Batch `n`, the same each time it is asked for.
    fn batch(&self, n: u64) -> Result<(BatchId, Vec<Row>)> {
        let mut rows = self.template.clone();
        for (i, row) in rows.iter_mut().enumerate() {
            let time = Self::time(n) + i as u64;
            let label = format!("{}-{n}-{i}", self.owner);
            row.id = RecordId::new(format!("k{n}-{i}"))?;
            match &mut row.data {
                Data::Log(log) => {
                    log.record.time_unix_nano = time;
                    log.record.observed_time_unix_nano = time;
                    log.record.trace_id = Self::trace(n).0.to_vec();
                    log.record.body = Some(AnyValue {
                        value: Some(Any::StringValue(label)),
                    });
                }
                Data::Span(span) => {
                    span.span.start_time_unix_nano = time;
                    span.span.end_time_unix_nano = time + 500;
                    span.span.trace_id = Self::trace(n).0.to_vec();
                    span.span.name = label;
                }
            }
        }
        let id = BatchId::new(format!("{}-{n}", signal_name(self.signal)))?;
        Ok((id, rows))
    }
}

/// What the store holds of a batch: all of it once, or nothing.
#[derive(Clone, Copy, Debug, PartialEq)]
enum State {
    Whole,
    Absent,
}

fn state(expected: &[Row], found: &[StoredRow], what: &str) -> Result<State> {
    if found.is_empty() {
        return Ok(State::Absent);
    }
    same(expected, found).with_context(|| format!("{what} is not the whole batch once"))?;
    Ok(State::Whole)
}

/// Read batches `numbers`, which are consecutive, by time, then each by trace
/// and record. Fails on a partial batch, a repeated row, a row that is not this
/// stream's, a disagreement between the reads, or an acknowledged batch that is
/// not there. Rows are compared before any repeat is collapsed.
async fn verify<A: Adapter>(
    adapter: &A,
    stream: &Stream,
    numbers: &[(u64, bool)],
) -> Result<Vec<State>> {
    let mut states = Vec::new();
    for chunk in numbers.chunks(CHUNK) {
        let (Some(first), Some(last)) = (chunk.first(), chunk.last()) else {
            continue;
        };
        let window = Window {
            start_ns: Stream::time(first.0),
            end_ns: Stream::time(last.0 + 1),
        };
        let limit = CHUNK * ROWS as usize;
        let call = Call::new(&stream.tenant);
        let page = adapter
            .time_range(call, stream.signal, window, limit)
            .await?;
        ensure!(!page.truncated, "more rows than were written");
        let mut claimed = 0;
        for &(n, acknowledged) in chunk {
            let (_, rows) = stream.batch(n)?;
            let found: Vec<StoredRow> = page
                .rows
                .iter()
                .filter(|r| (Stream::time(n)..Stream::time(n + 1)).contains(&r.time_ns))
                .cloned()
                .collect();
            claimed += found.len();
            let what = format!("{} {} batch {n}", stream.owner, signal_name(stream.signal));
            let by_time = state(&rows, &found, &what)?;
            let traced = adapter
                .trace(call, stream.signal, Stream::trace(n), window, limit)
                .await?;
            ensure!(
                state(&rows, &traced.rows, &what)? == by_time,
                "{what}: the trace read disagrees with the time read"
            );
            let one = adapter
                .record(call, stream.signal, &rows[0].id, window, limit)
                .await?;
            ensure!(
                state(&rows[..1], &one.rows, &what)? == by_time,
                "{what}: the record read disagrees with the time read"
            );
            ensure!(
                !acknowledged || by_time == State::Whole,
                "{what} was acknowledged and is missing"
            );
            states.push(by_time);
        }
        ensure!(claimed == page.rows.len(), "rows that no batch wrote");
    }
    Ok(states)
}

/// One writer's tries of one round: batch number and the reply.
type Tries = Vec<(u64, Result<(), StoreError>)>;

#[derive(Default)]
struct Tally {
    kills: u32,
    kills_with_a_write_in_flight: u32,
    acknowledged: u64,
    unacknowledged_sent: u64,
    unacknowledged_not_sent: u64,
    unacknowledged_stored_before_replay: u64,
    unacknowledged_absent_before_replay: u64,
    acknowledged_replayed: u64,
    checks_passed: u32,
    rows_at_end: u64,
}

impl Tally {
    fn json(&self) -> Json {
        json!({
            "kills": self.kills,
            "kills_with_a_write_in_flight": self.kills_with_a_write_in_flight,
            "batches_acknowledged": self.acknowledged,
            "unacknowledged_sent_without_a_reply": self.unacknowledged_sent,
            "unacknowledged_never_sent": self.unacknowledged_not_sent,
            "unacknowledged_whole_before_replay": self.unacknowledged_stored_before_replay,
            "unacknowledged_absent_before_replay": self.unacknowledged_absent_before_replay,
            "acknowledged_batches_replayed_as_known": self.acknowledged_replayed,
            "offline_checks_passed": self.checks_passed,
            "rows_at_end": self.rows_at_end,
            "rows_per_batch": ROWS,
        })
    }
}

/// Four callers write, two tenants times two signals, and the process is killed
/// at a different point each round. bbolt lets one transaction write at a time,
/// so this is not evidence about parallel commits.
async fn under_load(server: &mut BboltServer, tally: &mut Tally) -> Result<()> {
    let streams = Stream::all()?;
    let mut next = vec![1_u64; streams.len()];
    let started = Instant::now();
    while tally.kills < KILLS {
        ensure!(started.elapsed() < KILL_BUDGET, "the kill budget ran out");
        let adapter = Arc::new(server.adapter());
        let mut writers = JoinSet::new();
        for (index, stream) in streams.iter().cloned().enumerate() {
            let adapter = adapter.clone();
            let mut n = next[index];
            writers.spawn(async move {
                let mut tries: Tries = Vec::new();
                loop {
                    let (batch, rows) = stream.batch(n)?;
                    let written = adapter
                        .write(Call::new(&stream.tenant), &batch, &rows)
                        .await;
                    let stop = written.is_err();
                    tries.push((n, written));
                    n += 1;
                    if stop {
                        return anyhow::Ok((index, tries));
                    }
                }
            });
        }
        sleep(Duration::from_millis(
            40 + u64::from(tally.kills) * 37 % 160,
        ))
        .await;
        server.kill()?;
        tally.kills += 1;
        let mut round = vec![Tries::new(); streams.len()];
        while let Some(done) = writers.join_next().await {
            let (index, tries) = done??;
            round[index] = tries;
        }
        server.check().context("offline check after a kill")?;
        tally.checks_passed += 1;
        server.spawn().await?;

        let adapter = server.adapter();
        let mut in_flight = false;
        for (index, stream) in streams.iter().enumerate() {
            let tries = &round[index];
            for (n, reply) in tries {
                match reply {
                    Ok(()) => tally.acknowledged += 1,
                    Err(StoreError::Indeterminate(_)) => {
                        in_flight = true;
                        tally.unacknowledged_sent += 1;
                    }
                    Err(StoreError::Unavailable(_)) => tally.unacknowledged_not_sent += 1,
                    Err(error) => anyhow::bail!("batch {n}: {error}"),
                }
            }
            let numbers: Vec<(u64, bool)> =
                tries.iter().map(|(n, reply)| (*n, reply.is_ok())).collect();
            // Compared before anything is written again.
            let before = verify(&adapter, stream, &numbers)
                .await
                .context("before replay")?;
            for (&(n, acknowledged), before) in numbers.iter().zip(before) {
                if acknowledged {
                    continue;
                }
                let stored = before == State::Whole;
                tally.unacknowledged_stored_before_replay += u64::from(stored);
                tally.unacknowledged_absent_before_replay += u64::from(!stored);
                let (batch, rows) = stream.batch(n)?;
                let known = adapter
                    .write_reporting(Call::new(&stream.tenant), &batch, &rows)
                    .await
                    .context("replay")?;
                ensure!(
                    known == stored,
                    "batch {n}: rows {before:?} but its marker says known = {known}"
                );
            }
            if let Some(&(n, _)) = numbers.iter().rev().find(|(_, acked)| *acked) {
                let (batch, rows) = stream.batch(n)?;
                let known = adapter
                    .write_reporting(Call::new(&stream.tenant), &batch, &rows)
                    .await
                    .context("replay of an acknowledged batch")?;
                ensure!(known, "acknowledged batch {n} has no marker");
                tally.acknowledged_replayed += 1;
            }
            let all: Vec<(u64, bool)> = numbers.iter().map(|&(n, _)| (n, true)).collect();
            verify(&adapter, stream, &all)
                .await
                .context("after replay")?;
            next[index] = tries.last().map_or(next[index], |(n, _)| n + 1);
        }
        tally.kills_with_a_write_in_flight += u32::from(in_flight);
    }

    // Everything again, then every tenant's rows in the file.
    let adapter = server.adapter();
    let mut expected = 0;
    for (stream, next) in streams.iter().zip(&next) {
        let all: Vec<(u64, bool)> = (1..*next).map(|n| (n, true)).collect();
        verify(&adapter, stream, &all).await.context("at the end")?;
        expected += all.len() as u64 * ROWS;
    }
    server.kill()?;
    tally.rows_at_end = server.check().context("offline check at the end")?;
    tally.checks_passed += 1;
    ensure!(
        tally.rows_at_end == expected,
        "the file holds {} rows, {expected} were written",
        tally.rows_at_end
    );
    ensure!(
        tally.kills_with_a_write_in_flight > 0 && tally.acknowledged > 0,
        "no kill landed with a write in flight"
    );
    Ok(())
}

/// Acknowledge four batches alternating between two tenants, kill, reopen and
/// compare with no write or read in between (the shared Item 13 trial), then
/// replay the four batches under their IDs and compare again.
async fn acknowledged_round(
    server: &mut BboltServer,
    signal: Signal,
    config: &Config,
    trial: &mut Trial,
) -> Result<()> {
    let adapter: Bbolt = server.adapter();
    process_crash::trial(&adapter, server, signal, config, trial).await?;

    let mut tenants = Vec::new();
    for owner in process_crash::OWNERS {
        let tenant = TenantId::new(format!("{}-{owner}", config.namespace))?;
        tenants.push((tenant, process_crash::rows(config, signal, owner)?));
    }
    let size = process_crash::BATCH;
    let mut batch = 0;
    for start in [0, size] {
        for (tenant, written) in &tenants {
            batch += 1;
            let id = BatchId::new(format!("b{batch}"))?;
            let known = adapter
                .write_reporting(Call::new(tenant), &id, &written[start..start + size])
                .await
                .context("replay")?;
            ensure!(known, "replayed batch {batch} was not known");
        }
    }
    let window = Window {
        start_ns: config.time_base_ns.saturating_sub(HOUR_NS),
        end_ns: config.time_base_ns.saturating_add(HOUR_NS / 2),
    };
    let mut expected = 0;
    for (tenant, written) in &tenants {
        let page = adapter
            .time_range(Call::new(tenant), signal, window, 1000)
            .await?;
        ensure!(!page.truncated, "truncated after replay");
        same(written, &page.rows).context("after replay")?;
        expected += written.len() as u64;
    }
    server.kill()?;
    let rows = server.check()?;
    ensure!(rows == expected, "{rows} rows in the file, not {expected}");
    Ok(())
}

async fn acknowledged(
    binary: &Path,
    base: &Path,
    rounds: &mut Vec<Json>,
    settings: &mut Json,
) -> Result<()> {
    for round in 1..=ROUNDS {
        for signal in SIGNALS {
            let name = signal_name(signal);
            let directory = beside(base, &format!("a{round}{name}"));
            let mut server = BboltServer::start(binary, &directory).await?;
            *settings = server.settings().clone();
            let mut trial = Trial::default();
            let config = config(&format!("ack{round}-{name}"));
            let ran = acknowledged_round(&mut server, signal, &config, &mut trial).await;
            let mut record = serde_json::to_value(&trial)?;
            record["arm"] = format!("bbolt-{name}").into();
            record["round"] = round.into();
            record["replay_verified"] = ran.is_ok().into();
            record["failure"] = json!(ran.as_ref().err().map(|e| format!("{e:#}")));
            record["evidence"] =
                json!({"settings": server.settings(), "sync_events": "not observed"});
            rounds.push(record);
            ran.with_context(|| format!("{name} round {round}"))?;
            std::fs::remove_dir_all(server.directory())?;
        }
    }
    Ok(())
}

/// Each way of being wrong that [`verify`] is there for, made on purpose.
/// Returns what it said each time.
async fn controls<A: Adapter>(adapter: &A) -> Result<Vec<String>> {
    let streams = Stream::all()?;
    let (a, b) = (&streams[0], &streams[1]);
    let mut said = Vec::new();
    let mut caught = |name: &str, result: Result<Vec<State>>, wanted: &str| {
        let error = match result {
            Ok(states) => anyhow::bail!("control {name} passed: {states:?}"),
            Err(error) => format!("{error:#}"),
        };
        ensure!(
            error.contains(wanted),
            "control {name} failed for another reason: {error}"
        );
        said.push(format!("{name}: caught ({wanted})"));
        Ok(())
    };

    let (batch, rows) = a.batch(1)?;
    adapter
        .write(Call::new(&a.tenant), &batch, &rows[..rows.len() / 2])
        .await?;
    let torn = verify(adapter, a, &[(1, false)]).await;
    caught("torn batch", torn, "is not the whole batch once")?;
    let lost = verify(adapter, a, &[(2, true)]).await;
    caught(
        "lost acknowledged batch",
        lost,
        "was acknowledged and is missing",
    )?;

    let leaking = Broken::new(adapter, Fault::DropsTenantFilter);
    for stream in [b, a] {
        let (batch, rows) = stream.batch(3)?;
        leaking
            .write(Call::new(&stream.tenant), &batch, &rows)
            .await?;
    }
    let honest = verify(adapter, a, &[(3, true)]).await?;
    ensure!(honest == [State::Whole], "the honest read saw {honest:?}");
    let leaked = verify(&leaking, a, &[(3, true)]).await;
    caught("other tenant's rows", leaked, "is not the whole batch once")?;
    Ok(said)
}

/// A new directory next to `base`, kept short for the socket path.
fn beside(base: &Path, suffix: &str) -> PathBuf {
    let mut name = base.as_os_str().to_owned();
    name.push(format!("-{suffix}"));
    name.into()
}

fn proof(name: &'static str, result: Result<String>) -> Proof {
    let passed = result.is_ok();
    let detail = result.unwrap_or_else(|error| format!("{error:#}"));
    Proof {
        name,
        passed,
        detail,
    }
}

/// Every proof, each over processes and files of its own next to `base`. A
/// failed proof leaves its directory behind.
pub async fn run(binary: &Path, base: &Path) -> (Vec<Proof>, Json) {
    let (mut rounds, mut settings, mut tally) = (Vec::new(), Json::Null, Tally::default());
    let ack = acknowledged(binary, base, &mut rounds, &mut settings)
        .await
        .map(|()| {
            format!(
                "{} rounds of logs and spans: compared after the kill and before any write, \
                 then replayed and compared again",
                rounds.len()
            )
        });

    let load = async {
        let mut server = BboltServer::start(binary, &beside(base, "load")).await?;
        under_load(&mut server, &mut tally).await?;
        std::fs::remove_dir_all(server.directory())?;
        anyhow::Ok(tally.json().to_string())
    }
    .await;

    let mut said = Vec::new();
    let detector = async {
        let server = BboltServer::start(binary, &beside(base, "ctl")).await?;
        said = controls(&server.adapter()).await?;
        std::fs::remove_dir_all(server.directory())?;
        anyhow::Ok(said.join("; "))
    }
    .await;

    let evidence = json!({
        "settings": settings,
        "acknowledged_rounds": rounds,
        "kills_under_load": tally.json(),
        "detector_controls": said,
        "scope": "store process SIGKILL only; not host, power or disk failure; no sync-order \
                  trace; one process and one writer; no engine or language selection",
    });
    let proofs = vec![
        proof("acknowledge_kill_reopen", ack),
        proof("kill_under_load", load),
        proof("detector_controls", detector),
    ];
    (proofs, evidence)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::Memory;

    #[tokio::test]
    async fn the_verifier_fails_each_way_it_should() {
        let said = controls(&Memory::default()).await.unwrap();
        assert_eq!(said.len(), 3, "{said:?}");
    }

    #[tokio::test]
    async fn an_adapter_that_loses_one_record_fails_verification() {
        let memory = Memory::default();
        let broken = Broken::new(&memory, Fault::LosesOneRecord);
        assert!(controls(&broken).await.is_err());
    }
}
