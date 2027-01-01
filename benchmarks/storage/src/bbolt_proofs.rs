//! What the shared suite cannot show about the bbolt arm: kills while writes are
//! in flight, and the process-crash bar of acknowledge, kill, reopen, compare
//! and only then replay. The database is copied as each kill left it, before
//! anything opens it again.
//!
//! A killed process leaves the operating system's cache intact, so nothing here
//! says anything about host, power or disk failure, or about sync order.

use crate::bbolt::{signal_name, Bbolt};
use crate::bbolt_server::{BboltServer, Ending};
use crate::clickhouse_proofs::Proof;
use crate::contract::{
    Adapter, BatchId, Call, Data, RecordId, Row, Signal, StoreError, StoredRow, TenantId, TraceId,
    Window,
};
use crate::controls::{Broken, Fault};
use crate::process_crash::{self, Process, Trial};
use crate::suite::{log_rows, same, span_rows, Config};
use anyhow::{anyhow, ensure, Context, Result};
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue};
use p1_bench::record::Corpus;
use serde_json::{json, Value as Json};
use sha2::{Digest, Sha256};
use std::fs::{DirBuilder, File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout, timeout_at, Instant};

const KILLS: u32 = 30;
/// For writers to end after the kill, which is longer than one call may take.
const WRITER_WAIT: Duration = Duration::from_secs(15);
/// For the load rounds, each of which reads every batch of every earlier one.
const KILL_BUDGET: Duration = Duration::from_secs(600);
/// For a whole [`proofs_only`] run.
const PROOFS_BUDGET: Duration = Duration::from_secs(900);
/// The longest attempt location that leaves room for a Unix socket path.
const LOCATION_BYTES: usize = 80;
/// What a pass does not show.
const LIMITS: [&str; 5] = [
    "store process SIGKILL only, with the page cache intact: not host, kernel, power or disk \
     failure, and no sync-order trace",
    "a batch's marker cannot be read: rows are compared before any replay, and whether a \
     marker matches its rows is learned only from a replay's answer, after the round's earlier \
     replays have written; the offline check does not read markers",
    "after a round under load, each stream's unanswered batches and its last acknowledged one \
     are replayed, not every batch",
    "a kept database is read-only by its mode bits, which its owner can change",
    "restart_ms of an acknowledged round includes copying and checking the killed database",
];
/// Rows of one batch written under load.
const ROWS: u64 = 8;
/// Batches read at once; their rows fit one page.
const CHUNK: usize = 100;
const SIGNALS: [Signal; 2] = [Signal::Logs, Signal::Spans];
const OWNERS: [&str; 2] = ["a", "b"];
const ROUNDS: u32 = 3;
const HOUR_NS: u64 = 3_600_000_000_000;
const TIME_BASE_NS: u64 = 1_700_000_000_000_000_000;

/// A store that also says whether it already held a batch's marker.
trait Replay: Adapter {
    async fn replay(
        &self,
        call: Call<'_>,
        batch: &BatchId,
        rows: &[Row],
    ) -> Result<bool, StoreError>;
}

impl Replay for Bbolt {
    async fn replay(
        &self,
        call: Call<'_>,
        batch: &BatchId,
        rows: &[Row],
    ) -> Result<bool, StoreError> {
        self.write_reporting(call, batch, rows).await
    }
}

/// What the load rounds need of the server, so that the ways a round stops can
/// be run without a process.
trait Loaded {
    type Client: Replay + Send + Sync + 'static;
    fn client(&self) -> Self::Client;
    /// [`write_until_failure`], as something a task of its own can run.
    fn writer(
        client: Arc<Self::Client>,
        stream: Stream,
        from: u64,
        tries: Log,
    ) -> impl Future<Output = Result<()>> + Send + 'static;
    /// [`BboltServer::end`].
    fn end(&mut self) -> Ending;
    /// The database file.
    fn database(&self) -> PathBuf;
    /// The offline check's row count.
    fn check(&self) -> Result<u64>;
    async fn spawn(&mut self) -> Result<()>;
    fn writer_wait(&self) -> Duration {
        WRITER_WAIT
    }
}

impl Loaded for BboltServer {
    type Client = Bbolt;
    fn client(&self) -> Bbolt {
        self.adapter()
    }
    fn writer(
        client: Arc<Bbolt>,
        stream: Stream,
        from: u64,
        tries: Log,
    ) -> impl Future<Output = Result<()>> + Send + 'static {
        write_until_failure(client, stream, from, tries)
    }
    fn end(&mut self) -> Ending {
        BboltServer::end(self)
    }
    fn database(&self) -> PathBuf {
        self.directory().join("db")
    }
    fn check(&self) -> Result<u64> {
        BboltServer::check(self)
    }
    async fn spawn(&mut self) -> Result<()> {
        BboltServer::spawn(self).await
    }
}

fn digest(path: &Path) -> Result<String> {
    let mut hasher = Sha256::new();
    let mut file = File::open(path).with_context(|| format!("opening {}", path.display()))?;
    std::io::copy(&mut file, &mut hasher)?;
    Ok(format!("{:x}", hasher.finalize()))
}

fn sync_directory(of: &Path) -> Result<()> {
    let parent = of.parent().filter(|p| !p.as_os_str().is_empty());
    File::open(parent.unwrap_or(Path::new(".")))?.sync_all()?;
    Ok(())
}

/// Write a file that must not exist yet, and have it on disk.
fn create(path: &Path, contents: &str) -> Result<()> {
    let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
    file.write_all(contents.as_bytes())?;
    file.sync_all()?;
    sync_directory(path)
}

/// A new read-only copy of `from` at `to`, on disk and read back. Returns its
/// length and SHA-256.
fn keep(from: &Path, to: &Path) -> Result<(u64, String)> {
    let mut copy = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o400)
        .open(to)
        .with_context(|| format!("creating {}", to.display()))?;
    let bytes = std::io::copy(&mut File::open(from)?, &mut copy)?;
    copy.sync_all()?;
    sync_directory(to)?;
    let sha256 = digest(from)?;
    ensure!(
        digest(to)? == sha256,
        "the kept copy of {} differs from it",
        from.display()
    );
    Ok((bytes, sha256))
}

/// What a run keeps, and never removes or overwrites: a log of events and the
/// database as each kill left it.
struct Ledger {
    directory: PathBuf,
}

impl Ledger {
    fn new(directory: &Path) -> Result<Self> {
        DirBuilder::new()
            .mode(0o700)
            .create(directory)
            .with_context(|| format!("creating {}", directory.display()))?;
        sync_directory(directory)?;
        Ok(Ledger {
            directory: directory.to_owned(),
        })
    }

    fn event(&self, event: &Json) -> Result<()> {
        let mut log = OpenOptions::new()
            .append(true)
            .create(true)
            .open(self.directory.join("events.jsonl"))?;
        log.write_all(format!("{event}\n").as_bytes())?;
        log.sync_all()?;
        Ok(())
    }

    /// Keep `database` as `<kill>.db` and record its hash.
    fn snapshot(&self, database: &Path, kill: &str) -> Result<()> {
        let kept = self.directory.join(format!("{kill}.db"));
        let (bytes, sha256) = keep(database, &kept)?;
        self.event(&json!({"event": "kept", "kill": kill, "bytes": bytes, "sha256": sha256}))
    }

    /// Record a kill, copy the database before anything opens it again, then
    /// check it offline. Returns the rows the check counted.
    fn preserve(&self, server: &impl Loaded, pid: u32, kill: &str) -> Result<u64> {
        self.event(&json!({"event": "killed", "kill": kill, "pid": pid, "signal": "SIGKILL"}))?;
        self.snapshot(&server.database(), kill)?;
        let rows = server
            .check()
            .with_context(|| format!("offline check after kill {kill}"))?;
        self.event(&json!({"event": "checked", "kill": kill, "rows": rows}))?;
        Ok(rows)
    }
}

/// A server whose database is kept and checked at its kill.
struct Preserved<'a> {
    server: &'a mut BboltServer,
    ledger: &'a Ledger,
    kill: &'a str,
    rows: Option<u64>,
}

impl Process for Preserved<'_> {
    fn kill(&mut self) -> Result<()> {
        let pid = self.server.kill()?;
        self.rows = Some(self.ledger.preserve(self.server, pid, self.kill)?);
        Ok(())
    }
    async fn spawn(&mut self) -> Result<()> {
        self.server.spawn().await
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

/// What each writer was told in a round, by batch number.
fn replies(streams: &[Stream], round: &[Tries]) -> Json {
    let told = |(stream, tries): (&Stream, &Tries)| {
        let batches: Vec<Json> = tries
            .iter()
            .map(|(n, reply)| match reply {
                Ok(()) => json!([n, "acknowledged"]),
                Err(error) => json!([n, error.to_string()]),
            })
            .collect();
        json!({
            "tenant": stream.owner,
            "signal": signal_name(stream.signal),
            "batches": batches,
        })
    };
    streams.iter().zip(round).map(told).collect()
}

/// Everything a kill must have left, read before anything is written again:
/// every batch every stream has sent, earlier rounds' among them, and no row in
/// the file beyond those read. `first[i]` is this round's first batch of stream
/// `i`, and `file_rows` the offline check's count of the killed database.
/// Returns what the store holds of this round's batches.
async fn compare<A: Adapter>(
    adapter: &A,
    streams: &[Stream],
    first: &[u64],
    round: &[Tries],
    file_rows: u64,
) -> Result<Vec<Vec<State>>> {
    let mut states = Vec::new();
    let mut whole = 0;
    for ((stream, &first), tries) in streams.iter().zip(first).zip(round) {
        // Each earlier batch was acknowledged or has been replayed.
        let mut numbers: Vec<(u64, bool)> = (1..first).map(|n| (n, true)).collect();
        let earlier = numbers.len();
        numbers.extend(tries.iter().map(|(n, reply)| (*n, reply.is_ok())));
        let found = verify(adapter, stream, &numbers)
            .await
            .context("before replay")?;
        whole += found.iter().filter(|s| **s == State::Whole).count() as u64;
        states.push(found[earlier..].to_vec());
    }
    ensure!(
        file_rows == whole * ROWS,
        "before replay: the file holds {file_rows} rows, the reads account for {}",
        whole * ROWS
    );
    Ok(states)
}

/// One round after a kill: compare everything, and only if all of it holds,
/// replay and compare the replayed rounds' batches again.
async fn recover<A: Replay>(
    adapter: &A,
    streams: &[Stream],
    next: &mut [u64],
    round: &[Tries],
    file_rows: u64,
    tally: &mut Tally,
) -> Result<()> {
    let mut in_flight = false;
    for tries in round {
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
    }
    let states = compare(adapter, streams, next, round, file_rows).await?;

    // Nothing above wrote. Every stream passed, so replay.
    for ((stream, tries), states) in streams.iter().zip(round).zip(&states) {
        for ((n, reply), before) in tries.iter().zip(states) {
            if reply.is_ok() {
                continue;
            }
            let stored = *before == State::Whole;
            tally.unacknowledged_stored_before_replay += u64::from(stored);
            tally.unacknowledged_absent_before_replay += u64::from(!stored);
            let (batch, rows) = stream.batch(*n)?;
            let known = adapter
                .replay(Call::new(&stream.tenant), &batch, &rows)
                .await
                .context("replay")?;
            ensure!(
                known == stored,
                "batch {n}: rows {before:?} but its marker says known = {known}"
            );
        }
        if let Some((n, _)) = tries.iter().rev().find(|(_, reply)| reply.is_ok()) {
            let (batch, rows) = stream.batch(*n)?;
            let known = adapter
                .replay(Call::new(&stream.tenant), &batch, &rows)
                .await
                .context("replay of an acknowledged batch")?;
            ensure!(known, "acknowledged batch {n} has no marker");
            tally.acknowledged_replayed += 1;
        }
    }
    for ((stream, tries), next) in streams.iter().zip(round).zip(next) {
        let all: Vec<(u64, bool)> = tries.iter().map(|(n, _)| (*n, true)).collect();
        verify(adapter, stream, &all)
            .await
            .context("after replay")?;
        *next = tries.last().map_or(*next, |(n, _)| n + 1);
    }
    tally.kills_with_a_write_in_flight += u32::from(in_flight);
    Ok(())
}

/// One writer's tries, noted as they are made so that stopping it loses none.
type Log = Arc<Mutex<Tries>>;

/// Write batches from `n` on until one is not acknowledged.
async fn write_until_failure<A: Adapter>(
    adapter: Arc<A>,
    stream: Stream,
    mut n: u64,
    tries: Log,
) -> Result<()> {
    loop {
        let (batch, rows) = stream.batch(n)?;
        // Noted first: a writer stopped here may already have sent the batch.
        let unanswered = Err(StoreError::Indeterminate("no reply seen".into()));
        tries.lock().expect("tries").push((n, unanswered));
        let written = adapter
            .write(Call::new(&stream.tenant), &batch, &rows)
            .await;
        let failed = written.is_err();
        if let Some(last) = tries.lock().expect("tries").last_mut() {
            *last = (n, written);
        }
        if failed {
            return Ok(());
        }
        n += 1;
    }
}

/// Kill the process and account for every writer. Returns what became of the
/// process, and everything that keeps the round from going on in the order seen.
async fn stop_round(
    server: &mut impl Loaded,
    writers: &mut JoinSet<(usize, Result<()>)>,
    streams: &[Stream],
    logs: &[Log],
) -> (Ending, Vec<String>) {
    let named = |index: usize| {
        let stream = &streams[index];
        format!("writer {} {}", stream.owner, signal_name(stream.signal))
    };
    let mut wrong = Vec::new();
    // A writer stops only when a write fails, which nothing has caused yet.
    while let Some(done) = writers.try_join_next() {
        wrong.push(match done {
            Ok((index, Ok(()))) => match logs[index].lock().expect("tries").last() {
                Some((n, Err(error))) => format!(
                    "{} stopped before the kill at batch {n}: {error}",
                    named(index)
                ),
                _ => format!("{} stopped before the kill", named(index)),
            },
            Ok((index, Err(error))) => {
                format!("{} stopped before the kill: {error:#}", named(index))
            }
            Err(error) => format!("a writer stopped before the kill: {error}"),
        });
    }
    let ending = server.end();
    if !matches!(ending, Ending::Killed(_)) {
        wrong.push(ending.to_string());
    }
    let deadline = Instant::now() + server.writer_wait();
    loop {
        match timeout_at(deadline, writers.join_next()).await {
            Ok(None) => break,
            Ok(Some(Ok((_, Ok(()))))) => {}
            Ok(Some(Ok((index, Err(error))))) => {
                wrong.push(format!("{}: {error:#}", named(index)));
            }
            Ok(Some(Err(error))) => wrong.push(format!("a writer did not finish: {error}")),
            Err(_) => {
                wrong.push("writers still ran after the kill and were stopped".into());
                writers.shutdown().await;
                break;
            }
        }
    }
    // One that failed just before the kill was not seen to stop, but may have
    // an answer that no kill gives.
    if wrong.is_empty() {
        for (index, log) in logs.iter().enumerate() {
            match log.lock().expect("tries").last() {
                Some((_, Err(StoreError::Indeterminate(_) | StoreError::Unavailable(_)))) => {}
                Some((n, Err(error))) => {
                    wrong.push(format!("{} batch {n}: {error}", named(index)));
                }
                _ => wrong.push(format!("{} ended with no failed write", named(index))),
            }
        }
    }
    (ending, wrong)
}

/// Record a round that may not go on, and keep the database if nothing can be
/// writing it. Nothing is checked, reopened or replayed, and no kill is counted.
/// The error leads with why the round stopped; what else fails is added after.
fn abandon(
    ledger: &Ledger,
    database: &Path,
    name: &str,
    why: &[String],
    ending: &Ending,
    replies: Json,
) -> anyhow::Error {
    let name = format!("{name}-abandoned");
    let why = why.join("; ");
    let mut said = format!("{name}: {why}");
    let event = json!({
        "event": "round_abandoned",
        "kill": name,
        "reason": why,
        "store": ending.json(),
        "streams": replies,
    });
    if let Err(error) = ledger.event(&event) {
        said = format!("{said}; not recorded: {error:#}");
    }
    if ending.reaped() {
        if let Err(error) = ledger.snapshot(database, &name) {
            said = format!("{said}; database not kept: {error:#}");
        }
    }
    anyhow!(said)
}

/// Four callers write, two tenants times two signals, and the process is killed
/// at a different point each round. bbolt lets one transaction write at a time,
/// so this is not evidence about parallel commits.
async fn under_load<S: Loaded>(server: &mut S, tally: &mut Tally, ledger: &Ledger) -> Result<()> {
    let streams = Stream::all()?;
    let mut next = vec![1_u64; streams.len()];
    let started = Instant::now();
    while tally.kills < KILLS {
        ensure!(started.elapsed() < KILL_BUDGET, "the kill budget ran out");
        let client = Arc::new(server.client());
        let logs: Vec<Log> = streams.iter().map(|_| Log::default()).collect();
        let mut writers = JoinSet::new();
        for (index, stream) in streams.iter().cloned().enumerate() {
            let writer = S::writer(client.clone(), stream, next[index], logs[index].clone());
            writers.spawn(async move { (index, writer.await) });
        }
        sleep(Duration::from_millis(
            40 + u64::from(tally.kills) * 37 % 160,
        ))
        .await;
        let kill = format!("load{:02}", tally.kills + 1);
        let (ending, wrong) = stop_round(server, &mut writers, &streams, &logs).await;
        let round: Vec<Tries> = logs
            .iter()
            .map(|log| log.lock().expect("tries").clone())
            .collect();
        let pid = match ending {
            Ending::Killed(pid) if wrong.is_empty() => pid,
            _ => {
                let replies = replies(&streams, &round);
                let database = server.database();
                return Err(abandon(ledger, &database, &kill, &wrong, &ending, replies));
            }
        };
        tally.kills += 1;
        // The process is gone and no writer is left.
        ledger.event(
            &json!({"event": "replies", "kill": kill, "streams": replies(&streams, &round)}),
        )?;
        let rows = ledger.preserve(server, pid, &kill)?;
        tally.checks_passed += 1;
        server.spawn().await?;
        recover(&server.client(), &streams, &mut next, &round, rows, tally).await?;
        ledger.event(&json!({"event": "load_round_passed", "tally": tally.json()}))?;
    }

    // Everything again, then every tenant's rows in the file.
    let adapter = server.client();
    let mut expected = 0;
    for (stream, next) in streams.iter().zip(&next) {
        let all: Vec<(u64, bool)> = (1..*next).map(|n| (n, true)).collect();
        verify(&adapter, stream, &all).await.context("at the end")?;
        expected += all.len() as u64 * ROWS;
    }
    let pid = match server.end() {
        Ending::Killed(pid) => pid,
        other => anyhow::bail!("at the end: {other}"),
    };
    tally.rows_at_end = ledger.preserve(server, pid, "load-end")?;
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
/// replay the four batches under their IDs and compare again. `name` labels the
/// round's kills.
async fn acknowledged_round(
    server: &mut BboltServer,
    signal: Signal,
    config: &Config,
    trial: &mut Trial,
    ledger: &Ledger,
    name: &str,
) -> Result<()> {
    let adapter: Bbolt = server.adapter();
    let mut process = Preserved {
        server,
        ledger,
        kill: name,
        rows: None,
    };
    process_crash::trial(&adapter, &mut process, signal, config, trial).await?;
    ensure!(
        process.rows == Some(trial.acknowledged as u64),
        "before replay: the file holds {:?} rows, {} were acknowledged",
        process.rows,
        trial.acknowledged
    );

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
    let pid = server.kill()?;
    let rows = ledger.preserve(server, pid, &format!("{name}-end"))?;
    ensure!(rows == expected, "{rows} rows in the file, not {expected}");
    Ok(())
}

async fn acknowledged(
    binary: &Path,
    base: &Path,
    rounds: &mut Vec<Json>,
    settings: &mut Json,
    ledger: &Ledger,
    tidy: bool,
) -> Result<()> {
    for round in 1..=ROUNDS {
        for signal in SIGNALS {
            let name = signal_name(signal);
            let label = format!("a{round}{name}");
            let mut server = BboltServer::start(binary, &beside(base, &label)).await?;
            *settings = server.settings().clone();
            let mut trial = Trial::default();
            let config = config(&format!("ack{round}-{name}"));
            let ran =
                acknowledged_round(&mut server, signal, &config, &mut trial, ledger, &label).await;
            let mut record = serde_json::to_value(&trial)?;
            record["arm"] = format!("bbolt-{name}").into();
            record["round"] = round.into();
            record["replay_verified"] = ran.is_ok().into();
            record["failure"] = json!(ran.as_ref().err().map(|e| format!("{e:#}")));
            record["evidence"] =
                json!({"settings": server.settings(), "sync_events": "not observed"});
            ledger.event(&json!({"event": "acknowledged_round", "record": record}))?;
            rounds.push(record);
            ran.with_context(|| format!("{name} round {round}"))?;
            if tidy {
                std::fs::remove_dir_all(server.directory())?;
            }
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

/// The proofs of one run. Each is tried only if every one before it passed.
#[derive(Default)]
struct InOrder(Vec<Proof>);

impl InOrder {
    async fn then(
        &mut self,
        ledger: &Ledger,
        name: &'static str,
        run: impl Future<Output = Result<String>>,
    ) {
        let result = if self.0.iter().all(|p| p.passed) {
            run.await
        } else {
            Err(anyhow!("not run: an earlier proof failed"))
        };
        let mut done = proof(name, result);
        if let Err(error) = ledger.event(&json!({"event": "proof", "proof": done})) {
            done.passed = false;
            done.detail = format!("{}; not recorded: {error:#}", done.detail);
        }
        self.0.push(done);
    }
}

/// The detector controls, then acknowledge-kill-reopen, then kills under load.
/// `tidy` removes the working directories of what passed.
async fn proofs(binary: &Path, base: &Path, ledger: &Ledger, tidy: bool) -> (Vec<Proof>, Json) {
    let (mut rounds, mut settings, mut tally) = (Vec::new(), Json::Null, Tally::default());
    let mut said = Vec::new();
    let mut order = InOrder::default();

    let detector = async {
        let server = BboltServer::start(binary, &beside(base, "ctl")).await?;
        said = controls(&server.adapter()).await?;
        if tidy {
            std::fs::remove_dir_all(server.directory())?;
        }
        anyhow::Ok(said.join("; "))
    };
    order.then(ledger, "detector_controls", detector).await;

    let ack = async {
        acknowledged(binary, base, &mut rounds, &mut settings, ledger, tidy).await?;
        anyhow::Ok(format!(
            "{} rounds of logs and spans: compared after the kill and before any write, \
             then replayed and compared again",
            rounds.len()
        ))
    };
    order.then(ledger, "acknowledge_kill_reopen", ack).await;

    let load = async {
        let mut server = BboltServer::start(binary, &beside(base, "load")).await?;
        under_load(&mut server, &mut tally, ledger).await?;
        if tidy {
            std::fs::remove_dir_all(server.directory())?;
        }
        anyhow::Ok(tally.json().to_string())
    };
    order.then(ledger, "kill_under_load", load).await;

    let evidence = json!({
        "settings": settings,
        "acknowledged_rounds": rounds,
        "kills_under_load": tally.json(),
        "detector_controls": said,
        "scope": "store process SIGKILL only; not host, power or disk failure; no sync-order \
                  trace; one process and one writer; no engine or language selection",
        "limits": LIMITS,
    });
    (order.0, evidence)
}

/// Every proof, each over processes and files of its own next to `base`,
/// stopping at the first that fails. A failed proof leaves its directory
/// behind; the killed databases are kept beside them either way.
pub async fn run(binary: &Path, base: &Path) -> (Vec<Proof>, Json) {
    match Ledger::new(&beside(base, "kept")) {
        Ok(ledger) => proofs(binary, base, &ledger, true).await,
        Err(error) => (vec![proof("kept_evidence", Err(error))], Json::Null),
    }
}

/// The proofs alone, without the shared suite, in a location used once. The
/// report, the event log, every killed database and every working directory stay
/// there whether the run passes or not. Returns whether it passed.
pub async fn proofs_only(binary: &Path, location: &Path) -> Result<bool> {
    let binary = binary.canonicalize().context("store binary")?;
    let sha256 = digest(&binary)?;
    // Without a trailing separator, so that the marker is beside the location.
    let location: PathBuf = location.components().collect();
    ensure!(
        location.file_name().is_some() && location.as_os_str().len() <= LOCATION_BYTES,
        "the attempt location must name a directory in at most {LOCATION_BYTES} bytes"
    );
    let marker = beside(&location, "attempted");
    let used = || {
        format!(
            "{} was already attempted or exists: an attempt location is used once",
            location.display()
        )
    };
    ensure!(!location.exists(), used());
    // Taken first and kept beside the location, so removing that frees nothing.
    create(&marker, &format!("store binary sha256 {sha256}\n")).with_context(used)?;
    DirBuilder::new()
        .mode(0o700)
        .create(&location)
        .with_context(used)?;
    sync_directory(&location)?;
    let ledger = Ledger::new(&location.join("record"))?;
    ledger.event(&json!({"event": "started", "store_binary_sha256": sha256}))?;

    let base = location.join("s");
    let run = proofs(&binary, &base, &ledger, false);
    let (proofs, evidence) = match timeout(PROOFS_BUDGET, run).await {
        Ok(done) => done,
        Err(_) => {
            let error = anyhow!("not finished in {PROOFS_BUDGET:?}; see record/events.jsonl");
            (vec![proof("proofs_budget", Err(error))], Json::Null)
        }
    };
    for proof in &proofs {
        let verdict = if proof.passed { "PASS" } else { "FAIL" };
        println!("{verdict:<10} {:<24} {}", proof.name, proof.detail);
    }
    let passed = proofs.iter().all(|p| p.passed);
    let report = json!({
        "proofs_only": true,
        "passed": passed,
        "store_binary_sha256": sha256,
        "proofs": proofs,
        "bbolt": evidence,
        "limits": LIMITS,
    });
    create(&location.join("report.json"), &format!("{report:#}\n"))?;
    Ok(passed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{Declarations, Page, Signal};
    use crate::memory::Memory;
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::process::ExitStatusExt;
    use std::process::ExitStatus;
    use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
    use tokio::sync::watch;

    /// [`Memory`] with batch markers that answer a replay, and a log of what
    /// was asked of it, in order.
    #[derive(Default)]
    struct Marked {
        memory: Memory,
        markers: Mutex<BTreeSet<(String, String)>>,
        asked: Mutex<Vec<&'static str>>,
    }

    impl Marked {
        fn note(&self, what: &'static str) {
            self.asked.lock().unwrap().push(what);
        }

        fn replays(&self) -> usize {
            let asked = self.asked.lock().unwrap();
            asked.iter().filter(|what| **what == "replay").count()
        }

        /// Rows put there as the store's own writer would have, not as a replay.
        async fn put(&self, stream: &Stream, batch: &BatchId, rows: &[Row], marked: bool) {
            let tenant = &stream.tenant;
            self.memory
                .write(Call::new(tenant), batch, rows)
                .await
                .unwrap();
            if marked {
                let key = (tenant.as_str().into(), batch.as_str().into());
                self.markers.lock().unwrap().insert(key);
            }
        }
    }

    impl Adapter for Marked {
        fn declarations(&self) -> Declarations {
            self.memory.declarations()
        }

        async fn write(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<(), StoreError> {
            self.replay(call, batch, rows).await.map(drop)
        }

        async fn time_range(
            &self,
            call: Call<'_>,
            signal: Signal,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("read");
            self.memory.time_range(call, signal, window, limit).await
        }

        async fn trace(
            &self,
            call: Call<'_>,
            signal: Signal,
            trace: TraceId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("read");
            self.memory.trace(call, signal, trace, window, limit).await
        }

        async fn record(
            &self,
            call: Call<'_>,
            signal: Signal,
            id: &RecordId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("read");
            self.memory.record(call, signal, id, window, limit).await
        }
    }

    impl Replay for Marked {
        async fn replay(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<bool, StoreError> {
            self.note("replay");
            let key = (call.tenant.as_str().into(), batch.as_str().into());
            if self.markers.lock().unwrap().contains(&key) {
                return Ok(true);
            }
            self.memory.write(call, batch, rows).await?;
            self.markers.lock().unwrap().insert(key);
            Ok(false)
        }
    }

    /// What one round after a kill is given.
    struct Killed {
        store: Marked,
        streams: Vec<Stream>,
        next: Vec<u64>,
        round: Vec<Tries>,
        /// As the offline check would count them.
        rows: u64,
    }

    /// Batches 1 and 2 of each of the four streams are from earlier rounds. In
    /// this one each had batch 3 acknowledged and batch 4 left without a reply.
    /// `held` says how many rows of a stream's batch the store kept.
    async fn killed(held: impl Fn(usize, u64) -> usize) -> Killed {
        let store = Marked::default();
        let streams = Stream::all().unwrap();
        let mut total = 0;
        for (index, stream) in streams.iter().enumerate() {
            for n in 1..=4 {
                let (batch, rows) = stream.batch(n).unwrap();
                let kept = held(index, n);
                if kept > 0 {
                    // A marker commits with its whole batch or not at all.
                    let marked = kept == rows.len();
                    store.put(stream, &batch, &rows[..kept], marked).await;
                }
                total += kept as u64;
            }
        }
        let round = streams
            .iter()
            .map(|_| {
                let lost = Err(StoreError::Indeterminate("lost".into()));
                vec![(3, Ok(())), (4, lost)]
            })
            .collect();
        Killed {
            store,
            next: vec![3; streams.len()],
            streams,
            round,
            rows: total,
        }
    }

    /// Everything whole, but batch 4 reached only the first and third streams.
    fn usual(index: usize, n: u64) -> usize {
        match (n, index % 2) {
            (4, 1) => 0,
            _ => ROWS as usize,
        }
    }

    /// `usual`, with `kept` rows of the last stream's batch `n`.
    fn last(n: u64, kept: usize) -> impl Fn(usize, u64) -> usize {
        move |index, batch| match (index, batch) == (3, n) {
            true => kept,
            false => usual(index, batch),
        }
    }

    async fn recovered(k: &mut Killed, tally: &mut Tally) -> Result<()> {
        recover(&k.store, &k.streams, &mut k.next, &k.round, k.rows, tally).await
    }

    /// The failure, after which nothing may have been replayed.
    async fn refused(k: &mut Killed, wanted: &str) {
        let error = recovered(k, &mut Tally::default()).await.unwrap_err();
        let error = format!("{error:#}");
        assert!(error.contains(wanted), "{error}");
        assert_eq!(k.store.replays(), 0, "{error}");
        assert_eq!(k.next, [3; 4]);
    }

    #[tokio::test]
    async fn every_stream_is_read_before_the_first_replay() {
        let mut k = killed(usual).await;
        let mut tally = Tally::default();
        recovered(&mut k, &mut tally).await.unwrap();

        let asked = k.store.asked.lock().unwrap().clone();
        let first = asked.iter().position(|what| *what == "replay").unwrap();
        // Per stream one time read and, per batch, a trace and a record read.
        assert_eq!(first, 4 * (1 + 4 * 2));
        // Four unanswered batches and four acknowledged ones, then the round's
        // two batches of each stream read again.
        assert!(asked[first..first + 8].iter().all(|what| *what == "replay"));
        assert_eq!(asked.len(), first + 8 + 4 * (1 + 2 * 2));
        assert_eq!(k.next, [5; 4]);
        assert_eq!(tally.unacknowledged_stored_before_replay, 2);
        assert_eq!(tally.unacknowledged_absent_before_replay, 2);
        assert_eq!(tally.acknowledged_replayed, 4);
        assert_eq!(tally.kills_with_a_write_in_flight, 1);
    }

    #[tokio::test]
    async fn a_missing_batch_of_the_last_stream_prevents_every_replay() {
        // Acknowledged in this round, and in an earlier one.
        for n in [3, 1] {
            let mut k = killed(last(n, 0)).await;
            refused(&mut k, "was acknowledged and is missing").await;
        }
    }

    #[tokio::test]
    async fn a_torn_batch_of_the_last_stream_prevents_every_replay() {
        for (n, kept) in [(4, 4), (3, 7), (2, 1)] {
            let mut k = killed(last(n, kept)).await;
            refused(&mut k, "is not the whole batch once").await;
        }
    }

    #[tokio::test]
    async fn an_extra_record_in_the_last_stream_prevents_every_replay() {
        // Inside a batch's time.
        let mut k = killed(usual).await;
        let (_, mut rows) = k.streams[3].batch(3).unwrap();
        rows.truncate(1);
        rows[0].id = RecordId::new("extra").unwrap();
        let batch = BatchId::new("extra").unwrap();
        k.store.put(&k.streams[3], &batch, &rows, false).await;
        k.rows += 1;
        refused(&mut k, "is not the whole batch once").await;

        // Beyond every batch sent: only the count of the file's rows sees it.
        let mut k = killed(usual).await;
        let (batch, rows) = k.streams[3].batch(9).unwrap();
        k.store.put(&k.streams[3], &batch, &rows, true).await;
        k.rows += ROWS;
        refused(&mut k, "the reads account for").await;
    }

    #[tokio::test]
    async fn a_refused_write_in_the_last_stream_prevents_every_replay() {
        let mut k = killed(usual).await;
        k.round[3][1].1 = Err(StoreError::Refused {
            status: 500,
            message: "store error".into(),
        });
        refused(&mut k, "batch 4").await;
        assert!(k.store.asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_marker_that_disagrees_with_its_rows_shows_only_at_replay() {
        let mut k = killed(usual).await;
        k.store
            .markers
            .lock()
            .unwrap()
            .remove(&(k.streams[0].tenant.as_str().into(), "logs-4".into()));
        let error = recovered(&mut k, &mut Tally::default()).await.unwrap_err();
        assert!(error.to_string().contains("known = false"), "{error}");
        assert_eq!(k.store.replays(), 1);
    }

    #[tokio::test]
    async fn a_rounds_replies_are_recorded_by_stream_and_batch() {
        let k = killed(usual).await;
        let said = replies(&k.streams, &k.round);
        assert_eq!(said.as_array().unwrap().len(), 4);
        assert_eq!(said[3]["tenant"], "b");
        assert_eq!(said[3]["signal"], "spans");
        assert_eq!(said[3]["batches"][0], json!([3, "acknowledged"]));
        assert_eq!(said[3]["batches"][1][0], 4);
        assert_ne!(said[3]["batches"][1][1], "acknowledged");
    }

    /// A new directory under `/tmp`, short enough for socket paths.
    fn scratch(name: &str) -> PathBuf {
        let path = PathBuf::from(format!("/tmp/obs-{name}-{}", std::process::id()));
        std::fs::create_dir(&path).unwrap();
        path
    }

    /// What every client of a [`Fake`] shares.
    #[derive(Default)]
    struct Kept {
        store: Marked,
        rows: AtomicU64,
        replays: AtomicU64,
    }

    /// A stream whose second write is refused, and whether only once the store
    /// is gone.
    #[derive(Clone, Copy)]
    struct Refusal {
        owner: &'static str,
        signal: Signal,
        late: bool,
    }

    /// Acknowledges the first batch each stream writes through it. The next one
    /// is refused for `refused`, and for the others gets no reply until the
    /// store is gone.
    struct Scripted {
        kept: Arc<Kept>,
        refused: Option<Refusal>,
        gone: watch::Receiver<bool>,
        written: Mutex<BTreeSet<(String, &'static str)>>,
    }

    impl Scripted {
        async fn store(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<bool, StoreError> {
            let known = self.kept.store.replay(call, batch, rows).await?;
            if !known {
                self.kept
                    .rows
                    .fetch_add(rows.len() as u64, Ordering::SeqCst);
            }
            Ok(known)
        }
    }

    impl Adapter for Scripted {
        fn declarations(&self) -> Declarations {
            self.kept.store.declarations()
        }

        async fn write(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<(), StoreError> {
            let tenant = call.tenant.as_str().to_owned();
            let signal = rows[0].data.signal();
            let stream = (tenant.clone(), signal_name(signal));
            if self.written.lock().unwrap().insert(stream) {
                return self.store(call, batch, rows).await.map(drop);
            }
            let refused = self
                .refused
                .filter(|r| tenant == format!("load-{}", r.owner) && signal == r.signal);
            if refused.is_none_or(|r| r.late) {
                let mut gone = self.gone.clone();
                let _ = gone.wait_for(|gone| *gone).await;
            }
            if refused.is_some() {
                return Err(StoreError::Refused {
                    status: 500,
                    message: "scripted".into(),
                });
            }
            Err(StoreError::Indeterminate("lost".into()))
        }

        async fn time_range(
            &self,
            call: Call<'_>,
            signal: Signal,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            let store = &self.kept.store;
            store.time_range(call, signal, window, limit).await
        }

        async fn trace(
            &self,
            call: Call<'_>,
            signal: Signal,
            trace: TraceId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            let store = &self.kept.store;
            store.trace(call, signal, trace, window, limit).await
        }

        async fn record(
            &self,
            call: Call<'_>,
            signal: Signal,
            id: &RecordId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            let store = &self.kept.store;
            store.record(call, signal, id, window, limit).await
        }
    }

    impl Replay for Scripted {
        async fn replay(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<bool, StoreError> {
            self.kept.replays.fetch_add(1, Ordering::SeqCst);
            self.store(call, batch, rows).await
        }
    }

    /// A server with no process. `ending` is what its kill finds; its process
    /// ID is only a number to record, and nothing signals it.
    struct Fake {
        directory: PathBuf,
        kept: Arc<Kept>,
        gone: watch::Sender<bool>,
        ending: Ending,
        refused: Option<Refusal>,
        wait: Duration,
        checks: AtomicU32,
        spawns: u32,
    }

    impl Fake {
        fn new(name: &str, ending: Ending) -> Fake {
            let directory = scratch(name);
            std::fs::write(directory.join("db"), b"as left").unwrap();
            Fake {
                directory,
                kept: Arc::default(),
                gone: watch::channel(false).0,
                ending,
                refused: None,
                wait: Duration::from_secs(10),
                checks: AtomicU32::new(0),
                spawns: 0,
            }
        }

        /// The load rounds against this server.
        async fn run(&mut self) -> (Result<()>, Tally, Ledger) {
            let ledger = Ledger::new(&self.directory.join("record")).unwrap();
            let mut tally = Tally::default();
            let ran = under_load(self, &mut tally, &ledger).await;
            (ran, tally, ledger)
        }
    }

    impl Loaded for Fake {
        type Client = Scripted;
        fn client(&self) -> Scripted {
            Scripted {
                kept: self.kept.clone(),
                refused: self.refused,
                gone: self.gone.subscribe(),
                written: Mutex::default(),
            }
        }
        fn writer(
            client: Arc<Scripted>,
            stream: Stream,
            from: u64,
            tries: Log,
        ) -> impl Future<Output = Result<()>> + Send + 'static {
            write_until_failure(client, stream, from, tries)
        }
        fn end(&mut self) -> Ending {
            if self.ending.reaped() {
                self.gone.send_replace(true);
            }
            self.ending.clone()
        }
        fn database(&self) -> PathBuf {
            self.directory.join("db")
        }
        fn check(&self) -> Result<u64> {
            self.checks.fetch_add(1, Ordering::SeqCst);
            Ok(self.kept.rows.load(Ordering::SeqCst))
        }
        async fn spawn(&mut self) -> Result<()> {
            self.spawns += 1;
            self.gone.send_replace(false);
            Ok(())
        }
        fn writer_wait(&self) -> Duration {
            self.wait
        }
    }

    fn events(ledger: &Ledger) -> Vec<Json> {
        let log = std::fs::read_to_string(ledger.directory.join("events.jsonl")).unwrap();
        log.lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    /// What a round that stopped must have left: nothing checked, reopened,
    /// replayed or counted as a kill, and every stream's tries. Returns the
    /// record of it.
    fn abandoned(fake: &Fake, tally: &Tally, ledger: &Ledger) -> Json {
        assert_eq!(fake.checks.load(Ordering::SeqCst), 0);
        assert_eq!(fake.spawns, 0);
        assert_eq!(fake.kept.replays.load(Ordering::SeqCst), 0);
        assert_eq!(tally.kills, 0);
        let events = events(ledger);
        assert!(events.iter().all(|e| e["event"] != "killed"), "{events:?}");
        let event = events[0].clone();
        assert_eq!(event["event"], "round_abandoned");
        assert_eq!(event["kill"], "load01-abandoned");
        let streams = event["streams"].as_array().unwrap();
        assert_eq!(streams.len(), 4);
        for stream in streams {
            assert_eq!(stream["batches"][0], json!([1, "acknowledged"]), "{stream}");
            assert_eq!(stream["batches"][1][0], 2, "{stream}");
        }
        event
    }

    /// The database as it was, read-only, with its hash recorded.
    fn snapshot_is_kept(ledger: &Ledger) {
        let kept = ledger.directory.join("load01-abandoned.db");
        assert_eq!(std::fs::read(&kept).unwrap(), b"as left");
        let mode = std::fs::metadata(&kept).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o400);
        let events = events(ledger);
        assert_eq!(events[1]["event"], "kept");
        assert_eq!(events[1]["sha256"], digest(&kept).unwrap());
    }

    #[tokio::test]
    async fn a_writer_that_stops_early_abandons_the_round_with_its_evidence() {
        let mut fake = Fake::new("early", Ending::Killed(4242));
        fake.refused = Some(Refusal {
            owner: "b",
            signal: Signal::Logs,
            late: false,
        });
        let (ran, tally, ledger) = fake.run().await;
        let error = format!("{:#}", ran.unwrap_err());
        assert!(
            error.starts_with("load01-abandoned: writer b logs stopped before the kill at batch 2"),
            "{error}"
        );
        let event = abandoned(&fake, &tally, &ledger);
        // The kill itself happened, and is recorded as seen.
        assert_eq!(event["store"]["outcome"], "sigkill");
        assert_eq!(event["store"]["pid"], 4242);
        let refused = event["streams"][1]["batches"][1][1].as_str().unwrap();
        assert!(refused.contains("scripted"), "{refused}");
        // The other writers were still joined, with what they were told.
        for index in [0, 2, 3] {
            let told = event["streams"][index]["batches"][1][1].as_str().unwrap();
            assert!(told.contains("lost"), "{told}");
        }
        snapshot_is_kept(&ledger);
        std::fs::remove_dir_all(&fake.directory).unwrap();
    }

    #[tokio::test]
    async fn a_refusal_unseen_before_the_kill_still_abandons_the_round() {
        let mut fake = Fake::new("late", Ending::Killed(4242));
        fake.refused = Some(Refusal {
            owner: "a",
            signal: Signal::Spans,
            late: true,
        });
        let (ran, tally, ledger) = fake.run().await;
        let error = format!("{:#}", ran.unwrap_err());
        assert!(error.contains("writer a spans batch 2: Refused"), "{error}");
        abandoned(&fake, &tally, &ledger);
        snapshot_is_kept(&ledger);
        std::fs::remove_dir_all(&fake.directory).unwrap();
    }

    #[tokio::test]
    async fn a_store_that_had_exited_is_not_a_kill() {
        // Writers that had noticed, and writers that had not.
        for (name, noticed) in [("gone-seen", true), ("gone-unseen", false)] {
            let status = ExitStatus::from_raw(3 << 8);
            let mut fake = Fake::new(name, Ending::Exited(4242, status));
            fake.gone.send_replace(noticed);
            let (ran, tally, ledger) = fake.run().await;
            let error = format!("{:#}", ran.unwrap_err());
            assert!(error.contains("had exited before the kill"), "{error}");
            assert_eq!(
                error.contains("stopped before the kill"),
                noticed,
                "{error}"
            );
            let event = abandoned(&fake, &tally, &ledger);
            assert_eq!(event["store"]["outcome"], "exited_before_kill");
            assert_eq!(event["store"]["status"], "exit status: 3");
            snapshot_is_kept(&ledger);
            std::fs::remove_dir_all(&fake.directory).unwrap();
        }
    }

    #[tokio::test]
    async fn a_store_not_known_to_be_gone_has_no_snapshot() {
        let ending = Ending::Unconfirmed("scripted: not confirmed gone".into());
        let mut fake = Fake::new("unsure", ending);
        fake.wait = Duration::from_millis(50);
        let (ran, tally, ledger) = fake.run().await;
        let error = format!("{:#}", ran.unwrap_err());
        assert!(error.contains("not confirmed gone"), "{error}");
        assert!(error.contains("were stopped"), "{error}");
        let event = abandoned(&fake, &tally, &ledger);
        assert_eq!(event["store"]["outcome"], "unconfirmed");
        // Stopped writers still leave what they had sent.
        for stream in event["streams"].as_array().unwrap() {
            let told = stream["batches"][1][1].as_str().unwrap();
            assert!(told.contains("no reply seen"), "{told}");
        }
        assert!(!ledger.directory.join("load01-abandoned.db").exists());
        assert_eq!(events(&ledger).len(), 1);
        std::fs::remove_dir_all(&fake.directory).unwrap();
    }

    #[tokio::test]
    async fn a_snapshot_that_fails_does_not_hide_why_the_round_stopped() {
        let status = ExitStatus::from_raw(3 << 8);
        let mut fake = Fake::new("nosnap", Ending::Exited(4242, status));
        std::fs::remove_file(fake.database()).unwrap();
        let (ran, tally, ledger) = fake.run().await;
        let error = format!("{:#}", ran.unwrap_err());
        let why = error.find("had exited before the kill").unwrap();
        assert!(why < error.find("database not kept").unwrap(), "{error}");
        abandoned(&fake, &tally, &ledger);
        std::fs::remove_dir_all(&fake.directory).unwrap();
    }

    #[tokio::test]
    async fn rounds_that_are_killed_cleanly_recover_to_the_end() {
        let mut fake = Fake::new("clean", Ending::Killed(4242));
        let (ran, tally, ledger) = fake.run().await;
        ran.unwrap();
        assert_eq!(tally.kills, KILLS);
        assert_eq!(fake.spawns, KILLS);
        assert_eq!(fake.checks.load(Ordering::SeqCst), KILLS + 1);
        let events = events(&ledger);
        let count = |name: &str| events.iter().filter(|e| e["event"] == name).count();
        assert_eq!(count("killed"), KILLS as usize + 1);
        assert_eq!(count("load_round_passed"), KILLS as usize);
        assert_eq!(count("round_abandoned"), 0);
        std::fs::remove_dir_all(&fake.directory).unwrap();
    }

    #[test]
    fn a_kept_copy_is_read_only_and_never_overwritten() {
        let parent = scratch("keep");
        let (from, to) = (parent.join("db"), parent.join("kept"));
        std::fs::write(&from, b"abc").unwrap();
        let (bytes, sha256) = keep(&from, &to).unwrap();
        assert_eq!(bytes, 3);
        assert_eq!(
            sha256,
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        let mode = std::fs::metadata(&to).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o400);
        std::fs::write(&from, b"changed").unwrap();
        assert!(keep(&from, &to).is_err());
        assert_eq!(std::fs::read(&to).unwrap(), b"abc");
        std::fs::remove_dir_all(parent).unwrap();
    }

    #[tokio::test]
    async fn a_failed_proof_stops_the_run_and_its_location_is_used_once() {
        let parent = scratch("once");
        let location = parent.join("run");
        // Exits at once instead of serving, so the first proof fails.
        let store = Path::new("/usr/bin/false");
        assert!(!proofs_only(store, &location).await.unwrap());

        let report = std::fs::read(location.join("report.json")).unwrap();
        let report: Json = serde_json::from_slice(&report).unwrap();
        assert_eq!(report["passed"], false);
        let proofs = report["proofs"].as_array().unwrap();
        let names: Vec<&str> = proofs.iter().filter_map(|p| p["name"].as_str()).collect();
        assert_eq!(
            names,
            [
                "detector_controls",
                "acknowledge_kill_reopen",
                "kill_under_load"
            ]
        );
        for later in &proofs[1..] {
            assert_eq!(later["detail"], "not run: an earlier proof failed");
        }
        // Neither later proof started a store; the failed one's directory stays.
        assert!(location.join("s-ctl").exists());
        assert!(!location.join("s-a1logs").exists());
        assert!(!location.join("s-load").exists());
        let events = std::fs::read_to_string(location.join("record/events.jsonl")).unwrap();
        assert_eq!(events.lines().count(), 4, "{events}");

        let again = proofs_only(store, &location).await.unwrap_err();
        assert!(format!("{again:#}").contains("used once"), "{again:#}");
        // Removing the location does not free it.
        std::fs::remove_dir_all(&location).unwrap();
        let again = proofs_only(store, &location).await.unwrap_err();
        assert!(format!("{again:#}").contains("used once"), "{again:#}");
        assert!(!location.exists());
        std::fs::remove_dir_all(parent).unwrap();
    }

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
