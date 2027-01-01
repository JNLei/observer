//! Kill each store's process right after it acknowledged the last of a few
//! writes, start it again over the same data, and compare what it returns before
//! anything is written again (P2 Item 13; spec 27.5, TEST-011).
//!
//! A killed process leaves the operating system's cache intact, so a pass says
//! nothing about power loss, kernel failure or a lost disk. Each store's
//! settings and sync events are reported apart from the recovery result.

use crate::clickhouse_proofs;
use crate::clickhouse_server::ClickHouseServer;
use crate::contract::{
    Adapter, BatchId, Call, Page, Row, Signal, StoredRow, TenantId, TraceId, Window,
};
use crate::harness::LokiHarness;
use crate::loki::{exchange, Loki};
use crate::suite::{log_rows, logical, reconcile_corpus, same, span_rows, trace_of, Config};
use crate::victoriatraces_server::VictoriaTracesServer;
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use p1_bench::record::Corpus;
use serde::Serialize;
use serde_json::{json, Value as Json};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::{timeout, Instant};

const SEED: u64 = 42;
const ROUNDS: usize = 3;
pub(crate) const BATCH: usize = 20;
/// Per tenant: two batches of [`BATCH`].
const RECORDS: usize = 2 * BATCH;
pub(crate) const OWNERS: [&str; 2] = ["a", "b"];
/// For all rounds of all arms, server starts included.
const BUDGET: Duration = Duration::from_secs(600);
const HOUR_NS: u64 = 3_600_000_000_000;
const LIMIT: usize = 1000;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Arm {
    ClickHouseLogs,
    LokiLogs,
    ClickHouseSpans,
    VictoriaTracesSpans,
}

impl Arm {
    const ALL: [Arm; 4] = [
        Arm::ClickHouseLogs,
        Arm::LokiLogs,
        Arm::ClickHouseSpans,
        Arm::VictoriaTracesSpans,
    ];

    fn name(self) -> &'static str {
        match self {
            Arm::ClickHouseLogs => "clickhouse-logs",
            Arm::LokiLogs => "loki-logs",
            Arm::ClickHouseSpans => "clickhouse-spans",
            Arm::VictoriaTracesSpans => "victoriatraces-barrier-spans",
        }
    }

    fn signal(self) -> Signal {
        match self {
            Arm::ClickHouseLogs | Arm::LokiLogs => Signal::Logs,
            Arm::ClickHouseSpans | Arm::VictoriaTracesSpans => Signal::Spans,
        }
    }
}

/// A store's process.
#[allow(async_fn_in_trait)] // One task drives it.
pub(crate) trait Process {
    /// SIGKILL, and wait for the process to be gone.
    fn kill(&mut self) -> Result<()>;
    /// Start again over the same data, and return when ready.
    async fn spawn(&mut self) -> Result<()>;
}

macro_rules! process {
    ($($store:ty),+) => {$(
        impl Process for $store {
            fn kill(&mut self) -> Result<()> { self.kill() }
            async fn spawn(&mut self) -> Result<()> { self.spawn().await }
        }
    )+};
}
process!(LokiHarness, ClickHouseServer, VictoriaTracesServer);

#[derive(Debug, Default, Serialize)]
pub(crate) struct Trial {
    arm: &'static str,
    round: usize,
    /// Every acknowledged record was returned by every read after the kill.
    recovered: bool,
    failure: Option<String>,
    /// Each batch's write call, in order: VictoriaTraces' includes its barrier.
    write_ms: Vec<f64>,
    killed: bool,
    restart_ms: Option<f64>,
    verify_ms: Option<f64>,
    pub(crate) acknowledged: usize,
    /// Logical rows that matched the range read.
    verified: usize,
    /// Rows the range reads returned before identical repeats were collapsed.
    raw_range_rows: usize,
    trace_reads: usize,
    id_reads: usize,
    /// Settings and sync events, apart from the recovery result.
    evidence: Json,
}

fn ms(since: Instant) -> f64 {
    since.elapsed().as_secs_f64() * 1000.0
}

pub(crate) fn rows(config: &Config, signal: Signal, owner: &str) -> Result<Vec<Row>> {
    let count = RECORDS as u64;
    match signal {
        Signal::Logs => log_rows(config, Corpus::default(), owner, count),
        Signal::Spans => span_rows(config, Corpus::default(), owner, count),
    }
}

/// The logical rows of a page that had room for every match.
fn whole(page: Page) -> Result<Vec<StoredRow>> {
    ensure!(!page.truncated, "unexpectedly truncated");
    Ok(logical(page.rows))
}

/// Write four batches alternating between the tenants, kill, restart, and read.
/// Nothing is written after the kill, and no read is made before it.
pub(crate) async fn trial<A: Adapter, P: Process>(
    adapter: &A,
    process: &mut P,
    signal: Signal,
    config: &Config,
    result: &mut Trial,
) -> Result<()> {
    let mut tenants = Vec::new();
    for owner in OWNERS {
        let tenant = TenantId::new(format!("{}-{owner}", config.namespace))?;
        tenants.push((owner, tenant, rows(config, signal, owner)?));
    }
    let mut batch = 0;
    for start in [0, BATCH] {
        for (_, tenant, written) in &tenants {
            batch += 1;
            let id = BatchId::new(format!("b{batch}"))?;
            let began = Instant::now();
            adapter
                .write(Call::new(tenant), &id, &written[start..start + BATCH])
                .await
                .with_context(|| format!("write {batch}"))?;
            result.write_ms.push(ms(began));
            result.acknowledged += BATCH;
        }
    }

    let began = Instant::now();
    process.kill().context("kill")?;
    result.killed = true;
    process.spawn().await.context("restart")?;
    result.restart_ms = Some(ms(began));

    let began = Instant::now();
    let window = Window {
        start_ns: config.time_base_ns.saturating_sub(HOUR_NS),
        end_ns: config.time_base_ns.saturating_add(HOUR_NS / 2),
    };
    for (owner, tenant, written) in &tenants {
        let page = adapter
            .time_range(Call::new(tenant), signal, window, LIMIT)
            .await
            .context("range read")?;
        result.raw_range_rows += page.rows.len();
        let stored = whole(page)?;
        same(written, &stored).with_context(|| format!("range read of tenant {owner}"))?;
        reconcile_corpus(config, Corpus::default(), owner, RECORDS as u64, &stored)?;
        result.verified += stored.len();

        let traces = written
            .iter()
            .map(|row| Ok(trace_of(row)?.0))
            .collect::<Result<BTreeSet<_>>>()?;
        for trace in traces.into_iter().map(TraceId) {
            let page = adapter
                .trace(Call::new(tenant), signal, trace, window, LIMIT)
                .await
                .context("trace read")?;
            let of_trace: Vec<Row> = written
                .iter()
                .filter(|row| trace_of(row).is_ok_and(|t| t == trace))
                .cloned()
                .collect();
            same(&of_trace, &whole(page)?)
                .with_context(|| format!("trace read of tenant {owner}"))?;
            result.trace_reads += 1;
        }
        for row in written {
            let page = adapter
                .record(Call::new(tenant), signal, &row.id, window, LIMIT)
                .await
                .context("ID read")?;
            same(std::slice::from_ref(row), &whole(page)?)
                .with_context(|| format!("ID read of {} of tenant {owner}", row.id.as_str()))?;
            result.id_reads += 1;
        }
    }
    result.verify_ms = Some(ms(began));
    result.recovered = true;
    Ok(())
}

async fn get(socket: &Path, path: &str) -> Result<String> {
    let request = Request::builder()
        .uri(path)
        .header("host", "localhost")
        .body(Full::<Bytes>::default())?;
    let (status, body) = exchange(socket, request).await?;
    ensure!(status == 200, "{path} answered {status}");
    Ok(String::from_utf8_lossy(&body).into_owned())
}

/// The first `key:` block of a YAML document, by indentation.
fn yaml_block(text: &str, key: &str) -> Option<String> {
    let indent = |line: &str| line.len() - line.trim_start().len();
    let mut lines = text.lines().skip_while(|l| l.trim() != format!("{key}:"));
    let head = lines.next()?;
    let body = lines.take_while(|l| indent(l) > indent(head));
    Some(
        std::iter::once(head)
            .chain(body)
            .collect::<Vec<_>>()
            .join("\n"),
    )
}

#[derive(Clone)]
pub struct Binaries {
    pub loki: PathBuf,
    pub loki_config: PathBuf,
    pub clickhouse: PathBuf,
    pub victoriatraces: PathBuf,
}

/// One arm in a store of its own. The evidence is gathered after the recovery
/// reads, so that it cannot help them.
async fn round(
    arm: Arm,
    binaries: &Binaries,
    directory: &Path,
    config: &Config,
    result: &mut Trial,
) -> Result<()> {
    let signal = arm.signal();
    match arm {
        Arm::ClickHouseLogs | Arm::ClickHouseSpans => {
            let mut server = ClickHouseServer::start(&binaries.clickhouse, directory).await?;
            let adapter = server.adapter();
            trial(&adapter, &mut server, signal, config, result).await?;
            result.evidence = match clickhouse_proofs::durability(&server, &adapter).await {
                Ok(detail) => json!({"observed": true, "both_writers": detail}),
                Err(error) => json!({"observed": false, "error": format!("{error:#}")}),
            };
        }
        Arm::LokiLogs => {
            let mut server =
                LokiHarness::start(&binaries.loki, &binaries.loki_config, directory).await?;
            let adapter = Loki::new(server.socket());
            trial(&adapter, &mut server, signal, config, result).await?;
            let wal = get(&server.socket(), "/config").await.and_then(|text| {
                // The top-level section: other sections have WALs too.
                let ingester = text.find("\ningester:\n").context("no ingester section")?;
                yaml_block(&text[ingester..], "wal").context("no wal block")
            });
            result.evidence = match wal {
                Ok(wal) => {
                    json!({"observed": true, "effective_wal": wal, "sync_events": "not observed"})
                }
                Err(error) => json!({"observed": false, "error": format!("{error:#}")}),
            };
        }
        Arm::VictoriaTracesSpans => {
            let mut server =
                VictoriaTracesServer::start(&binaries.victoriatraces, directory).await?;
            let adapter = server.adapter();
            trial(&adapter, &mut server, signal, config, result).await?;
            let flags = get(&server.socket(), "/flags").await.map(|text| {
                text.lines()
                    .filter(|l| {
                        ["retention", "flush", "inmemory", "fsync", "storage"]
                            .iter()
                            .any(|word| l.to_ascii_lowercase().contains(word))
                    })
                    .map(str::to_owned)
                    .collect::<Vec<_>>()
            });
            result.evidence = match flags {
                Ok(flags) => {
                    json!({"observed": true, "effective_flags": flags, "sync_events": "not observed"})
                }
                Err(error) => json!({"observed": false, "error": format!("{error:#}")}),
            };
        }
    }
    Ok(())
}

/// Latency over the rounds of one arm, in milliseconds.
fn spread(values: impl Iterator<Item = f64>) -> Json {
    let mut values: Vec<f64> = values.collect();
    values.sort_by(f64::total_cmp);
    match values.as_slice() {
        [] => Json::Null,
        all => json!({
            "samples": all.len(),
            "min": all[0],
            "median": (all[(all.len() - 1) / 2] + all[all.len() / 2]) / 2.0,
            "max": all[all.len() - 1],
        }),
    }
}

fn document(trials: &[Trial], elapsed: Duration) -> Json {
    let arms: Vec<Json> = Arm::ALL
        .iter()
        .map(|arm| {
            let of = || trials.iter().filter(|t| t.arm == arm.name());
            json!({
                "arm": arm.name(),
                "rounds_recovered": of().filter(|t| t.recovered).count(),
                "rounds_planned": ROUNDS,
                "write_ms_including_any_barrier": spread(of().flat_map(|t| t.write_ms.clone())),
                "restart_to_ready_ms": spread(of().filter_map(|t| t.restart_ms)),
            })
        })
        .collect();
    let planned = ROUNDS * Arm::ALL.len();
    let recovery_passed = trials.len() == planned && trials.iter().all(|t| t.recovered);
    let evidence_observed =
        trials.len() == planned && trials.iter().all(|t| t.evidence["observed"] == true);
    json!({
        "recovery_passed": recovery_passed,
        "settings_evidence_observed": evidence_observed,
        "seed": SEED,
        "budget_s": BUDGET.as_secs(),
        "elapsed_s": elapsed.as_secs_f64(),
        "kills": trials.iter().filter(|t| t.killed).count(),
        "records_verified": trials.iter().map(|t| t.verified).sum::<usize>(),
        "scope": "store process SIGKILL only; not power loss, kernel or disk failure; \
                  not sync-before-ack proof; no engine comparison or selection",
        "arms": arms,
        "trials": trials,
    })
}

/// Every round of every arm, one at a time. The report is rewritten after each,
/// and one that the budget leaves no time for is absent from it.
pub async fn run(binaries: &Binaries, out: &Path) -> Result<bool> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?;
    let began = Instant::now();
    let mut trials = Vec::new();
    for index in 0..ROUNDS * Arm::ALL.len() {
        let arm = Arm::ALL[index % Arm::ALL.len()];
        let number = index / Arm::ALL.len() + 1;
        let left = BUDGET.saturating_sub(began.elapsed());
        if left.is_zero() {
            break;
        }
        // Short, because a Unix socket path has to fit in about 100 bytes.
        let directory = std::env::temp_dir().join(format!("obs-pc-{}-{index}", std::process::id()));
        let config = Config {
            namespace: format!("pc{}-{index}", now.as_secs()),
            seed: SEED,
            // Inside Loki's 48h age limit.
            time_base_ns: u64::try_from(now.as_nanos())? - HOUR_NS,
            settle_wait: Duration::ZERO,
        };
        let mut result = Trial {
            arm: arm.name(),
            round: number,
            ..Trial::default()
        };
        // Dropping a round on timeout kills its server.
        let ran = timeout(left, round(arm, binaries, &directory, &config, &mut result)).await;
        match ran {
            Ok(Ok(())) => {}
            Ok(Err(error)) => result.failure = Some(format!("{error:#}")),
            Err(_) => result.failure = Some("the time budget ran out".into()),
        }
        println!(
            "{} {} round {number}{}",
            if result.recovered { "PASS" } else { "FAIL" },
            arm.name(),
            result
                .failure
                .as_ref()
                .map(|f| format!(": {f}; data in {}", directory.display()))
                .unwrap_or_default()
        );
        if result.recovered && directory.exists() {
            std::fs::remove_dir_all(&directory)?;
        }
        trials.push(result);
        std::fs::write(out, format!("{:#}\n", document(&trials, began.elapsed())))?;
    }
    let report = document(&trials, began.elapsed());
    Ok(report["recovery_passed"] == true && report["settings_evidence_observed"] == true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{Data, Declarations, RecordId, StoreError};
    use crate::memory::Memory;
    use std::sync::Mutex;

    /// A way a restarted store can be wrong, which the reads must notice.
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Fault {
        None,
        LosesAll,
        LosesLast,
        Alters,
        RangeLeaksTenant,
        TraceLeaksTenant,
        IdLeaksTenant,
        TraceLosesRow,
        IdFindsNothing,
    }

    /// The in-memory adapter, faulty only once "killed", with a log of calls.
    struct Store {
        memory: Memory,
        fault: Fault,
        calls: Mutex<Vec<String>>,
        tenants: Mutex<Vec<TenantId>>,
    }

    impl Store {
        fn new(fault: Fault) -> Self {
            Store {
                memory: Memory::default(),
                fault,
                calls: Mutex::default(),
                tenants: Mutex::default(),
            }
        }

        fn note(&self, call: &str) {
            self.calls.lock().expect("calls").push(call.into());
        }

        fn killed(&self) -> bool {
            self.calls
                .lock()
                .expect("calls")
                .iter()
                .any(|c| c == "kill")
        }

        fn other(&self, tenant: &TenantId) -> TenantId {
            let tenants = self.tenants.lock().expect("tenants");
            tenants.iter().find(|t| *t != tenant).expect("two").clone()
        }
    }

    struct Dead<'a>(&'a Store);

    impl Process for Dead<'_> {
        fn kill(&mut self) -> Result<()> {
            self.0.note("kill");
            Ok(())
        }

        async fn spawn(&mut self) -> Result<()> {
            self.0.note("spawn");
            Ok(())
        }
    }

    impl Adapter for &Store {
        fn declarations(&self) -> Declarations {
            self.memory.declarations()
        }

        async fn write(
            &self,
            call: Call<'_>,
            batch: &BatchId,
            rows: &[Row],
        ) -> Result<(), StoreError> {
            self.note(&format!("write {} {}", call.tenant.as_str(), rows.len()));
            {
                let mut tenants = self.tenants.lock().expect("tenants");
                if !tenants.contains(call.tenant) {
                    tenants.push(call.tenant.clone());
                }
            }
            self.memory.write(call, batch, rows).await
        }

        async fn time_range(
            &self,
            call: Call<'_>,
            signal: Signal,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("range");
            let mut page = self.memory.time_range(call, signal, window, limit).await?;
            match self.fault {
                _ if !self.killed() => {}
                Fault::LosesAll => page.rows.clear(),
                Fault::LosesLast => {
                    page.rows.pop();
                }
                Fault::Alters => match &mut page.rows[0].data {
                    Data::Log(log) => log.record.severity_text.push('!'),
                    Data::Span(span) => span.span.name.push('!'),
                },
                Fault::RangeLeaksTenant => {
                    let other = self.other(call.tenant);
                    let theirs = self
                        .memory
                        .time_range(Call::new(&other), signal, window, limit)
                        .await?;
                    page.rows.extend(theirs.rows);
                    page.rows
                        .sort_by(|a, b| (a.time_ns, &a.id).cmp(&(b.time_ns, &b.id)));
                }
                _ => {}
            }
            Ok(page)
        }

        async fn trace(
            &self,
            call: Call<'_>,
            signal: Signal,
            trace: TraceId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("trace");
            let tenant = match self.fault {
                Fault::TraceLeaksTenant => self.other(call.tenant),
                _ => call.tenant.clone(),
            };
            let mut page = self
                .memory
                .trace(Call::new(&tenant), signal, trace, window, limit)
                .await?;
            if self.fault == Fault::TraceLosesRow {
                page.rows.pop();
            }
            Ok(page)
        }

        async fn record(
            &self,
            call: Call<'_>,
            signal: Signal,
            id: &RecordId,
            window: Window,
            limit: usize,
        ) -> Result<Page, StoreError> {
            self.note("id");
            let tenant = match self.fault {
                Fault::IdLeaksTenant => self.other(call.tenant),
                _ => call.tenant.clone(),
            };
            let mut page = self
                .memory
                .record(Call::new(&tenant), signal, id, window, limit)
                .await?;
            if self.fault == Fault::IdFindsNothing {
                page.rows.clear();
            }
            Ok(page)
        }
    }

    fn config() -> Config {
        Config {
            namespace: "t".into(),
            seed: SEED,
            time_base_ns: 100 * HOUR_NS,
            settle_wait: Duration::ZERO,
        }
    }

    async fn against(fault: Fault, signal: Signal) -> (Store, Trial, Result<()>) {
        let store = Store::new(fault);
        let mut result = Trial::default();
        let ran = trial(&&store, &mut Dead(&store), signal, &config(), &mut result).await;
        (store, result, ran)
    }

    #[tokio::test]
    async fn a_sound_store_is_killed_right_after_the_fourth_write_and_passes() {
        for signal in [Signal::Logs, Signal::Spans] {
            let (store, result, ran) = against(Fault::None, signal).await;
            ran.expect("sound");
            assert!(result.recovered && result.killed);
            assert_eq!((result.acknowledged, result.verified), (80, 80));
            assert_eq!((result.write_ms.len(), result.id_reads), (4, 80));
            assert!(result.trace_reads >= 2);
            let calls = store.calls.lock().expect("calls");
            assert_eq!(
                calls[..7],
                [
                    "write t-a 20",
                    "write t-b 20",
                    "write t-a 20",
                    "write t-b 20",
                    "kill",
                    "spawn",
                    "range"
                ]
            );
            assert!(!calls[4..].iter().any(|c| c.starts_with("write")));
        }
    }

    #[tokio::test]
    async fn every_fault_is_caught_by_the_read_it_breaks() {
        for signal in [Signal::Logs, Signal::Spans] {
            for (fault, read) in [
                (Fault::LosesAll, "range read"),
                (Fault::LosesLast, "range read"),
                (Fault::Alters, "range read"),
                (Fault::RangeLeaksTenant, "range read"),
                (Fault::TraceLeaksTenant, "trace read"),
                (Fault::IdLeaksTenant, "ID read"),
                (Fault::TraceLosesRow, "trace read"),
                (Fault::IdFindsNothing, "ID read"),
            ] {
                let (_, result, ran) = against(fault, signal).await;
                let error = format!("{:#}", ran.expect_err("must fail"));
                assert!(error.contains(read), "{fault:?} {signal:?}: {error}");
                assert!(!result.recovered, "{fault:?}");
            }
        }
    }

    #[test]
    fn a_missing_round_is_not_a_pass() {
        let report = document(&[], Duration::ZERO);
        assert_eq!(report["recovery_passed"], false);
        assert_eq!(report["settings_evidence_observed"], false);
    }

    #[test]
    fn a_yaml_block_ends_at_the_next_key_of_its_level() {
        let text = "ingester:\n  wal:\n    enabled: true\n  other: 1\n";
        assert_eq!(
            yaml_block(text, "wal").as_deref(),
            Some("  wal:\n    enabled: true")
        );
    }
}
