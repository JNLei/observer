//! What the shared suite cannot see, checked on the running pinned
//! VictoriaTraces: that it listens on no network, that the write barrier holds
//! when the server is killed during inserts, that a plain insert does not, that
//! rows the store drops are not reported stored, and what the barrier costs.

use crate::clickhouse_proofs::Proof;
use crate::contract::{
    Adapter, BatchId, Call, Data, RecordId, Row, Signal, SpanData, StoreError, TenantId, Window,
};
use crate::suite::Harness;
use crate::victoriatraces::VictoriaTraces;
use crate::victoriatraces_server::{VictoriaTracesServer, RETENTION};
use anyhow::{ensure, Context, Result};
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
use opentelemetry_proto::tonic::trace::v1::Span;
use std::collections::BTreeSet;
use std::os::unix::fs::PermissionsExt;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

const HOUR_NS: u64 = 3_600_000_000_000;
const DAY_NS: u64 = 24 * HOUR_NS;

fn now_ns() -> Result<u64> {
    Ok(u64::try_from(
        SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos(),
    )?)
}

/// A span of its own trace, `n` naming both.
fn span(n: u64, time: u64, padding: usize) -> Result<Row> {
    let mut attributes = Vec::new();
    if padding > 0 {
        attributes.push(KeyValue {
            key: "padding".into(),
            value: Some(AnyValue {
                value: Some(Any::StringValue("x".repeat(padding))),
            }),
            key_strindex: 0,
        });
    }
    Ok(Row {
        id: RecordId::new(format!("p{n}"))?,
        data: Data::Span(Box::new(SpanData {
            resource: None,
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            span: Span {
                trace_id: u128::from(n).to_be_bytes().to_vec(),
                span_id: n.to_be_bytes().to_vec(),
                name: "proof".into(),
                start_time_unix_nano: time,
                end_time_unix_nano: time + 1,
                attributes,
                ..Default::default()
            },
        })),
    })
}

async fn write_one(
    adapter: &VictoriaTraces,
    tenant: &TenantId,
    row: Row,
) -> Result<(), StoreError> {
    let batch = BatchId::new(format!("b-{}", row.id.as_str())).expect("a batch ID");
    adapter.write(Call::new(tenant), &batch, &[row]).await
}

fn local_only(server: &VictoriaTracesServer) -> Result<String> {
    let pid = server.pid().context("not running")?.to_string();
    let output = Command::new("/usr/sbin/lsof")
        .args(["-nP", "-a", "-p", &pid, "-i", "-Fn"])
        .output()
        .context("running lsof")?;
    let text = String::from_utf8(output.stdout)?;
    let network: Vec<&str> = text.lines().filter_map(|l| l.strip_prefix('n')).collect();
    ensure!(network.is_empty(), "network sockets: {network:?}");
    let mode = std::fs::metadata(server.directory())?.permissions().mode() & 0o777;
    ensure!(mode == 0o700, "directory mode {mode:o}");
    Ok("no TCP or UDP socket; its Unix socket is in a directory of mode 700".into())
}

/// A restarted server cannot take the rest of a write whose insert the old one
/// took, because the whole write is one connection.
async fn one_connection(server: &VictoriaTracesServer) -> Result<String> {
    let tenant = TenantId::new("proof-connection")?;
    let before = server.connections();
    write_one(&server.adapter(), &tenant, span(1, now_ns()? - HOUR_NS, 0)?).await?;
    let used = server.connections() - before;
    ensure!(used == 1, "a write used {used} connections");
    Ok("insert, barrier and read-back of a write share one connection".into())
}

async fn dropped_rows(server: &VictoriaTracesServer) -> Result<String> {
    let tenant = TenantId::new("proof-dropped")?;
    let now = now_ns()?;
    let cases = [
        ("10 days old", span(1, now - 10 * DAY_NS, 0)?),
        ("a 3 MB attribute", span(2, now - HOUR_NS, 3 << 20)?),
    ];
    for (what, row) in cases {
        let plain = write_one(&server.plain_adapter(), &tenant, row.clone()).await;
        ensure!(plain == Ok(()), "{what}: a plain insert got {plain:?}");
        let checked = write_one(&server.adapter(), &tenant, row).await;
        ensure!(
            matches!(checked, Err(StoreError::Refused { status: 200, .. })),
            "{what}: {checked:?}"
        );
    }
    let kept = write_one(&server.adapter(), &tenant, span(3, now - HOUR_NS, 1 << 20)?).await;
    ensure!(kept == Ok(()), "a 1 MB attribute: {kept:?}");
    Ok(format!(
        "the store replies 200 to a span 10 days old (retention {RETENTION}) and to one with a \
         3 MB attribute and keeps neither; the adapter reports both refused. A 1 MB one is kept"
    ))
}

async fn snapshots_are_deleted(server: &VictoriaTracesServer) -> Result<String> {
    let tenant = TenantId::new("proof-snapshots")?;
    let now = now_ns()?;
    for n in 1..=20 {
        // Two day partitions.
        let time = now - HOUR_NS - (n % 2) * DAY_NS;
        write_one(&server.adapter(), &tenant, span(n, time, 0)?).await?;
    }
    let left = server.snapshots().await?;
    ensure!(left.is_empty(), "left behind: {left:?}");
    Ok("20 writes over two day partitions leave no snapshot".into())
}

/// Median and 95th percentile of `each` single-row writes by each of `writers`.
async fn timed(
    server: &VictoriaTracesServer,
    barrier: bool,
    writers: u64,
    each: u64,
) -> Result<(u128, u128)> {
    let tenant = TenantId::new(format!("proof-cost-{barrier}-{writers}"))?;
    let time = now_ns()? - HOUR_NS;
    let mut tasks = JoinSet::new();
    for writer in 0..writers {
        let adapter = if barrier {
            server.adapter()
        } else {
            server.plain_adapter()
        };
        let tenant = tenant.clone();
        tasks.spawn(async move {
            let mut taken = Vec::new();
            for n in 1..=each {
                let n = writer * each + n;
                let row = span(n, time + n, 0)?;
                let started = Instant::now();
                write_one(&adapter, &tenant, row).await?;
                taken.push(started.elapsed().as_micros());
            }
            anyhow::Ok(taken)
        });
    }
    let mut taken = Vec::new();
    while let Some(done) = tasks.join_next().await {
        taken.extend(done??);
    }
    taken.sort_unstable();
    Ok((taken[taken.len() / 2], taken[taken.len() * 95 / 100]))
}

async fn barrier_cost(server: &VictoriaTracesServer) -> Result<String> {
    let mut lines = Vec::new();
    for writers in [1, 8] {
        let with = timed(server, true, writers, 20).await?;
        let without = timed(server, false, writers, 20).await?;
        lines.push(format!(
            "{writers} writer(s): median {:.1} ms, p95 {:.1} ms with the barrier; median {:.1} ms, \
             p95 {:.1} ms without",
            with.0 as f64 / 1000.0,
            with.1 as f64 / 1000.0,
            without.0 as f64 / 1000.0,
            without.1 as f64 / 1000.0,
        ));
    }
    Ok(format!("one-span writes; {}", lines.join("; ")))
}

struct Plan {
    barrier: bool,
    writers: usize,
    /// The most writes one writer makes before the kill.
    each: usize,
    kills: u64,
    /// No new kill starts after this long.
    budget: Duration,
    /// The server is killed this long to this long after the writers start.
    after: (Duration, Duration),
}

#[derive(Debug, Default)]
struct Counts {
    kills: u64,
    acknowledged: u64,
    unacknowledged: u64,
    stored_before_retry: u64,
    lost_after_ok: u64,
    lost_after_retry: u64,
}

impl std::fmt::Display for Counts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} kills, {} acknowledged inserts of which {} missing after the kill; {} \
             unacknowledged inserts written again ({} were already stored), {} missing after an \
             acknowledged retry",
            self.kills,
            self.acknowledged,
            self.lost_after_ok,
            self.unacknowledged,
            self.stored_before_retry,
            self.lost_after_retry
        )
    }
}

fn adapter(server: &VictoriaTracesServer, barrier: bool) -> VictoriaTraces {
    if barrier {
        server.adapter()
    } else {
        server.plain_adapter()
    }
}

/// The start times of the spans stored in `window`; no record may come back
/// twice.
async fn times(
    adapter: &VictoriaTraces,
    tenant: &TenantId,
    window: Window,
) -> Result<BTreeSet<u64>> {
    let page = adapter
        .time_range(Call::new(tenant), Signal::Spans, window, 10_000)
        .await?;
    ensure!(!page.truncated, "too many rows to check");
    let times: BTreeSet<u64> = page.rows.iter().map(|r| r.time_ns).collect();
    ensure!(
        times.len() == page.rows.len(),
        "a record was returned twice"
    );
    Ok(times)
}

/// Kill the server while inserts are in flight, restart it, count the
/// acknowledged rows that are gone, write every other row once more under its
/// own batch ID and count those still missing.
async fn kill_during_insert(server: &mut VictoriaTracesServer, plan: Plan) -> Result<Counts> {
    let tenant = TenantId::new(format!("proof-crash-{}", plan.barrier))?;
    let base = now_ns()? - HOUR_NS;
    let started = Instant::now();
    let next = Arc::new(AtomicU64::new(1));
    let mut counts = Counts::default();
    while counts.kills < plan.kills && started.elapsed() < plan.budget {
        let first = next.load(Ordering::SeqCst);
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = JoinSet::new();
        for _ in 0..plan.writers {
            let adapter = adapter(server, plan.barrier);
            let (tenant, next, stop) = (tenant.clone(), next.clone(), stop.clone());
            let each = plan.each;
            writers.spawn(async move {
                let mut done = Vec::new();
                while done.len() < each && !stop.load(Ordering::SeqCst) {
                    let n = next.fetch_add(1, Ordering::SeqCst);
                    let row = span(n, base + n, 0)?;
                    let written = write_one(&adapter, &tenant, row).await;
                    done.push((n, written.is_ok()));
                    if written.is_err() {
                        break;
                    }
                }
                anyhow::Ok(done)
            });
        }
        // A different point in the writers' work each time.
        let (soonest, latest) = plan.after;
        let step = u32::try_from(counts.kills * 37 % 100)?;
        sleep(soonest + (latest - soonest) * step / 100).await;
        stop.store(true, Ordering::SeqCst);
        server.restart().await?;
        counts.kills += 1;
        let mut written = Vec::new();
        while let Some(done) = writers.join_next().await {
            written.extend(done??);
        }

        let adapter = adapter(server, plan.barrier);
        let window = Window {
            start_ns: base + first,
            end_ns: base + next.load(Ordering::SeqCst),
        };
        let found = times(&adapter, &tenant, window).await?;
        for (n, acknowledged) in &written {
            if *acknowledged {
                counts.acknowledged += 1;
                counts.lost_after_ok += u64::from(!found.contains(&(base + n)));
                continue;
            }
            counts.unacknowledged += 1;
            counts.stored_before_retry += u64::from(found.contains(&(base + n)));
            write_one(&adapter, &tenant, span(*n, base + n, 0)?)
                .await
                .context("retry")?;
        }
        // A plain insert promises no visibility, so only the barrier's retries
        // are looked for.
        if plan.barrier {
            let found = times(&adapter, &tenant, window).await?;
            counts.lost_after_retry += written
                .iter()
                .filter(|(n, acknowledged)| !acknowledged && !found.contains(&(base + n)))
                .count() as u64;
        }
    }
    Ok(counts)
}

/// Fewer than this of kills, acknowledged or interrupted inserts proves too
/// little.
const FEWEST: u64 = 30;

async fn crash_retry(server: &mut VictoriaTracesServer) -> Result<String> {
    // The kills have to leave time for some writes to finish, and a write takes
    // as long as the store's data makes a snapshot take.
    let write = Duration::from_micros(u64::try_from(timed(server, true, 1, 9).await?.0)?);
    let counts = kill_during_insert(
        server,
        Plan {
            barrier: true,
            writers: 4,
            each: usize::MAX,
            kills: 30,
            budget: Duration::from_secs(600),
            after: (write * 2, write * 6),
        },
    )
    .await?;
    ensure!(
        counts.lost_after_ok == 0 && counts.lost_after_retry == 0,
        "{counts}"
    );
    ensure!(
        counts.kills >= FEWEST && counts.acknowledged >= FEWEST && counts.unacknowledged >= FEWEST,
        "too few to prove anything: {counts}"
    );
    // Kills can leave a write's snapshot behind; a later write removes those
    // that have gone stale.
    let left = server.snapshots().await?.len();
    sleep(Duration::from_secs(61)).await;
    let tenant = TenantId::new("proof-stale")?;
    write_one(&server.adapter(), &tenant, span(1, now_ns()? - HOUR_NS, 0)?).await?;
    let stale = server.snapshots().await?;
    ensure!(stale.is_empty(), "stale snapshots stay: {stale:?}");
    Ok(format!(
        "{counts}; killed {:.0} to {:.0} ms after the writers started; the kills left {left} \
         snapshots behind, all removed by a write 61 s later",
        (write * 2).as_secs_f64() * 1000.0,
        (write * 6).as_secs_f64() * 1000.0,
    ))
}

/// The negative control: the same check on an adapter that skips the barrier
/// must see acknowledged rows go missing.
async fn crash_control(server: &mut VictoriaTracesServer) -> Result<String> {
    let counts = kill_during_insert(
        server,
        Plan {
            barrier: false,
            writers: 8,
            each: 100,
            kills: 5,
            budget: Duration::from_secs(60),
            after: (Duration::from_millis(300), Duration::from_millis(300)),
        },
    )
    .await?;
    ensure!(counts.lost_after_ok > 0, "not caught: {counts}");
    Ok(format!("caught, without the barrier: {counts}"))
}

/// Run every proof; a failure does not stop the rest.
pub async fn run(server: &mut VictoriaTracesServer) -> Vec<Proof> {
    let mut proofs = Vec::new();
    let mut record = |name, result: Result<String>| {
        let (passed, detail) = match result {
            Ok(detail) => (true, detail),
            Err(error) => (false, format!("{error:#}")),
        };
        proofs.push(Proof {
            name,
            passed,
            detail,
        });
    };
    record("local_only", local_only(server));
    record("one_connection_per_write", one_connection(server).await);
    record("dropped_rows_are_refused", dropped_rows(server).await);
    record("snapshots_are_deleted", snapshots_are_deleted(server).await);
    record("barrier_cost", barrier_cost(server).await);
    record("crash_retry", crash_retry(server).await);
    record("crash_control_plain_insert", crash_control(server).await);
    proofs
}
