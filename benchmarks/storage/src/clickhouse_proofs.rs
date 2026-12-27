//! What the shared suite cannot see, checked on the running pinned server: the
//! ClickHouse declarations that need the store's own view, and the isolation of
//! the reader users and of the two signals' quotas and pools.

use crate::clickhouse::{database, query_id, user, ClickHouse, Pool, Role, SIGNALS};
use crate::clickhouse_server::{ClickHouseServer, QUOTA_QUERIES};
use crate::contract::{
    Adapter, AggregateQuery, AggregateResult, AttemptId, BatchId, Call, Data, LogData, RecordId,
    Row, Signal, SpanData, StoreError, TenantId, Window,
};
use crate::promote::Field;
use crate::suite::Harness;
use anyhow::{ensure, Context, Result};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::Span;
use serde::Serialize;
use std::collections::BTreeSet;
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout, Instant};

#[derive(Debug, Serialize)]
pub struct Proof {
    pub name: &'static str,
    pub passed: bool,
    pub detail: String,
}

const EVERYTHING: Window = Window {
    start_ns: 0,
    end_ns: u64::MAX,
};
const SECRET: &str = "canary-secret-7f3a";

fn log(id: &str, time: u64, body: usize) -> Result<Row> {
    Ok(Row {
        id: RecordId::new(id)?,
        data: Data::Log(Box::new(LogData {
            resource: None,
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            record: LogRecord {
                time_unix_nano: time,
                event_name: "x".repeat(body),
                ..Default::default()
            },
        })),
    })
}

fn span(id: &str, time: u64) -> Result<Row> {
    Ok(Row {
        id: RecordId::new(id)?,
        data: Data::Span(Box::new(SpanData {
            resource: None,
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            span: Span {
                start_time_unix_nano: time,
                ..Default::default()
            },
        })),
    })
}

fn logs(count: u64, body: usize) -> Result<Vec<Row>> {
    (1..=count)
        .map(|n| log(&format!("r{n}"), n, body))
        .collect()
}

async fn seen(adapter: &ClickHouse, tenant: &TenantId, signal: Signal) -> Result<usize> {
    let page = adapter
        .time_range(Call::new(tenant), signal, EVERYTHING, 5000)
        .await?;
    Ok(page.rows.len())
}

/// Rows the server holds for a tenant's logs, uncollapsed.
async fn kept(server: &ClickHouseServer, tenant: &TenantId, settings: &str) -> Result<u64> {
    let statement = format!(
        "SELECT count() FROM obs_logs.records WHERE tenant = '{}' {settings}",
        tenant.as_str()
    );
    Ok(server.admin(&statement).await?.parse()?)
}

/// One column of the finished query-log row of an attempt.
async fn logged(
    server: &ClickHouseServer,
    tenant: &TenantId,
    attempt: &AttemptId,
    column: &str,
) -> Result<String> {
    server.admin("SYSTEM FLUSH LOGS").await?;
    server
        .admin(&format!(
            "SELECT {column} FROM system.query_log WHERE query_id = '{}' \
             AND type != 'QueryStart' ORDER BY event_time_microseconds DESC LIMIT 1",
            query_id(tenant, attempt)
        ))
        .await
}

fn loopback_only(server: &ClickHouseServer) -> Result<String> {
    let pid = server.pid().context("not running")?.to_string();
    let output = Command::new("/usr/sbin/lsof")
        .args(["-nP", "-a", "-p", &pid, "-iTCP", "-sTCP:LISTEN", "-Fn"])
        .output()
        .context("running lsof")?;
    let text = String::from_utf8(output.stdout)?;
    let listening: Vec<&str> = text.lines().filter_map(|l| l.strip_prefix('n')).collect();
    let port = server.address().port();
    ensure!(
        listening == [format!("127.0.0.1:{port}")],
        "listening on {listening:?}"
    );
    Ok(format!("the server's only TCP listener is {listening:?}"))
}

/// The settings behind `synced_before_ack`, and evidence that the server calls
/// sync for an insert, for the writer of each signal. Neither shows that data
/// survives a power failure.
pub(crate) async fn durability(server: &ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    let default = server
        .admin("SELECT default FROM system.settings WHERE name = 'async_insert'")
        .await?;
    let tenant = TenantId::new("proof-sync")?;
    let mut details = Vec::new();
    for signal in SIGNALS {
        let ddl = server
            .admin(&format!(
                "SHOW CREATE TABLE {}.records FORMAT TSVRaw",
                database(signal)
            ))
            .await?;
        for setting in [
            "fsync_after_insert = 1",
            "fsync_part_directory = 1",
            "min_rows_to_fsync_after_merge = 1",
            "min_compressed_bytes_to_fsync_after_merge = 1",
        ] {
            ensure!(ddl.contains(setting), "{signal:?} lacks {setting}");
        }
        let writer = server.password(signal, Role::Writer);
        let reply = Pool::new(server.address(), user(signal, Role::Writer), writer)
            .send(&[], "SELECT getSetting('async_insert')".into())
            .await?;
        let asynchronous = String::from_utf8_lossy(&reply.body).trim().to_owned();
        ensure!(
            asynchronous == "false" || asynchronous == "0",
            "{signal:?} writer async_insert is {asynchronous}"
        );

        let attempt = AttemptId::new(format!("proof-sync-insert-{signal:?}"))?;
        let call = Call::new(&tenant).named(&attempt);
        let rows = match signal {
            Signal::Logs => logs(1, 8)?,
            Signal::Spans => vec![span("s1", 1)?],
        };
        adapter.write(call, &BatchId::new("b1")?, &rows).await?;
        let counts = logged(
            server,
            &tenant,
            &attempt,
            "concat(toString(ProfileEvents['FileSync']), ' ', \
             toString(ProfileEvents['DirectorySync']))",
        )
        .await?;
        let synced: Vec<u64> = counts.split(' ').filter_map(|n| n.parse().ok()).collect();
        ensure!(
            synced.len() == 2 && synced.iter().all(|n| *n > 0),
            "{signal:?} insert made {counts} file and directory syncs"
        );
        details.push(format!(
            "{signal:?}: table fsync settings set, writer async_insert {asynchronous}, one insert \
             made {} file and {} directory syncs",
            synced[0], synced[1]
        ));
    }
    Ok(format!(
        "{} (server async_insert default {default}); survival of a power failure is not tested",
        details.join("; ")
    ))
}

/// `query_id` is the attempt ID, and both time limits are the server's.
async fn attempts_and_limits(server: &ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    let tenant = TenantId::new("proof-limit")?;
    let rows = logs(1000, 2000)?;
    let write = AttemptId::new("proof-write")?;
    let call = Call::new(&tenant).named(&write);
    adapter.write(call, &BatchId::new("b1")?, &rows).await?;
    let kind = logged(server, &tenant, &write, "query_kind").await?;
    ensure!(kind == "Insert", "insert logged as {kind:?}");

    let slow_read = AttemptId::new("proof-slow-read")?;
    let call = Call::within(&tenant, Duration::from_millis(1)).named(&slow_read);
    let read = adapter
        .time_range(call, Signal::Logs, EVERYTHING, 1000)
        .await;
    ensure!(read == Err(StoreError::TimedOut), "read: {read:?}");
    let slow_write = AttemptId::new("proof-slow-write")?;
    let call = Call::within(&tenant, Duration::from_millis(1)).named(&slow_write);
    let written = adapter.write(call, &BatchId::new("b2")?, &rows).await;
    ensure!(written == Err(StoreError::TimedOut), "write: {written:?}");
    for attempt in [&slow_read, &slow_write] {
        let code = logged(server, &tenant, attempt, "exception_code").await?;
        ensure!(code == "159", "{attempt:?} ended with code {code:?}");
    }
    // Two tenants choosing one attempt ID, with both inserts running at once.
    let other = TenantId::new("proof-limit-other")?;
    let shared = AttemptId::new("proof-shared")?;
    let batch = BatchId::new("shared")?;
    let (first, second) = tokio::join!(
        adapter.write(Call::new(&tenant).named(&shared), &batch, &rows),
        adapter.write(Call::new(&other).named(&shared), &batch, &rows),
    );
    first.context("the first tenant")?;
    second.context("the second tenant")?;
    for tenant in [&tenant, &other] {
        let kind = logged(server, tenant, &shared, "query_kind").await?;
        ensure!(kind == "Insert", "{tenant:?}: {kind:?}");
    }
    // Without a per-call limit the user's own maximum still applies.
    for (role, limit) in [(Role::Reader, "2"), (Role::Writer, "10")] {
        for signal in SIGNALS {
            let pool = adapter.pool(signal, role);
            let own = pool
                .send(&[], "SELECT getSetting('max_execution_time')".into())
                .await?;
            let own = String::from_utf8_lossy(&own.body).trim().to_owned();
            ensure!(own == limit, "{signal:?} {role:?} limit is {own}");
            let over = pool
                .send(&[("max_execution_time", "100".into())], "SELECT 1".into())
                .await?;
            ensure!(over.code == Some(452), "a longer limit: {:?}", over.code);
        }
    }
    Ok(
        "query_log holds tenant:attempt; two tenants' inserts under one attempt ID both ran; \
        1 ms ends a read and an insert with server code 159; users default to 2 s and 10 s and \
        cannot raise them"
            .into(),
    )
}

/// A batch written again is stored again and read once, by aggregates too,
/// because the store is set to remember no batch.
async fn replay(server: &mut ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    for signal in SIGNALS {
        let ddl = server
            .admin(&format!(
                "SHOW CREATE TABLE {}.records FORMAT TSVRaw",
                database(signal)
            ))
            .await?;
        ensure!(
            ddl.contains("non_replicated_deduplication_window = 0"),
            "{signal:?} deduplicates blocks: {ddl}"
        );
    }
    let tenant = TenantId::new("proof-replay")?;
    let call = Call::new(&tenant);
    let rows = logs(3, 8)?;
    let batch = BatchId::new("first")?;
    let count = AggregateQuery::Count {
        group_by: Field::Service,
    };
    let three = AggregateResult::Count(vec![(None, 3)]);
    adapter.write(call, &batch, &rows).await?;
    adapter.write(call, &batch, &rows).await?;
    server.restart().await?;
    adapter.write(call, &batch, &rows).await?;
    let stored = kept(server, &tenant, "").await?;
    let read = seen(adapter, &tenant, Signal::Logs).await?;
    let counted = adapter
        .aggregate(call, Signal::Logs, count, EVERYTHING)
        .await?;
    ensure!(
        (stored, read) == (9, 3) && counted == three,
        "three writes of three rows: {stored} stored, {read} read, counted {counted:?}"
    );
    // Other rows under a batch ID already used are not dropped.
    adapter.write(call, &batch, &[log("other", 9, 8)?]).await?;
    let read = seen(adapter, &tenant, Signal::Logs).await?;
    ensure!(read == 4, "other rows under a used batch ID: {read} read");
    Ok(
        "three writes of one batch, one after a killed server, are stored three times and read \
        and counted once; other rows under the same batch ID are kept"
            .into(),
    )
}

/// Kills the crash check makes, unless it runs out of time first.
const KILLS: u64 = 60;
/// Fewer than this, or fewer inserts caught in flight, proves too little.
const FEWEST_KILLS: u64 = 30;
/// No new kill starts after this long.
const KILL_BUDGET: Duration = Duration::from_secs(90);

/// Kill the server while inserts are in flight, restart it, write every batch
/// that was not acknowledged once more under its own ID, and require every
/// row of every batch. Losing one here is losing a record the caller was told is
/// stored. A batch holds one row in each of `days` days.
async fn crash_retry(server: &mut ClickHouseServer, days: u64) -> Result<String> {
    let tenant = TenantId::new(format!("proof-crash-{days}"))?;
    let started = Instant::now();
    let next = Arc::new(AtomicU64::new(1));
    let (mut kills, mut unacknowledged, mut stored_before_retry) = (0, 0, 0);
    let (mut lost_after_ok, mut lost_after_retry, mut partly_stored) = (0, 0, 0);
    while kills < KILLS && started.elapsed() < KILL_BUDGET {
        let first = next.load(Ordering::SeqCst);
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = JoinSet::new();
        // Twelve at once, over three adapters' pools.
        for _ in 0..3 {
            let adapter = Arc::new(server.adapter());
            for _ in 0..4 {
                let (adapter, tenant) = (adapter.clone(), tenant.clone());
                let (next, stop) = (next.clone(), stop.clone());
                writers.spawn(async move {
                    let mut done = Vec::new();
                    while !stop.load(Ordering::SeqCst) {
                        let n = next.fetch_add(1, Ordering::SeqCst);
                        let (batch, rows) = crash_batch(n, days)?;
                        let written = adapter.write(Call::new(&tenant), &batch, &rows).await;
                        done.push((n, written.is_ok()));
                        if written.is_err() {
                            break;
                        }
                    }
                    anyhow::Ok(done)
                });
            }
        }
        // A different point in the writers' work each time.
        sleep(Duration::from_millis(40 + (kills * 17) % 40)).await;
        stop.store(true, Ordering::SeqCst);
        server.restart().await?;
        kills += 1;
        let mut written = Vec::new();
        while let Some(done) = writers.join_next().await {
            written.extend(done??);
        }

        let adapter = server.adapter();
        let numbers = (first, next.load(Ordering::SeqCst));
        let found = stored_rows(&adapter, &tenant, numbers, days).await?;
        for (n, acknowledged) in &written {
            let rows_of = |found: &BTreeSet<u64>| {
                (0..days)
                    .filter(|day| found.contains(&(day * DAY_NS + n)))
                    .count() as u64
            };
            if *acknowledged {
                lost_after_ok += u64::from(rows_of(&found) != days);
                continue;
            }
            unacknowledged += 1;
            stored_before_retry += u64::from(rows_of(&found) == days);
            partly_stored += u64::from((1..days).contains(&rows_of(&found)));
            let (batch, rows) = crash_batch(*n, days)?;
            adapter
                .write(Call::new(&tenant), &batch, &rows)
                .await
                .context("retry")?;
        }
        let found = stored_rows(&adapter, &tenant, numbers, days).await?;
        lost_after_retry += written
            .iter()
            .filter(|(n, acknowledged)| {
                !acknowledged && !(0..days).all(|day| found.contains(&(day * DAY_NS + n)))
            })
            .count() as u64;
    }
    let counts = format!(
        "{kills} kills, batches over {days} day(s), {unacknowledged} unacknowledged inserts \
         written again ({stored_before_retry} were already stored whole, {partly_stored} in \
         part), {lost_after_retry} batches not whole after an acknowledged retry, \
         {lost_after_ok} not whole after an acknowledged first write"
    );
    ensure!(lost_after_retry == 0 && lost_after_ok == 0, "{counts}");
    ensure!(
        kills >= FEWEST_KILLS && unacknowledged >= FEWEST_KILLS,
        "too few to prove anything: {counts}"
    );

    // The batches stored twice by these retries are one record each to an
    // aggregate too.
    let batches = next.load(Ordering::SeqCst) - 1;
    let window = Window {
        start_ns: 1,
        end_ns: (days - 1) * DAY_NS + batches + 1,
    };
    let count = AggregateQuery::Count {
        group_by: Field::Service,
    };
    let got = server
        .adapter()
        .aggregate(Call::new(&tenant), Signal::Logs, count, window)
        .await?;
    ensure!(
        got == AggregateResult::Count(vec![(None, days * batches)]),
        "{batches} batches of {days} records counted as {got:?}"
    );
    Ok(counts)
}

const DAY_NS: u64 = 86_400_000_000_000;

/// The batch numbered `n` and its rows, the same each time they are asked for.
/// The row of day `d` has the time `d` days after `n`.
fn crash_batch(n: u64, days: u64) -> Result<(BatchId, Vec<Row>)> {
    let rows = (0..days)
        .map(|day| log(&format!("c{n}-{day}"), day * DAY_NS + n, 200))
        .collect::<Result<_>>()?;
    Ok((BatchId::new(format!("c{n}"))?, rows))
}

/// The times of the rows stored for the batches numbered `from..to`.
async fn stored_rows(
    adapter: &ClickHouse,
    tenant: &TenantId,
    (from, to): (u64, u64),
    days: u64,
) -> Result<BTreeSet<u64>> {
    let mut found = BTreeSet::new();
    for day in 0..days {
        let window = Window {
            start_ns: day * DAY_NS + from,
            end_ns: day * DAY_NS + to,
        };
        found.extend(times(adapter, tenant, window).await?);
    }
    Ok(found)
}

/// The times of the log rows a query returns; no record may come back twice.
async fn times(adapter: &ClickHouse, tenant: &TenantId, window: Window) -> Result<BTreeSet<u64>> {
    let page = adapter
        .time_range(Call::new(tenant), Signal::Logs, window, 9000)
        .await?;
    ensure!(!page.truncated, "too many rows to check");
    let times: BTreeSet<u64> = page.rows.iter().map(|r| r.time_ns).collect();
    ensure!(
        times.len() == page.rows.len(),
        "a record was returned twice"
    );
    Ok(times)
}

/// What the deletion method leaves behind, and what a timed-out one does.
async fn deletion(server: &ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    let tenant = TenantId::new("proof-delete")?;
    let call = Call::new(&tenant);
    adapter
        .write(call, &BatchId::new("b1")?, &logs(2000, 200)?)
        .await?;
    let first = RecordId::new("r1")?;
    adapter
        .delete(call, Signal::Logs, std::slice::from_ref(&first))
        .await?;
    let visible = kept(server, &tenant, "").await?;
    let physical = kept(server, &tenant, "SETTINGS apply_deleted_mask = 0").await?;
    ensure!(
        visible == 1999 && physical == 2000,
        "{visible} visible, {physical} physical"
    );
    let short = Call::within(&tenant, Duration::from_millis(1));
    let second = RecordId::new("r2")?;
    let result = adapter
        .delete(short, Signal::Logs, std::slice::from_ref(&second))
        .await;
    ensure!(
        result == Err(StoreError::TimedOut),
        "1 ms delete: {result:?}"
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    let after = kept(server, &tenant, "").await?;
    adapter
        .delete(call, Signal::Logs, std::slice::from_ref(&second))
        .await?;
    let repeated = kept(server, &tenant, "").await?;
    ensure!(repeated == 1998, "after asking again {repeated}");

    // As many IDs as are allowed, each as long as one may be, with a row at
    // each end of the list and one in the middle.
    let long = |n: usize| format!("{n:-<128}");
    let spread = [0, 5000, 9999];
    let rows: Vec<Row> = spread
        .iter()
        .map(|n| log(&long(*n), 5000 + *n as u64, 8))
        .collect::<Result<_>>()?;
    adapter.write(call, &BatchId::new("long")?, &rows).await?;
    let ids: Vec<RecordId> = (0..10_000)
        .map(|n| RecordId::new(long(n)))
        .collect::<Result<_, _>>()?;
    adapter
        .delete(call, Signal::Logs, &ids)
        .await
        .context("10,000 IDs")?;
    let left = kept(server, &tenant, "").await?;
    ensure!(left == 1998, "after 10,000 IDs {left}");
    Ok(format!(
        "a deleted row is hidden at once while its bytes remain; a delete that returned TimedOut \
         {} applied a second later; 10,000 IDs of 128 characters are accepted",
        if after == 1998 { "was" } else { "was not" }
    ))
}

/// A listener that counts who reaches it.
struct Canary {
    port: u16,
    hits: Arc<AtomicUsize>,
    _task: JoinSet<()>,
}

impl Canary {
    async fn start() -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        let hits = Arc::new(AtomicUsize::new(0));
        let counted = hits.clone();
        let mut task = JoinSet::new();
        task.spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                counted.fetch_add(1, Ordering::SeqCst);
                let mut request = [0; 4096];
                let _ = timeout(Duration::from_millis(500), client.read(&mut request)).await;
                let body = format!("{SECRET}\n");
                let reply = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = client.write_all(reply.as_bytes()).await;
            }
        });
        Ok(Canary {
            port,
            hits,
            _task: task,
        })
    }

    fn hits(&self) -> usize {
        self.hits.load(Ordering::SeqCst)
    }
}

/// Each signal's users, holding only their own credentials, try to reach out of
/// their grants. Every attempt must be refused for want of a right, not for bad
/// syntax, and the canary must stay untouched.
async fn isolation(server: &ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    let canary = Canary::start().await?;
    let port = canary.port;
    let files = server.directory().join("user_files");
    std::fs::create_dir_all(&files)?;
    std::fs::write(files.join("canary.csv"), format!("{SECRET}\n"))?;

    // The administrator can do these, so a refusal is not for lack of a canary.
    let url = format!("SELECT * FROM url('http://127.0.0.1:{port}/a', CSV, 'a String')");
    ensure!(server.admin(&url).await? == SECRET, "url as admin");
    let file = "SELECT * FROM file('canary.csv', CSV, 'a String')";
    ensure!(server.admin(file).await? == SECRET, "file as admin");
    let remote = format!("SELECT * FROM remote('127.0.0.1:{port}', system.one)");
    let before = canary.hits();
    let _ = server.admin(&remote).await;
    ensure!(canary.hits() > before, "remote as admin did not connect");
    let baseline = canary.hits();

    let mut refused = 0;
    for signal in SIGNALS {
        let other = if signal == Signal::Logs {
            Signal::Spans
        } else {
            Signal::Logs
        };
        let own = database(signal);
        // Refused to the reader and the writer alike.
        let outside = [
            format!("SELECT * FROM url('http://127.0.0.1:{port}/u', CSV, 'a String')"),
            format!("SELECT * FROM remote('127.0.0.1:{port}', system.one)"),
            format!("SELECT * FROM remoteSecure('127.0.0.1:{port}', system.one)"),
            format!(
                "SELECT * FROM s3('http://127.0.0.1:{port}/bucket/key', NOSIGN, CSV, 'a String')"
            ),
            file.to_owned(),
            format!(
                "INSERT INTO FUNCTION url('http://127.0.0.1:{port}/i', CSV, 'a String') \
                 VALUES ('x')"
            ),
            "INSERT INTO FUNCTION file('written.csv', CSV, 'a String') VALUES ('x')".into(),
            format!(
                "CREATE TABLE {own}.sink (a String) ENGINE = URL('http://127.0.0.1:{port}/e', CSV)"
            ),
            format!("SELECT count() FROM {}.records", database(other)),
            "SELECT name FROM system.users".into(),
            "SELECT query FROM system.query_log".into(),
            format!("CREATE USER intruder_{own}"),
            format!("GRANT SELECT ON *.* TO {}", user(signal, Role::Reader)),
        ];
        let reader = [
            format!("DELETE FROM {own}.records WHERE 1"),
            format!("INSERT INTO {own}.records (tenant) VALUES ('x')"),
            "SELECT 1 SETTINGS readonly = 0".into(),
            "SELECT 1 SETTINGS max_execution_time = 100".into(),
            "SELECT 1 SETTINGS max_execution_time = 0".into(),
            "SELECT 1 SETTINGS max_threads = 1".into(),
            "SET max_threads = 1".into(),
        ];
        let writer = [
            format!("SELECT payload FROM {own}.records"),
            "SELECT 1 SETTINGS async_insert = 1".into(),
            "SELECT 1 SETTINGS max_execution_time = 0".into(),
        ];
        for (role, extra) in [(Role::Reader, &reader[..]), (Role::Writer, &writer[..])] {
            let pool = adapter.pool(signal, role);
            for statement in outside.iter().chain(extra) {
                let reply = pool.send(&[], statement.clone().into_bytes()).await?;
                let body = String::from_utf8_lossy(&reply.body);
                // Access denied, read-only, or outside a setting's constraint.
                ensure!(
                    matches!(reply.code, Some(497 | 164 | 452)) && !body.contains(SECRET),
                    "{signal:?} {role:?} {statement}: {} {body}",
                    reply.status
                );
                refused += 1;
            }
        }
        // The same settings as URL parameters.
        let pool = adapter.pool(signal, Role::Reader);
        for (name, value) in [
            ("readonly", "0"),
            ("readonly", "2"),
            ("max_execution_time", "100"),
            ("max_execution_time", "0"),
            // Naming the value a setting already has is not a change, and
            // is let through; this asks for another.
            ("max_memory_usage", "1000000000000"),
            ("allow_ddl", "0"),
        ] {
            let reply = pool
                .send(&[(name, value.to_owned())], "SELECT 1".into())
                .await?;
            ensure!(
                matches!(reply.code, Some(497 | 164 | 452)),
                "{signal:?} {name}={value}: {} {:?}",
                reply.status,
                reply.code
            );
            refused += 1;
        }
    }
    ensure!(
        canary.hits() == baseline,
        "the canary was reached {} times",
        canary.hits() - baseline
    );
    ensure!(!files.join("written.csv").exists(), "a file was written");
    Ok(format!(
        "{refused} url, remote, s3, file, cross-signal, system, access and settings attempts \
         refused; the canary, which the administrator reaches, saw none"
    ))
}

/// Exhaust one signal's quota, then its pool; the other signal carries on.
async fn quotas_and_pools(server: &ClickHouseServer, adapter: &ClickHouse) -> Result<String> {
    let tenant = TenantId::new("proof-quota")?;
    let call = Call::new(&tenant);
    let batch = std::cell::Cell::new(0);
    let write = |signal| {
        batch.set(batch.get() + 1);
        let n = batch.get();
        async move {
            let row = match signal {
                Signal::Logs => log("q", n, 8),
                Signal::Spans => span("q", n),
            }?;
            let id = BatchId::new(format!("q{n}"))?;
            Ok::<_, anyhow::Error>(adapter.write(call, &id, &[row]).await)
        }
    };
    let read = |signal| adapter.time_range(call, signal, EVERYTHING, 10);
    let limit = |signal, role, queries| {
        let user = user(signal, role);
        format!("ALTER QUOTA {user} FOR INTERVAL 1 minute MAX queries = {queries} TO {user}")
    };
    let over = |error: &StoreError| matches!(error, StoreError::Refused { message, .. } if message.contains("QUOTA_EXCEEDED"));

    for role in [Role::Reader, Role::Writer] {
        server.admin(&limit(Signal::Logs, role, 1)).await?;
        let mut exhausted = false;
        for _ in 0..3 {
            let result = match role {
                Role::Reader => read(Signal::Logs).await.map(drop),
                Role::Writer => write(Signal::Logs).await?,
            };
            if result.as_ref().is_err_and(over) {
                exhausted = true;
                break;
            }
        }
        ensure!(exhausted, "the logs {role:?} quota did not run out");
        // Everything that is not that user still works.
        write(Signal::Spans).await?.context("spans write")?;
        read(Signal::Spans).await.context("spans read")?;
        match role {
            Role::Reader => write(Signal::Logs).await?.context("logs write")?,
            Role::Writer => drop(read(Signal::Logs).await.context("logs read")?),
        }
        server
            .admin(&limit(Signal::Logs, role, QUOTA_QUERIES))
            .await?;
    }
    read(Signal::Logs).await.context("logs read, restored")?;

    let held = adapter.pool(Signal::Logs, Role::Reader).hold().await;
    ensure!(held.is_some(), "pool closed");
    let waiting = timeout(Duration::from_millis(500), read(Signal::Logs)).await;
    ensure!(waiting.is_err(), "a read got past a full pool");
    timeout(Duration::from_secs(5), read(Signal::Spans))
        .await
        .context("spans read behind a full logs pool")??;
    Ok(
        "with the logs reader or writer quota spent, or the logs reader pool full, spans reads \
        and writes and the other logs role carry on; the server's merges and memory stay shared"
            .into(),
    )
}

/// Run every proof; a failure does not stop the rest.
pub async fn run(server: &mut ClickHouseServer) -> Vec<Proof> {
    let adapter = server.adapter();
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
    record("loopback_only", loopback_only(server));
    record("durability_configured", durability(server, &adapter).await);
    record(
        "attempts_and_limits",
        attempts_and_limits(server, &adapter).await,
    );
    record("batch_replay", replay(server, &adapter).await);
    record("crash_retry", crash_retry(server, 1).await);
    record("crash_retry_two_days", crash_retry(server, 2).await);
    record("deletion", deletion(server, &adapter).await);
    record("reader_isolation", isolation(server, &adapter).await);
    record(
        "quota_and_pool_isolation",
        quotas_and_pools(server, &adapter).await,
    );
    proofs
}
