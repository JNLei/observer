//! TEST-064: physical layouts of logs and spans inside the ClickHouse candidate,
//! measured on one pinned server. It compares layouts, not engines, and selects
//! nothing.
//!
//! A cell is one signal, one layout and one row count on a fresh server. Its
//! rows come from [`crate::layout_data`], and every answer a query gives is
//! checked against the generator before the query is timed.
//!
//! - L1: ordered by tenant, service and time, with a table from tenant and trace
//!   ID to the trace's first and last time. The lookup is written first, then the
//!   rows, so that a crash cannot leave rows the lookup misses.
//! - L2: the same order, no lookup, Bloom filters on trace ID and run ID.
//! - L3: daily partitions, ordered by tenant, service, operation (logs:
//!   severity), time and trace ID, with L1's lookup.
//! - L4: L1 with daily partitions, to tell L3's two changes apart.

use crate::clickhouse::{
    database, decode_page, encode_row, insert_statement, put_bytes, select_columns, Pool,
};
use crate::clickhouse_server::{columns, ClickHouseServer, TABLE_SETTINGS};
use crate::contract::{Data, Row, Signal};
use crate::layout_data::{
    needle, service_name, tenant_name, Answer, Class, Model, Query, Shape, BUCKET_NS, DAY_NS,
    NEWEST, RUN_LIMIT, START_NS,
};
use crate::suite::Harness;
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Map, Value as Json};
use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use tokio::time::{sleep, Instant};

/// Writers of a load, and clients of a query pass.
pub const CONCURRENCY: usize = 4;
/// Rows of one bulk insert.
pub const BULK_ROWS: u64 = 16_384;
/// Rows of one small insert, what Observer sends today.
pub const SMALL_ROWS: u64 = 20;
/// Queries of each class whose plan is read.
const EXPLAINED: usize = 50;
const GENERATORS: usize = 10;
/// Rows generated before their inserts are timed; about 3 GiB of memory.
const CHUNK_ROWS: u64 = 4_000_000;
const DISK_FLOOR_GB: u64 = 25;
/// The longest a reply to an insert or a query is waited for.
const INSERT_WAIT: Duration = Duration::from_secs(120);
/// Every query is run with the store's query caches off.
const QUERY_SETTINGS: [(&str, &str); 3] = [
    ("use_query_cache", "0"),
    ("use_query_condition_cache", "0"),
    ("use_uncompressed_cache", "0"),
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Layout {
    L1,
    L2,
    L3,
    L4,
}

impl Layout {
    pub fn parse(text: &str) -> Option<Self> {
        [Layout::L1, Layout::L2, Layout::L3, Layout::L4]
            .into_iter()
            .find(|l| l.name() == text)
    }

    pub fn name(self) -> &'static str {
        match self {
            Layout::L1 => "l1",
            Layout::L2 => "l2",
            Layout::L3 => "l3",
            Layout::L4 => "l4",
        }
    }

    /// Whether traces are found through a table of their time bounds.
    fn lookup(self) -> bool {
        self != Layout::L2
    }

    fn order(self, signal: Signal) -> &'static str {
        match (self, signal) {
            (Layout::L3, Signal::Logs) => "tenant, service, severity, time_ns, trace_id",
            (Layout::L3, Signal::Spans) => "tenant, service, operation, time_ns, trace_id",
            _ => "tenant, service, time_ns",
        }
    }

    /// The statements that create a signal's tables.
    pub fn ddl(self, signal: Signal) -> Vec<String> {
        let database = database(signal);
        let mut columns = columns(signal);
        if self == Layout::L2 {
            for (name, column) in [("trace_bf", "trace_id"), ("run_bf", "run_id")] {
                columns.push_str(&format!(
                    ", INDEX {name} {column} TYPE bloom_filter(0.01) GRANULARITY 1"
                ));
            }
        }
        let partition = if matches!(self, Layout::L3 | Layout::L4) {
            format!("PARTITION BY intDiv(time_ns, {DAY_NS}) ")
        } else {
            String::new()
        };
        // Severity, operation and trace ID are nullable columns.
        let nullable = if self == Layout::L3 {
            ", allow_nullable_key = 1"
        } else {
            ""
        };
        let mut statements = vec![format!(
            "CREATE TABLE {database}.records ({columns}) ENGINE = MergeTree {partition}ORDER BY \
             ({}) SETTINGS {TABLE_SETTINGS}{nullable}",
            self.order(signal)
        )];
        if self.lookup() {
            statements.push(format!(
                "CREATE TABLE {database}.traces (tenant LowCardinality(String), trace_id String, \
                 min_ns SimpleAggregateFunction(min, UInt64), \
                 max_ns SimpleAggregateFunction(max, UInt64)) ENGINE = AggregatingMergeTree \
                 ORDER BY (tenant, trace_id) SETTINGS {TABLE_SETTINGS}"
            ));
        }
        statements
    }
}

/// The statement of a class, without its output format. `collapse` hides the
/// copies a replayed batch leaves, as the adapter does.
fn statement(signal: Signal, class: Class, collapse: bool) -> (String, &'static str) {
    let database = database(signal);
    let one = if collapse {
        " LIMIT 1 BY time_ns, record_id, payload"
    } else {
        ""
    };
    let scope = "tenant = {tenant:String} AND time_ns >= {start:UInt64} AND time_ns < {end:UInt64}";
    let service = "service = {service:String}";
    let error = match signal {
        Signal::Logs => "severity >= 17",
        Signal::Spans => "status = 2",
    };
    let columns = select_columns(signal);
    let rows = |filter: String, order: &str, limit: usize| {
        let sql = format!(
            "SELECT {columns} FROM {database}.records WHERE {scope}{filter} \
             ORDER BY {order}{one} LIMIT {limit}"
        );
        (sql, "RowBinary")
    };
    let newest = "time_ns DESC, record_id";
    let oldest = "time_ns, record_id";
    match class {
        Class::Newest => rows(format!(" AND {service}"), newest, NEWEST),
        Class::ErrorBuckets => (
            format!(
                "SELECT intDiv(time_ns, {BUCKET_NS}) * {BUCKET_NS} AS bucket, count() FROM \
                 (SELECT time_ns FROM {database}.records WHERE {scope} AND {service} AND {error}\
                 {one}) GROUP BY bucket ORDER BY bucket"
            ),
            "TSV",
        ),
        Class::TracePresent | Class::TraceAbsent | Class::TraceOtherTenant => {
            rows(" AND trace_id = {trace:String}".into(), oldest, RUN_LIMIT)
        }
        Class::Errors => rows(format!(" AND {error}"), newest, NEWEST),
        Class::Run => rows(" AND run_id = {run:String}".into(), oldest, RUN_LIMIT),
        Class::Last if signal == Signal::Logs => rows(
            " AND position(payload, {needle:String}) > 0".into(),
            newest,
            NEWEST,
        ),
        Class::Last => (
            format!(
                "SELECT operation, s[greatest(1, intDiv(950 * length(s) + 999, 1000))] FROM \
                 (SELECT operation, arraySort(groupArray(duration)) AS s FROM \
                 (SELECT operation, duration FROM {database}.records WHERE {scope}{one}) \
                 GROUP BY operation) ORDER BY operation"
            ),
            "TSV",
        ),
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn params(query: &Query, start_ns: u64, end_ns: u64, id: String) -> Vec<(&'static str, String)> {
    let mut params: Vec<(&'static str, String)> = QUERY_SETTINGS
        .iter()
        .map(|(name, value)| (*name, (*value).to_owned()))
        .collect();
    params.extend([
        ("query_id", id),
        ("param_tenant", tenant_name(query.tenant)),
        ("param_start", start_ns.to_string()),
        ("param_end", end_ns.to_string()),
        ("param_service", service_name(query.service)),
        ("param_trace", hex(&query.trace)),
        ("param_run", query.run_id()),
        ("param_needle", needle(query.needle)),
    ]);
    params
}

async fn ask(pool: &Pool, params: &[(&str, String)], statement: String) -> Result<Vec<u8>> {
    let reply = pool.send(params, statement.into_bytes()).await?;
    ensure!(
        reply.status == 200 && reply.code.is_none(),
        "{}",
        String::from_utf8_lossy(&reply.body[..reply.body.len().min(600)])
    );
    Ok(reply.body.to_vec())
}

async fn sql(pool: &Pool, statement: impl Into<String>) -> Result<String> {
    let body = ask(pool, &[], statement.into()).await?;
    Ok(String::from_utf8(body)?.trim_end().to_owned())
}

/// The rows of a tab-separated reply.
fn table_of(text: &str) -> Vec<Vec<&str>> {
    text.lines().map(|l| l.split('\t').collect()).collect()
}

fn number(text: &str) -> Result<u64> {
    text.parse()
        .with_context(|| format!("not a number: {text:?}"))
}

fn micros() -> u64 {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    since.map_or(0, |d| d.as_micros() as u64)
}

/// Free space where `directory` is, in GiB.
fn free_gb(directory: &Path) -> Result<u64> {
    let output = Command::new("/bin/df").arg("-k").arg(directory).output()?;
    let text = String::from_utf8(output.stdout)?;
    let line = text.lines().nth(1).context("df printed nothing")?;
    let kib = number(line.split_whitespace().nth(3).context("df columns")?)?;
    Ok(kib >> 20)
}

fn check_disk(directory: &Path) -> Result<()> {
    let free = free_gb(directory)?;
    ensure!(free >= DISK_FLOOR_GB, "only {free} GiB free: stopping");
    Ok(())
}

/// One insert's row data.
#[derive(Default)]
struct Batch {
    rows: Vec<u8>,
    lookup: Vec<u8>,
    count: u64,
    /// The protobuf bytes of the records: the raw input.
    payload: u64,
}

fn encode_batch(rows: &[(u8, Row)], lookup: bool) -> Result<Batch> {
    let mut batch = Batch {
        rows: Vec::with_capacity(rows.len() * 1024),
        ..Batch::default()
    };
    let mut traces: BTreeMap<(u8, String), (u64, u64)> = BTreeMap::new();
    for (tenant, row) in rows {
        batch.payload += encode_row(&mut batch.rows, &tenant_name(*tenant), row)? as u64;
        batch.count += 1;
        if lookup {
            let id = match &row.data {
                Data::Log(log) => &log.record.trace_id,
                Data::Span(span) => &span.span.trace_id,
            };
            let time = row.data.time_ns();
            let bounds = traces.entry((*tenant, hex(id))).or_insert((time, time));
            *bounds = (bounds.0.min(time), bounds.1.max(time));
        }
    }
    for ((tenant, trace), (min, max)) in traces {
        put_bytes(&mut batch.lookup, tenant_name(tenant).as_bytes());
        put_bytes(&mut batch.lookup, trace.as_bytes());
        batch.lookup.extend_from_slice(&min.to_le_bytes());
        batch.lookup.extend_from_slice(&max.to_le_bytes());
    }
    batch.rows.shrink_to_fit();
    Ok(batch)
}

/// The batch of rows `from..to` of the data.
fn generate(shape: Shape, signal: Signal, layout: Layout, from: u64, to: u64) -> Result<Batch> {
    let rows: Vec<(u8, Row)> = (from..to)
        .map(|i| (shape.record(i).tenant, shape.row(signal, i)))
        .collect();
    encode_batch(&rows, layout.lookup())
}

/// Write a batch: its traces' bounds first, then its rows.
async fn insert(pool: &Pool, signal: Signal, batch: Batch) -> Result<()> {
    // The server's default would gather inserts in memory first.
    let synchronous = ("async_insert", "0".to_owned());
    if !batch.lookup.is_empty() {
        let statement = format!("INSERT INTO {}.traces FORMAT RowBinary", database(signal));
        let params = [("query", statement), synchronous.clone()];
        let reply = pool.send(&params, batch.lookup).await?;
        ensure!(
            reply.status == 200 && reply.code.is_none(),
            "lookup insert: {}",
            String::from_utf8_lossy(&reply.body)
        );
    }
    let params = [("query", insert_statement(signal)), synchronous];
    let reply = pool.send(&params, batch.rows).await?;
    ensure!(
        reply.status == 200 && reply.code.is_none(),
        "insert: {}",
        String::from_utf8_lossy(&reply.body)
    );
    Ok(())
}

#[derive(Default)]
struct Loaded {
    /// Time the writers took, without the time spent generating.
    seconds: f64,
    rows: u64,
    row_bytes: u64,
    lookup_bytes: u64,
    payload_bytes: u64,
    /// Chunks generated, each before its inserts were timed.
    chunks: u64,
}

/// Which rows a load writes, and in inserts of how many.
#[derive(Clone, Copy)]
struct Plan {
    shape: Shape,
    signal: Signal,
    layout: Layout,
    rows: u64,
    per_insert: u64,
    /// Write only every `every`th insert's rows.
    every: u64,
}

/// The inserts numbered `numbers`, generated on [`GENERATORS`] threads.
fn chunk_of(plan: Plan, numbers: &[u64]) -> Result<VecDeque<Batch>> {
    let next = AtomicU64::new(0);
    let done = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..GENERATORS)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let at = next.fetch_add(1, Ordering::SeqCst) as usize;
                        let Some(n) = numbers.get(at) else { break };
                        let from = n * plan.per_insert;
                        let to = (from + plan.per_insert).min(plan.rows);
                        let batch = generate(plan.shape, plan.signal, plan.layout, from, to)?;
                        done.push((at, batch));
                    }
                    anyhow::Ok(done)
                })
            })
            .collect();
        let mut done = Vec::new();
        for thread in threads {
            done.extend(thread.join().expect("a generator")?);
        }
        anyhow::Ok(done)
    });
    let mut done = done?;
    done.sort_unstable_by_key(|d| d.0);
    Ok(done.into_iter().map(|d| d.1).collect())
}

/// Write the plan's rows at [`CONCURRENCY`]. A chunk of [`CHUNK_ROWS`] is
/// generated, then inserted against the clock, so that the generator neither
/// limits the rate nor competes with the server while it is measured.
async fn load(pool: Arc<Pool>, plan: Plan, directory: &Path) -> Result<Loaded> {
    let inserts = plan.rows.div_ceil(plan.per_insert);
    let numbers: Vec<u64> = (0..inserts).step_by(plan.every as usize).collect();
    let per_chunk = CHUNK_ROWS.div_ceil(plan.per_insert) as usize;
    let mut total = Loaded::default();
    for chunk in numbers.chunks(per_chunk) {
        let queue = tokio::task::block_in_place(|| chunk_of(plan, chunk))?;
        check_disk(directory)?;
        for batch in &queue {
            total.rows += batch.count;
            total.row_bytes += batch.rows.len() as u64;
            total.lookup_bytes += batch.lookup.len() as u64;
            total.payload_bytes += batch.payload;
        }
        total.chunks += 1;
        let queue = Arc::new(Mutex::new(queue));
        // New connections: the server may have closed ones left idle.
        let pool = Arc::new(pool.sibling(INSERT_WAIT));
        let started = Instant::now();
        let mut writers = JoinSet::new();
        for _ in 0..CONCURRENCY {
            let (pool, queue) = (pool.clone(), queue.clone());
            let directory = directory.to_owned();
            writers.spawn(async move {
                let mut written = 0u64;
                loop {
                    let Some(batch) = queue.lock().await.pop_front() else {
                        break;
                    };
                    insert(&pool, plan.signal, batch).await?;
                    written += 1;
                    if written.is_multiple_of(64) {
                        check_disk(&directory)?;
                    }
                }
                anyhow::Ok(())
            });
        }
        while let Some(done) = writers.join_next().await {
            done??;
        }
        total.seconds += started.elapsed().as_secs_f64();
    }
    Ok(total)
}

/// Wait until no merge has run and no part has changed for ten seconds.
async fn quiesce(control: &Pool, signal: Signal, directory: &Path) -> Result<()> {
    let database = database(signal);
    let state = format!(
        "SELECT (SELECT count() FROM system.merges WHERE database = '{database}'), \
         (SELECT cityHash64(arraySort(groupArray((table, name)))) FROM system.parts \
         WHERE active AND database = '{database}')"
    );
    let started = Instant::now();
    let (mut quiet, mut last) = (Instant::now(), String::new());
    loop {
        let now = sql(control, state.clone()).await?;
        if !now.starts_with("0\t") || now != last {
            quiet = Instant::now();
            last = now;
        }
        if quiet.elapsed() >= Duration::from_secs(10) {
            return Ok(());
        }
        ensure!(
            started.elapsed() < Duration::from_secs(1800),
            "merges did not finish"
        );
        check_disk(directory)?;
        sleep(Duration::from_millis(500)).await;
    }
}

/// What the server wrote for a signal's tables since `since`, from its part log,
/// and when its last merge ended.
async fn written(control: &Pool, signal: Signal, since: u64) -> Result<(Json, u64)> {
    let database = database(signal);
    sql(control, "SYSTEM FLUSH LOGS").await?;
    let filter = format!(
        "database = '{database}' AND toUnixTimestamp64Micro(event_time_microseconds) >= {since}"
    );
    let text = sql(
        control,
        format!(
            "SELECT table, event_type, count(), sum(size_in_bytes), sum(rows), \
             countIf(error != 0) FROM system.part_log WHERE {filter} \
             AND event_type IN ('NewPart', 'MergeParts') \
             GROUP BY table, event_type ORDER BY table, event_type"
        ),
    )
    .await?;
    let mut tables: Map<String, Json> = Map::new();
    let (mut first, mut merged) = (0, 0);
    for row in table_of(&text) {
        let [table, event, parts, bytes, rows, errors] = row[..] else {
            bail!("part log columns: {row:?}");
        };
        let bytes = number(bytes)?;
        match event {
            "NewPart" => first += bytes,
            _ => merged += bytes,
        }
        let entry = tables.entry(table).or_insert_with(|| json!({}));
        entry[event] = json!({
            "parts": number(parts)?, "bytes": bytes,
            "rows": number(rows)?, "errors": number(errors)?,
        });
    }
    let last = sql(
        control,
        format!(
            "SELECT toUnixTimestamp64Micro(max(event_time_microseconds)) FROM system.part_log \
             WHERE {filter} AND event_type = 'MergeParts'"
        ),
    )
    .await?;
    let report = json!({
        "tables": tables,
        "first_bytes": first,
        "merge_bytes": merged,
        "written_over_first": (first + merged) as f64 / first.max(1) as f64,
    });
    Ok((report, number(&last).unwrap_or(0)))
}

/// Active parts, their sizes and the granules of the rows.
async fn sizes(control: &Pool, signal: Signal) -> Result<Json> {
    let database = database(signal);
    const COLUMNS: [&str; 11] = [
        "parts",
        "rows",
        "bytes_on_disk",
        "data_compressed_bytes",
        "data_uncompressed_bytes",
        "primary_key_size",
        "primary_key_bytes_in_memory",
        "marks",
        "marks_bytes",
        "secondary_indices_compressed_bytes",
        "secondary_indices_marks_bytes",
    ];
    let sums: Vec<String> = COLUMNS[1..].iter().map(|c| format!("sum({c})")).collect();
    let text = sql(
        control,
        format!(
            "SELECT table, count(), {} FROM system.parts WHERE active AND database = \
             '{database}' GROUP BY table ORDER BY table",
            sums.join(", ")
        ),
    )
    .await?;
    let mut tables: Map<String, Json> = Map::new();
    for row in table_of(&text) {
        let mut entry = Map::new();
        for (name, value) in COLUMNS.iter().zip(&row[1..]) {
            entry.insert((*name).into(), number(value)?.into());
        }
        tables.insert(row[0].into(), entry.into());
    }
    let text = sql(
        control,
        format!(
            "SELECT table, default_compression_codec, count(), sum(bytes_on_disk) FROM \
             system.parts WHERE active AND database = '{database}' GROUP BY table, \
             default_compression_codec ORDER BY table, default_compression_codec"
        ),
    )
    .await?;
    let mut codecs: Map<String, Json> = Map::new();
    for row in table_of(&text) {
        let [table, codec, parts, bytes] = row[..] else {
            bail!("codec columns: {row:?}");
        };
        let entry = codecs.entry(table).or_insert_with(|| json!({}));
        entry[codec] = json!({"parts": number(parts)?, "bytes_on_disk": number(bytes)?});
    }
    let granules = sql(
        control,
        format!(
            "SELECT countIf(rows_in_granule > 0), minIf(rows_in_granule, rows_in_granule > 0), \
             quantileExactIf(0.5)(rows_in_granule, rows_in_granule > 0), max(rows_in_granule) \
             FROM mergeTreeIndex('{database}', 'records')"
        ),
    )
    .await?;
    let g: Vec<&str> = granules.split('\t').collect();
    ensure!(g.len() == 4, "granules: {granules}");
    let rows_of_t0 = sql(
        control,
        format!("SELECT count() FROM {database}.records WHERE tenant = 't0'"),
    )
    .await?;
    let plan = sql(
        control,
        format!(
            "EXPLAIN json = 1, indexes = 1 SELECT record_id FROM {database}.records \
             WHERE tenant = 't0' FORMAT TSVRaw"
        ),
    )
    .await?;
    Ok(json!({
        "tables": tables,
        "codecs": codecs,
        "granules": {
            "count": number(g[0])?, "min_rows": number(g[1])?,
            "median_rows": number(g[2])?, "max_rows": number(g[3])?,
        },
        "large_tenant": {
            "rows": number(&rows_of_t0)?,
            "granules": plan_of(&plan)?.selected,
        },
    }))
}

/// What a query plan says about the indexes of its one table read.
#[derive(Default)]
struct Planned {
    initial: u64,
    selected: u64,
    /// Granules left after each skip index, by name.
    skip: BTreeMap<String, u64>,
}

fn plan_of(text: &str) -> Result<Planned> {
    fn walk(value: &Json, plan: &mut Planned) {
        match value {
            Json::Array(items) => items.iter().for_each(|v| walk(v, plan)),
            Json::Object(map) => {
                if let Some(Json::Array(indexes)) = map.get("Indexes") {
                    let granules = |i: &Json, key: &str| i[key].as_u64().unwrap_or(0);
                    if let (Some(first), Some(last)) = (indexes.first(), indexes.last()) {
                        plan.initial += granules(first, "Initial Granules");
                        plan.selected += granules(last, "Selected Granules");
                    }
                    for index in indexes.iter().filter(|i| i["Type"] == "Skip") {
                        let name = index["Name"].as_str().unwrap_or("skip").to_owned();
                        *plan.skip.entry(name).or_insert(0) += granules(index, "Selected Granules");
                    }
                }
                map.values().for_each(|v| walk(v, plan));
            }
            _ => {}
        }
    }
    let mut plan = Planned::default();
    walk(&serde_json::from_str(text)?, &mut plan);
    Ok(plan)
}

/// What one cell's queries are run against.
#[derive(Clone)]
struct Target {
    pool: Arc<Pool>,
    signal: Signal,
    layout: Layout,
}

impl Target {
    /// The window to search for a query's rows: for a trace under a lookup, the
    /// trace's bounds, or nothing if the lookup does not hold it.
    async fn window(&self, query: &Query, id: &str) -> Result<Option<(u64, u64)>> {
        if !(self.layout.lookup() && Class::TRACES.contains(&query.class)) {
            return Ok(Some((query.start_ns, query.end_ns)));
        }
        let statement = format!(
            "SELECT min(min_ns), max(max_ns), count() FROM {}.traces \
             WHERE tenant = {{tenant:String}} AND trace_id = {{trace:String}} FORMAT TSV",
            database(self.signal)
        );
        let params = params(query, query.start_ns, query.end_ns, format!("{id}-l"));
        let body = ask(&self.pool, &params, statement).await?;
        let text = String::from_utf8(body)?;
        let columns: Vec<&str> = text.trim_end().split('\t').collect();
        let [min, max, count] = columns[..] else {
            bail!("lookup reply {text:?}");
        };
        if number(count)? == 0 {
            return Ok(None);
        }
        let start = query.start_ns.max(number(min)?);
        let end = query.end_ns.min(number(max)? + 1);
        Ok((start < end).then_some((start, end)))
    }

    /// One logical query: its answer, as the client reads it.
    async fn execute(&self, query: &Query, id: &str, collapse: bool) -> Result<Answer> {
        let Some((start, end)) = self.window(query, id).await? else {
            return Ok(Answer::Rows(Vec::new()));
        };
        let (statement, format) = statement(self.signal, query.class, collapse);
        let params = params(query, start, end, format!("{id}-r"));
        let body = ask(&self.pool, &params, format!("{statement} FORMAT {format}")).await?;
        if format == "RowBinary" {
            let limit = match query.class {
                Class::Newest | Class::Errors | Class::Last => NEWEST,
                _ => RUN_LIMIT,
            };
            let page = decode_page(self.signal, &body, limit)?;
            let ids = page.rows.iter().map(|r| r.id.as_str().to_owned());
            return Ok(Answer::Rows(ids.collect()));
        }
        let text = String::from_utf8(body)?;
        let pairs = table_of(&text);
        ensure!(pairs.iter().all(|p| p.len() == 2), "reply {text:?}");
        Ok(if query.class == Class::ErrorBuckets {
            let buckets = pairs.iter().map(|p| Ok((number(p[0])?, number(p[1])?)));
            Answer::Buckets(buckets.collect::<Result<_>>()?)
        } else {
            let p95 = pairs.iter().map(|p| Ok((p[0].to_owned(), number(p[1])?)));
            Answer::Quantiles(p95.collect::<Result<_>>()?)
        })
    }

    async fn plan(&self, query: &Query) -> Result<Planned> {
        let Some((start, end)) = self.window(query, "plan").await? else {
            return Ok(Planned::default());
        };
        let (statement, _) = statement(self.signal, query.class, true);
        let statement = format!("EXPLAIN json = 1, indexes = 1 {statement} FORMAT TSVRaw");
        let params = params(query, start, end, format!("plan-{}", micros()));
        let body = ask(&self.pool, &params, statement).await?;
        plan_of(std::str::from_utf8(&body)?)
    }
}

/// One run of a class's queries at [`CONCURRENCY`], closed loop.
struct Pass {
    latencies: Vec<Duration>,
    wall: Duration,
    wrong: u64,
    first_wrong: Option<String>,
    returned: u64,
}

async fn pass(
    target: &Target,
    queries: Arc<Vec<(Query, Answer)>>,
    tag: &str,
    collapse: bool,
) -> Result<Pass> {
    let next = Arc::new(AtomicU64::new(0));
    let started = Instant::now();
    let mut clients = JoinSet::new();
    for _ in 0..CONCURRENCY {
        let (target, queries, next) = (target.clone(), queries.clone(), next.clone());
        let tag = tag.to_owned();
        clients.spawn(async move {
            let mut done = Vec::new();
            loop {
                let n = next.fetch_add(1, Ordering::SeqCst) as usize;
                let Some((query, expected)) = queries.get(n) else {
                    break;
                };
                let id = format!("{tag}-{n}");
                let asked = Instant::now();
                let answer = target.execute(query, &id, collapse).await?;
                let latency = asked.elapsed();
                let wrong = (answer != *expected).then(|| {
                    let short = |a: &Answer| {
                        let text = format!("{a:?}");
                        text.chars().take(200).collect::<String>()
                    };
                    format!(
                        "query {n} {query:?}: got {} {}, expected {} {}",
                        answer.len(),
                        short(&answer),
                        expected.len(),
                        short(expected)
                    )
                });
                done.push((latency, answer.len() as u64, wrong));
            }
            anyhow::Ok(done)
        });
    }
    let mut result = Pass {
        latencies: Vec::new(),
        wall: Duration::ZERO,
        wrong: 0,
        first_wrong: None,
        returned: 0,
    };
    while let Some(done) = clients.join_next().await {
        for (latency, returned, wrong) in done?? {
            result.latencies.push(latency);
            result.returned += returned;
            if let Some(wrong) = wrong {
                result.wrong += 1;
                result.first_wrong.get_or_insert(wrong);
            }
        }
    }
    result.wall = started.elapsed();
    result.latencies.sort_unstable();
    Ok(result)
}

/// Nearest-rank percentiles of sorted latencies, in milliseconds.
fn latency_report(sorted: &[Duration]) -> Json {
    let ms = |d: Duration| (d.as_secs_f64() * 1e6).round() / 1e3;
    let at = |per_cent: usize| {
        let rank = (per_cent * sorted.len()).div_ceil(100).max(1);
        sorted.get(rank - 1).copied().map_or(0.0, ms)
    };
    let mean = sorted.iter().sum::<Duration>() / sorted.len().max(1) as u32;
    json!({
        "p50": at(50), "p95": at(95), "p99": at(99), "max": at(100), "mean": ms(mean),
    })
}

/// What the query log holds for the queries tagged `tag`, per logical query.
async fn read_report(control: &Pool, tag: &str, queries: u64) -> Result<Json> {
    sql(control, "SYSTEM FLUSH LOGS").await?;
    let text = sql(
        control,
        format!(
            "SELECT if(endsWith(query_id, '-l'), 'lookup', 'rows') AS part, count(), \
             sum(read_rows), sum(read_bytes), sum(ProfileEvents['SelectedMarks']), \
             sum(ProfileEvents['SelectedParts']), max(memory_usage) FROM system.query_log \
             WHERE type = 'QueryFinish' AND query_id LIKE '{tag}-%' GROUP BY part ORDER BY part"
        ),
    )
    .await?;
    let mut report = Map::new();
    let mean = |total: u64| total as f64 / queries.max(1) as f64;
    let (mut all_rows, mut all_bytes) = (0, 0);
    for row in table_of(&text) {
        let [part, count, rows, bytes, marks, parts, memory] = row[..] else {
            bail!("query log columns: {row:?}");
        };
        let (rows, bytes) = (number(rows)?, number(bytes)?);
        all_rows += rows;
        all_bytes += bytes;
        report.insert(
            part.into(),
            json!({
                "statements": number(count)?,
                "read_rows": mean(rows),
                "read_bytes": mean(bytes),
                "selected_marks": mean(number(marks)?),
                "selected_parts": mean(number(parts)?),
                "max_memory_bytes": number(memory)?,
            }),
        );
    }
    report.insert("read_rows".into(), mean(all_rows).into());
    report.insert("read_bytes".into(), mean(all_bytes).into());
    Ok(report.into())
}

type Answers = Vec<(Class, Arc<Vec<(Query, Answer)>>)>;

/// Verify, then time, each of `classes`. A class with a wrong answer is not
/// timed.
async fn measure(
    target: &Target,
    control: &Pool,
    answers: &Answers,
    classes: &[Class],
    state: &str,
) -> Result<Json> {
    let mut report = Map::new();
    for (class, queries) in answers.iter().filter(|a| classes.contains(&a.0)) {
        let count = queries.len() as u64;
        let tag = format!("{state}-{}", *class as u8);
        let verified = pass(target, queries.clone(), &format!("v-{tag}"), true).await?;
        let mut entry = json!({
            "queries": count,
            "wrong_answers": verified.wrong,
            "first_wrong": verified.first_wrong,
            "returned_mean": verified.returned as f64 / count as f64,
        });
        if verified.wrong == 0 {
            let timed = pass(target, queries.clone(), &format!("t-{tag}"), true).await?;
            entry["wrong_answers"] = timed.wrong.into();
            entry["first_wrong"] = timed.first_wrong.clone().into();
            entry["latency_ms"] = latency_report(&timed.latencies);
            entry["queries_per_second"] = (count as f64 / timed.wall.as_secs_f64()).into();
            entry["read"] = read_report(control, &format!("t-{tag}"), count).await?;
            let (mut initial, mut selected, mut planned) = (0, 0, 0u64);
            let mut skip: BTreeMap<String, u64> = BTreeMap::new();
            for (query, _) in queries.iter().take(EXPLAINED) {
                let plan = target.plan(query).await?;
                initial += plan.initial;
                selected += plan.selected;
                for (name, granules) in plan.skip {
                    *skip.entry(name).or_insert(0) += granules;
                }
                planned += 1;
            }
            let mean = |total: u64| total as f64 / planned.max(1) as f64;
            let skip: Map<String, Json> =
                skip.into_iter().map(|(n, g)| (n, mean(g).into())).collect();
            entry["plan"] = json!({
                "queries": planned,
                "initial_granules": mean(initial),
                "selected_granules": mean(selected),
                "after_skip_index": skip,
            });
        }
        let name = class.name(target.signal);
        eprintln!(
            "  {state} {name}: wrong {} p99 {} ms read {} rows",
            entry["wrong_answers"], entry["latency_ms"]["p99"], entry["read"]["read_rows"]
        );
        report.insert(name.into(), entry);
    }
    Ok(report.into())
}

/// Time the same queries without the collapse, to learn what it costs. Run
/// only while no batch has been written twice.
async fn uncollapsed(
    target: &Target,
    control: &Pool,
    answers: &Answers,
    state: &str,
) -> Result<Json> {
    let mut report = Map::new();
    for (class, queries) in answers {
        if matches!(class, Class::TraceAbsent | Class::TraceOtherTenant) {
            continue;
        }
        let count = queries.len() as u64;
        let tag = format!("raw-{state}-{}", *class as u8);
        pass(target, queries.clone(), &format!("v-{tag}"), false).await?;
        let timed = pass(target, queries.clone(), &format!("t-{tag}"), false).await?;
        report.insert(
            class.name(target.signal).into(),
            json!({
                "wrong_answers": timed.wrong,
                "latency_ms": latency_report(&timed.latencies),
                "read": read_report(control, &format!("t-{tag}"), count).await?,
            }),
        );
    }
    Ok(report.into())
}

pub struct CellConfig {
    pub binary: PathBuf,
    /// The server's directory, which must not exist. Removed afterwards.
    pub directory: PathBuf,
    pub signal: Signal,
    pub layout: Layout,
    pub rows: u64,
    pub repeat: u64,
    pub seed: u64,
    pub queries: u64,
    pub small_inserts: u64,
    /// Write one batch in a hundred again at the end, and check every answer.
    pub replay: bool,
    /// A codec for every table. `None` leaves the server's own choice, which is
    /// made by part size: LZ4 below 100 MB of source parts, else ZSTD(3).
    pub codec: Option<String>,
    /// The server's memory limit in bytes.
    pub memory: u64,
}

/// The settings a cell ran under, as the server reports them.
async fn settings(control: &Pool, signal: Signal) -> Result<Json> {
    let database = database(signal);
    let named = |text: String| -> Json {
        let map: Map<String, Json> = table_of(&text)
            .iter()
            .filter(|r| r.len() == 2)
            .map(|r| (r[0].to_owned(), r[1].into()))
            .collect();
        map.into()
    };
    let session: Vec<(&str, String)> = QUERY_SETTINGS
        .iter()
        .map(|(n, v)| (*n, (*v).to_owned()))
        .collect();
    let session = ask(
        control,
        &session,
        "SELECT name, value FROM system.settings WHERE name IN ('use_query_cache', \
         'use_query_condition_cache', 'use_uncompressed_cache', 'use_skip_indexes', \
         'max_threads', 'optimize_read_in_order', 'query_plan_optimize_lazy_materialization', \
         'max_insert_block_size', 'min_insert_block_size_rows') ORDER BY name"
            .into(),
    )
    .await?;
    let merge_tree = sql(
        control,
        "SELECT name, value FROM system.merge_tree_settings WHERE name IN ('index_granularity', \
         'index_granularity_bytes', 'min_bytes_for_wide_part', 'parts_to_delay_insert', \
         'parts_to_throw_insert', 'enable_adaptive_codec_selection') ORDER BY name",
    )
    .await?;
    let server = sql(
        control,
        "SELECT name, value FROM system.server_settings WHERE name IN ('max_server_memory_usage', \
         'mark_cache_size', 'primary_index_cache_size', 'background_pool_size') ORDER BY name",
    )
    .await?;
    let tables = sql(
        control,
        format!(
            "SELECT name, create_table_query FROM system.tables WHERE database = '{database}' \
             ORDER BY name"
        ),
    )
    .await?;
    Ok(json!({
        "version": sql(control, "SELECT version()").await?,
        "query_session": named(String::from_utf8(session)?),
        "insert_params": {"async_insert": "0"},
        "merge_tree": named(merge_tree),
        "server": named(server),
        "tables": named(tables),
    }))
}

fn load_report(loaded: &Loaded, merged_seconds: f64) -> Json {
    let rate = |seconds: f64| {
        json!({
            "seconds": seconds,
            "rows_per_second": loaded.rows as f64 / seconds,
            "row_megabytes_per_second": loaded.row_bytes as f64 / 1e6 / seconds,
        })
    };
    json!({
        "rows": loaded.rows,
        "rowbinary_bytes": loaded.row_bytes,
        "lookup_rowbinary_bytes": loaded.lookup_bytes,
        "record_protobuf_bytes": loaded.payload_bytes,
        "to_last_reply": rate(loaded.seconds),
        "to_merges_finished": rate(merged_seconds),
        "chunks_generated_before_their_inserts": loaded.chunks,
    })
}

/// Load, wait for merges, and report the load and what it wrote.
async fn load_and_settle(
    pool: Arc<Pool>,
    control: &Pool,
    plan: Plan,
    directory: &Path,
) -> Result<(Json, Json, u64, u64)> {
    let since = micros();
    let started = Instant::now();
    let loaded = load(pool, plan, directory).await?;
    let replied = micros();
    quiesce(control, plan.signal, directory).await?;
    let (mut wrote, last_merge) = written(control, plan.signal, since).await?;
    let merged = loaded.seconds + last_merge.saturating_sub(replied) as f64 / 1e6;
    wrote["written_over_record_protobuf"] = ((wrote["first_bytes"].as_u64().unwrap_or(0)
        + wrote["merge_bytes"].as_u64().unwrap_or(0))
        as f64
        / loaded.payload_bytes.max(1) as f64)
        .into();
    wrote["load_seconds_with_settling"] = started.elapsed().as_secs_f64().into();
    Ok((
        load_report(&loaded, merged),
        wrote,
        since,
        loaded.payload_bytes,
    ))
}

/// Run one cell and report it.
pub async fn cell(config: CellConfig) -> Result<Json> {
    let CellConfig {
        signal,
        layout,
        rows,
        ..
    } = config;
    let shape = Shape {
        seed: config.seed,
        rows,
    };
    let mut phases = Map::new();
    let mut clock = Instant::now();
    let mut phase = |name: &str, phases: &mut Map<String, Json>| {
        let seconds = clock.elapsed().as_secs_f64();
        phases.insert(name.into(), seconds.round().into());
        eprintln!("  phase {name}: {seconds:.0} s");
        clock = Instant::now();
    };

    let model = Model::new(shape);
    let answers: Answers = Class::ALL
        .iter()
        .map(|class| {
            (
                *class,
                Arc::new(model.answers(signal, *class, config.queries)),
            )
        })
        .collect();
    let (first_service, services_per_trace) = model.service_shape();
    let data = json!({
        "seed": config.seed,
        "rows": rows,
        "traces": shape.traces(),
        "tenant_rows": model.tenant_rows(),
        "largest_service_share": first_service,
        "services_per_trace": services_per_trace,
    });
    drop(model);
    phase("expected_answers", &mut phases);

    let server =
        ClickHouseServer::start_limited(&config.binary, &config.directory, config.memory).await?;
    let directory = config.directory.clone();
    check_disk(&directory)?;
    let free_before = free_gb(&directory)?;
    let pool = Arc::new(server.admin_pool(INSERT_WAIT));
    let control = server.admin_pool(Duration::from_secs(3600));
    let database = database(signal);
    let create = async |control: &Pool| -> Result<()> {
        for table in ["records", "traces"] {
            sql(
                control,
                format!("DROP TABLE IF EXISTS {database}.{table} SYNC"),
            )
            .await?;
        }
        for mut statement in layout.ddl(signal) {
            // The settings end every statement.
            if let Some(codec) = &config.codec {
                statement.push_str(&format!(", default_compression_codec = '{codec}'"));
            }
            sql(control, statement).await?;
        }
        Ok(())
    };
    create(&control).await?;
    let settings = settings(&control, signal).await?;
    let target = Target {
        pool: pool.clone(),
        signal,
        layout,
    };

    let plan = Plan {
        shape,
        signal,
        layout,
        rows,
        per_insert: BULK_ROWS,
        every: 1,
    };
    let (bulk, wrote_loaded, since, payload) =
        load_and_settle(pool.clone(), &control, plan, &directory).await?;
    phase("bulk_load", &mut phases);

    // Merges stay stopped while queries are timed, so parts cannot change.
    sql(&control, "SYSTEM STOP MERGES").await?;
    let mut states = Map::new();
    let merged_bytes = |wrote: &mut Json| {
        let total =
            wrote["first_bytes"].as_u64().unwrap_or(0) + wrote["merge_bytes"].as_u64().unwrap_or(0);
        wrote["written_over_record_protobuf"] = (total as f64 / payload.max(1) as f64).into();
    };
    for state in ["as_loaded", "merged"] {
        let mut entry = Map::new();
        if state == "merged" {
            sql(&control, "SYSTEM START MERGES").await?;
            let started = Instant::now();
            let tables = if layout.lookup() {
                vec!["records", "traces"]
            } else {
                vec!["records"]
            };
            for table in tables {
                check_disk(&directory)?;
                sql(&control, format!("OPTIMIZE TABLE {database}.{table} FINAL")).await?;
            }
            entry.insert(
                "optimize_seconds".into(),
                started.elapsed().as_secs_f64().into(),
            );
            quiesce(&control, signal, &directory).await?;
            let (mut wrote, _) = written(&control, signal, since).await?;
            merged_bytes(&mut wrote);
            entry.insert("written".into(), wrote);
            sql(&control, "SYSTEM STOP MERGES").await?;
            phase("full_merge", &mut phases);
        } else {
            entry.insert("written".into(), wrote_loaded.clone());
        }
        let queries = measure(&target, &control, &answers, &Class::ALL, state).await?;
        entry.insert("queries".into(), queries);
        entry.insert("sizes".into(), sizes(&control, signal).await?);
        phase(&format!("queries_{state}"), &mut phases);

        if state == "merged" {
            let raw = uncollapsed(&target, &control, &answers, state).await?;
            entry.insert("without_collapse".into(), raw);
            phase("queries_without_collapse", &mut phases);
        }

        if layout == Layout::L2 {
            // The trace lookups again with a finer filter, then back.
            let rebuild = async |rate: &str| -> Result<()> {
                let table = format!("{database}.records");
                // A mutation needs merging switched on. Allow no merge to be
                // chosen, so that the parts stay as they were.
                let limit = "max_bytes_to_merge_at_max_space_in_pool";
                sql(
                    &control,
                    format!("ALTER TABLE {table} MODIFY SETTING {limit} = 1"),
                )
                .await?;
                sql(&control, "SYSTEM START MERGES").await?;
                for statement in [
                    format!("ALTER TABLE {table} DROP INDEX trace_bf"),
                    format!(
                        "ALTER TABLE {table} ADD INDEX trace_bf trace_id \
                         TYPE bloom_filter({rate}) GRANULARITY 1"
                    ),
                    format!("ALTER TABLE {table} MATERIALIZE INDEX trace_bf"),
                ] {
                    sql(&control, format!("{statement} SETTINGS mutations_sync = 2")).await?;
                }
                sql(&control, "SYSTEM STOP MERGES").await?;
                sql(
                    &control,
                    format!("ALTER TABLE {table} RESET SETTING {limit}"),
                )
                .await?;
                Ok(())
            };
            rebuild("0.001").await?;
            let label = format!("{state}_bloom_0001");
            let queries = measure(&target, &control, &answers, &Class::TRACES, &label).await?;
            entry.insert(
                "bloom_0001".into(),
                json!({"queries": queries, "sizes": sizes(&control, signal).await?}),
            );
            rebuild("0.01").await?;
            phase(&format!("bloom_0001_{state}"), &mut phases);
        }
        states.insert(state.into(), entry.into());
    }

    let mut replay = Json::Null;
    if config.replay {
        sql(&control, "SYSTEM START MERGES").await?;
        let again = Plan { every: 100, ..plan };
        let loaded = load(pool.clone(), again, &directory).await?;
        sql(&control, "SYSTEM STOP MERGES").await?;
        let stored =
            number(&sql(&control, format!("SELECT count() FROM {database}.records")).await?)?;
        let mut wrong = Map::new();
        for (class, queries) in &answers {
            let tag = format!("replay-{}", *class as u8);
            let checked = pass(&target, queries.clone(), &tag, true).await?;
            wrong.insert(class.name(signal).into(), checked.wrong.into());
        }
        replay = json!({
            "rows_written_again": loaded.rows,
            "rows_stored": stored,
            "wrong_answers": wrong,
        });
        phase("replay", &mut phases);
    }

    // The small inserts, into empty tables.
    create(&control).await?;
    sql(&control, "SYSTEM START MERGES").await?;
    let small_plan = Plan {
        rows: (config.small_inserts * SMALL_ROWS).min(rows),
        per_insert: SMALL_ROWS,
        ..plan
    };
    let events = "SELECT sumIf(value, event = 'DelayedInserts'), \
                  sumIf(value, event = 'RejectedInserts') FROM system.events";
    let before = sql(&control, events).await?;
    let (small, wrote_small, _, _) =
        load_and_settle(pool.clone(), &control, small_plan, &directory).await?;
    let after = sql(&control, events).await?;
    let delta = |column: usize| -> Result<u64> {
        let at = |text: &str| number(text.split('\t').nth(column).context("events")?);
        Ok(at(&after)? - at(&before)?)
    };
    let small = json!({
        "inserts": small_plan.rows / SMALL_ROWS,
        "load": small,
        "written": wrote_small,
        "sizes": sizes(&control, signal).await?,
        "delayed_inserts": delta(0)?,
        "rejected_inserts": delta(1)?,
    });
    phase("small_inserts", &mut phases);

    let report = json!({
        "signal": database.trim_start_matches("obs_"),
        "layout": layout.name(),
        "rows": rows,
        "repeat": config.repeat,
        "codec": config.codec.as_deref().unwrap_or("server default"),
        "started_us": since,
        "free_gib_before": free_before,
        "free_gib_after": free_gb(&directory)?,
        "data": data,
        "settings": settings,
        "bulk": bulk,
        "states": states,
        "replay": replay,
        "small": small,
        "phase_seconds": phases,
    });
    drop(server);
    std::fs::remove_dir_all(&config.directory)?;
    Ok(report)
}

/// Rows of one batch of the midnight test, half each side of midnight.
const MIDNIGHT_BATCH: u64 = 4000;
/// Batches generated for one kill; the writers stop when the server dies.
const MIDNIGHT_BATCHES: u64 = 40;

/// Batch `n`: rows of its own traces, moved to lie across `midnight`.
fn midnight_batch(
    shape: Shape,
    signal: Signal,
    layout: Layout,
    n: u64,
    midnight: u64,
) -> Result<Batch> {
    let rows: Vec<(u8, Row)> = (0..MIDNIGHT_BATCH)
        .map(|j| {
            let index = (n * MIDNIGHT_BATCH + j) % shape.rows;
            let tenant = shape.record(index).tenant;
            let mut row = shape.row(signal, index);
            row.id = crate::contract::RecordId::new(format!("m{n}-{j}"))?;
            let time = midnight - MIDNIGHT_BATCH / 2 * 1000 + j * 1000;
            match &mut row.data {
                Data::Log(log) => log.record.time_unix_nano = time,
                Data::Span(span) => {
                    let length = span.span.end_time_unix_nano - span.span.start_time_unix_nano;
                    span.span.start_time_unix_nano = time;
                    span.span.end_time_unix_nano = time + length;
                }
            }
            Ok((tenant, row))
        })
        .collect::<Result<_>>()?;
    encode_batch(&rows, layout.lookup())
}

pub struct MidnightConfig {
    pub binary: PathBuf,
    pub directory: PathBuf,
    pub signal: Signal,
    pub layout: Layout,
    pub seed: u64,
    pub kills: u64,
}

/// Kill the server while batches that cross midnight are being written, write
/// every unacknowledged one again, and require every row and every lookup entry.
pub async fn midnight(config: MidnightConfig) -> Result<Json> {
    let MidnightConfig { signal, layout, .. } = config;
    let shape = Shape {
        seed: config.seed,
        rows: 4_000_000,
    };
    let database = database(signal);
    let mut server = ClickHouseServer::start(&config.binary, &config.directory).await?;
    let control = server.admin_pool(Duration::from_secs(120));
    for table in ["records", "traces"] {
        sql(
            &control,
            format!("DROP TABLE IF EXISTS {database}.{table} SYNC"),
        )
        .await?;
    }
    for statement in layout.ddl(signal) {
        sql(&control, statement).await?;
    }
    let half = MIDNIGHT_BATCH / 2;
    let (mut acknowledged, mut unacknowledged) = (0u64, 0u64);
    let (mut none, mut whole, mut one_day, mut torn) = (0u64, 0u64, 0u64, 0u64);
    let (mut lost_after_ok, mut wrong_after_retry, mut uncovered) = (0u64, 0u64, 0u64);
    let mut lookup_only = 0u64;
    let mut next_batch = 0;
    for kill in 0..config.kills {
        let midnight = START_NS + DAY_NS * (1 + kill % 6);
        let first = next_batch;
        next_batch += MIDNIGHT_BATCHES;
        let mut generators = JoinSet::new();
        for n in first..next_batch {
            generators.spawn_blocking(move || {
                Ok::<_, anyhow::Error>((n, midnight_batch(shape, signal, layout, n, midnight)?))
            });
        }
        let mut batches = BTreeMap::new();
        while let Some(done) = generators.join_next().await {
            let (n, batch) = done??;
            batches.insert(n, batch);
        }
        for table in ["records", "traces"] {
            sql(
                &control,
                format!("TRUNCATE TABLE IF EXISTS {database}.{table} SYNC"),
            )
            .await?;
        }

        let pool = Arc::new(server.admin_pool(Duration::from_secs(30)));
        let queue: Arc<Mutex<Vec<(u64, Batch)>>> =
            Arc::new(Mutex::new(batches.into_iter().rev().collect()));
        let stop = Arc::new(AtomicBool::new(false));
        let mut writers = JoinSet::new();
        for _ in 0..CONCURRENCY {
            let (pool, queue, stop) = (pool.clone(), queue.clone(), stop.clone());
            writers.spawn(async move {
                let mut done = Vec::new();
                while !stop.load(Ordering::SeqCst) {
                    let Some((n, batch)) = queue.lock().await.pop() else {
                        break;
                    };
                    let ok = insert(&pool, signal, batch).await.is_ok();
                    done.push((n, ok));
                    if !ok {
                        break;
                    }
                }
                done
            });
        }
        // A different point in the writers' work each time.
        sleep(Duration::from_millis(5 + (kill * 37) % 150)).await;
        stop.store(true, Ordering::SeqCst);
        server.restart().await?;
        let mut sent = Vec::new();
        while let Some(done) = writers.join_next().await {
            sent.extend(done?);
        }

        let control = server.admin_pool(Duration::from_secs(120));
        let per_batch = format!(
            "SELECT splitByChar('-', record_id)[1] AS batch, \
             uniqExactIf(record_id, time_ns < {midnight}), \
             uniqExactIf(record_id, time_ns >= {midnight}) \
             FROM {database}.records GROUP BY batch"
        );
        let found = async || -> Result<BTreeMap<String, (u64, u64)>> {
            let text = sql(&control, per_batch.clone()).await?;
            table_of(&text)
                .iter()
                .map(|r| Ok((r[0].to_owned(), (number(r[1])?, number(r[2])?))))
                .collect()
        };
        let not_covered = async || -> Result<u64> {
            if !layout.lookup() {
                return Ok(0);
            }
            let text = sql(
                &control,
                format!(
                    "SELECT count() FROM {database}.records AS r LEFT JOIN (SELECT tenant, \
                     trace_id, min(min_ns) AS low, max(max_ns) AS high FROM {database}.traces \
                     GROUP BY tenant, trace_id) AS l ON r.tenant = l.tenant AND \
                     r.trace_id = l.trace_id WHERE r.time_ns < l.low OR r.time_ns > l.high"
                ),
            )
            .await?;
            number(&text)
        };
        let present = found().await?;
        uncovered += not_covered().await?;
        if layout.lookup() {
            let orphans = sql(
                &control,
                format!(
                    "SELECT uniqExact(tenant, trace_id) - (SELECT uniqExact(tenant, trace_id) \
                     FROM {database}.records) FROM {database}.traces"
                ),
            )
            .await?;
            lookup_only += number(&orphans).unwrap_or(0);
        }
        let pool = server.admin_pool(Duration::from_secs(30));
        for (n, ok) in &sent {
            let got = present.get(&format!("m{n}")).copied().unwrap_or((0, 0));
            if *ok {
                acknowledged += 1;
                lost_after_ok += u64::from(got != (half, half));
                continue;
            }
            unacknowledged += 1;
            match got {
                (0, 0) => none += 1,
                g if g == (half, half) => whole += 1,
                (a, 0) if a == half => one_day += 1,
                (0, b) if b == half => one_day += 1,
                _ => torn += 1,
            }
            let batch = midnight_batch(shape, signal, layout, *n, midnight)?;
            insert(&pool, signal, batch).await.context("retry")?;
        }
        let after = found().await?;
        for (n, _) in &sent {
            let got = after.get(&format!("m{n}")).copied().unwrap_or((0, 0));
            wrong_after_retry += u64::from(got != (half, half));
        }
        uncovered += not_covered().await?;
        let collapsed = sql(
            &control,
            format!(
                "SELECT count() FROM (SELECT 1 FROM {database}.records \
                 LIMIT 1 BY time_ns, record_id, payload)"
            ),
        )
        .await?;
        wrong_after_retry += u64::from(number(&collapsed)? != sent.len() as u64 * MIDNIGHT_BATCH);
    }
    drop(server);
    std::fs::remove_dir_all(&config.directory)?;
    Ok(json!({
        "signal": database.trim_start_matches("obs_"),
        "layout": layout.name(),
        "kills": config.kills,
        "batch_rows": MIDNIGHT_BATCH,
        "acknowledged_batches": acknowledged,
        "unacknowledged_batches": unacknowledged,
        "unacknowledged_found": {
            "nothing": none, "both_days_whole": whole, "one_day_whole": one_day, "other": torn,
        },
        "lookup_entries_without_rows": lookup_only,
        "acknowledged_batches_not_whole": lost_after_ok,
        "not_exact_after_retry": wrong_after_retry,
        "stored_rows_outside_lookup": uncovered,
        "passed": lost_after_ok == 0 && wrong_after_retry == 0 && uncovered == 0,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn layouts_differ_only_as_declared() {
        for signal in [Signal::Logs, Signal::Spans] {
            let ddl = |l: Layout| l.ddl(signal).join("; ");
            assert!(ddl(Layout::L1).contains("ORDER BY (tenant, service, time_ns)"));
            assert!(ddl(Layout::L1).contains(".traces"));
            assert!(!ddl(Layout::L1).contains("PARTITION"));
            assert!(ddl(Layout::L2).contains("bloom_filter(0.01)"));
            assert!(!ddl(Layout::L2).contains(".traces"));
            assert!(ddl(Layout::L3).contains("PARTITION BY"));
            assert!(ddl(Layout::L3).contains(".traces"));
            assert!(ddl(Layout::L4).contains("PARTITION BY"));
            assert!(ddl(Layout::L4).contains("ORDER BY (tenant, service, time_ns)"));
            for layout in [Layout::L1, Layout::L2, Layout::L3, Layout::L4] {
                assert_eq!(Layout::parse(layout.name()), Some(layout));
            }
        }
    }

    #[test]
    fn statements_hold_no_value_and_collapse_only_when_asked() {
        for signal in [Signal::Logs, Signal::Spans] {
            for class in Class::ALL {
                let (collapsed, _) = statement(signal, class, true);
                assert!(collapsed.contains("tenant = {tenant:String}"), "{class:?}");
                assert!(collapsed.contains("LIMIT 1 BY"), "{class:?}");
                assert!(!statement(signal, class, false).0.contains("LIMIT 1 BY"));
            }
        }
    }

    #[test]
    fn a_batch_holds_one_lookup_entry_per_trace() {
        let shape = Shape { seed: 1, rows: 800 };
        let batch = generate(shape, Signal::Spans, Layout::L1, 0, 80).unwrap();
        assert_eq!(batch.count, 80);
        assert!(batch.payload > 0 && batch.payload < batch.rows.len() as u64);
        // Tenant "tN" and a 32-digit trace ID behind length bytes, two numbers.
        assert_eq!(batch.lookup.len(), 10 * (3 + 33 + 16));
        let without = generate(shape, Signal::Spans, Layout::L2, 0, 80).unwrap();
        assert!(without.lookup.is_empty());
    }

    #[test]
    fn a_plan_is_read_from_its_first_and_last_index() {
        let text = r#"[{"Plan": {"Plans": [{"Indexes": [
            {"Type": "PrimaryKey", "Initial Granules": 100, "Selected Granules": 40},
            {"Type": "Skip", "Name": "trace_bf", "Initial Granules": 40, "Selected Granules": 2}
        ]}]}}]"#;
        let plan = plan_of(text).unwrap();
        assert_eq!((plan.initial, plan.selected), (100, 2));
        assert_eq!(plan.skip["trace_bf"], 2);
    }
}
