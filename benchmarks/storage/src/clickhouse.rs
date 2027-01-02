//! ClickHouse logs and spans adapter for the pinned 26.12.7.8 server that
//! [`crate::clickhouse_server`] sets up.
//!
//! Each signal has its own database, a writer and a reader user, and a
//! connection pool for each. A row is the promoted fields as columns, their list
//! version and presence mask, and the protobuf of the typed record: the one
//! lossless copy. The adapter sends only the fixed statements below, with every
//! caller value bound as a query parameter or sent as row data.
//!
//! Identical repeats are collapsed by every read, aggregates included
//! (`LIMIT 1 BY` time, record ID and record bytes), so versions of one ID that
//! differ are all returned. A batch is one `INSERT` of at most
//! [`MAX_WRITE_BYTES`], which the server takes as one block.
//!
//! The server's own batch deduplication is off and no token is sent. It is not
//! safe across a crash: a server killed during an insert could remember the
//! token without the rows, then acknowledge the retry and store nothing. A
//! replayed batch is stored again instead, and collapsed when read.

use crate::contract::{
    Adapter, Aggregate, AggregateQuery, AggregateResult, AttemptId, BatchId, Call, Data,
    Declarations, LogData, Page, RecordId, Row, Signal, SpanData, StoreError, StoredRow, TenantId,
    TraceId, Window,
};
use crate::diagnosis::{begin, note, Local};
use crate::promote::{promote, Field, Promoted, Value, LOG_FIELDS, SPAN_FIELDS, VERSION};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1::{self, SendRequest};
use hyper::{header, Method, Request};
use hyper_util::rt::TokioIo;
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use prost::Message;
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Mutex;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::time::timeout;

/// The longest the server lets a read run; also the most a caller may ask for.
pub const QUERY_LIMIT: Duration = Duration::from_secs(2);
/// The same for an insert or a delete.
pub const WRITE_LIMIT: Duration = Duration::from_secs(10);
/// Connections each user may have open.
pub const POOL_SIZE: usize = 4;
pub const MAX_WRITE_BYTES: usize = 16 << 20;
const MAX_REPLY_BYTES: usize = 64 << 20;
const MAX_ROWS: usize = 10_000;
/// The record IDs of one `DELETE` travel in its URL, which the HTTP library
/// caps at 64 KB.
const MAX_ID_LIST_BYTES: usize = 48 << 10;
/// Longer than every server limit, so a slow call is reported by the server.
const TRANSPORT_TIMEOUT: Duration = Duration::from_secs(30);
const TIMEOUT_EXCEEDED: u32 = 159;

const DECLARATIONS: Declarations = Declarations {
    adapter: "clickhouse",
    signals: &[Signal::Logs, Signal::Spans],
    visible_on_success: true,
    batch_dedup: true,
    // Replays are collapsed on read; the store remembers no batch ID.
    batch_dedup_window: None,
    synced_before_ack: true,
    durability: "configured: async_insert=0, fsync_after_insert, fsync_part_directory and fsync \
                 of every merged part; unproven, and macOS fsync may leave data in the drive cache",
    query_time_limit: Some(QUERY_LIMIT),
    write_time_limit: Some(WRITE_LIMIT),
    aggregates: &Aggregate::ALL,
    deletion: Some(
        "lightweight DELETE by tenant and record ID, waited for: rows are hidden before the \
         reply, their bytes stay until later merges",
    ),
    native_queries: &[
        "INSERT INTO <signal>.records FORMAT RowBinary",
        "SELECT rows FROM <signal>.records by tenant and time [and trace ID | record ID]",
        "SELECT count() by one promoted column | by time bucket, by tenant and time",
        "SELECT nearest-rank quantiles of one numeric promoted column, by tenant and time",
        "DELETE FROM <signal>.records by tenant and record IDs",
    ],
    limits: &[
        "tenant separation is the adapter's: a reader user reads every tenant of its signal, and \
         a writer user can delete any tenant's rows",
        "one server process serves both signals: merges, memory, threads and disk are shared",
        "the store keeps every replay and only reads collapse them: anything computed inside \
         the store, such as a materialized view or a rollup, would count them again",
        "a deleted record comes back if its batch is written again",
        "a timed-out insert or delete may still be applied",
        "quantiles hold every value in server memory",
        "no skip index or trace-ID table: trace and record lookups scan the tenant's window",
        "passwords cross the loopback connection in plain HTTP",
        "a delete of many IDs is several statements, each with its own time limit",
        "a writer user's other settings, such as its memory and result limits, are not fixed",
    ],
};

/// What a connection may do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Writer,
    Reader,
}

pub const SIGNALS: [Signal; 2] = [Signal::Logs, Signal::Spans];
pub const ROLES: [Role; 2] = [Role::Writer, Role::Reader];

pub fn database(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "obs_logs",
        Signal::Spans => "obs_spans",
    }
}

pub fn user(signal: Signal, role: Role) -> String {
    let role = match role {
        Role::Writer => "writer",
        Role::Reader => "reader",
    };
    format!("{}_{role}", database(signal))
}

pub(crate) fn fields(signal: Signal) -> &'static [Field] {
    match signal {
        Signal::Logs => &LOG_FIELDS,
        Signal::Spans => &SPAN_FIELDS,
    }
}

/// One HTTP reply. `code` is the server's exception code, if it raised one.
pub(crate) struct Reply {
    pub status: u16,
    pub code: Option<u32>,
    pub body: Bytes,
}

/// One user's connections, at most [`POOL_SIZE`] at once, kept open between
/// calls.
pub(crate) struct Pool {
    address: SocketAddr,
    user: String,
    password: String,
    permits: Semaphore,
    idle: Mutex<Vec<SendRequest<Full<Bytes>>>>,
    /// The longest one statement's reply is waited for.
    wait: Duration,
}

impl Pool {
    pub(crate) fn new(address: SocketAddr, user: String, password: String) -> Self {
        Pool {
            address,
            user,
            password,
            permits: Semaphore::new(POOL_SIZE),
            idle: Mutex::default(),
            wait: TRANSPORT_TIMEOUT,
        }
    }

    /// Another pool for the same user, with its own connections, which waits
    /// `wait` for a reply.
    pub(crate) fn sibling(&self, wait: Duration) -> Self {
        Pool {
            wait,
            ..Pool::new(self.address, self.user.clone(), self.password.clone())
        }
    }

    /// Take every connection slot, so that further calls wait.
    pub(crate) async fn hold(&self) -> Option<SemaphorePermit<'_>> {
        self.permits.acquire_many(POOL_SIZE as u32).await.ok()
    }

    async fn connection(&self) -> Result<SendRequest<Full<Bytes>>, StoreError> {
        let unavailable = |e: &dyn std::fmt::Display| StoreError::Unavailable(e.to_string());
        loop {
            let idle = self.idle.lock().expect("pool").pop();
            let Some(mut sender) = idle else { break };
            if sender.ready().await.is_ok() {
                return Ok(sender);
            }
        }
        let failed = || note(|x| x.local = Some(Local::Connect));
        let stream = TcpStream::connect(self.address)
            .await
            .inspect_err(|_| failed())
            .map_err(|e| unavailable(&e))?;
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .inspect_err(|_| failed())
            .map_err(|e| unavailable(&e))?;
        tokio::spawn(connection);
        sender
            .ready()
            .await
            .inspect_err(|_| failed())
            .map_err(|e| unavailable(&e))?;
        Ok(sender)
    }

    /// One statement. `params` are URL parameters; `body` is the statement, or
    /// the row data when the statement is the `query` parameter.
    pub(crate) async fn send(
        &self,
        params: &[(&str, String)],
        body: Vec<u8>,
    ) -> Result<Reply, StoreError> {
        begin();
        let lost = |e: &dyn std::fmt::Display| StoreError::Indeterminate(e.to_string());
        let mut path = String::from("/?wait_end_of_query=1");
        for (name, value) in params {
            let value = utf8_percent_encode(value, NON_ALPHANUMERIC);
            path.push_str(&format!("&{name}={value}"));
        }
        let request = Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::HOST, "localhost")
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.password)
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| StoreError::Invalid("request"))?;
        let _slot = self.permits.acquire().await.map_err(|e| lost(&e))?;
        let mut sender = self.connection().await?;
        let failed = |local| note(|x| x.local = Some(local));
        let reply = async {
            note(|x| x.sent = true);
            let response = sender
                .send_request(request)
                .await
                .inspect_err(|_| failed(Local::Transport))
                .map_err(|e| lost(&e))?;
            let status = response.status().as_u16();
            let code = response
                .headers()
                .get("X-ClickHouse-Exception-Code")
                .and_then(|v| v.to_str().ok()?.parse().ok());
            note(|x| (x.status, x.code) = (Some(status), code));
            let body = Limited::new(response.into_body(), MAX_REPLY_BYTES)
                .collect()
                .await
                .inspect_err(|e| failed(Local::of_body(&**e)))
                .map_err(|e| lost(&e))?
                .to_bytes();
            note(|x| x.body(status == 200 && code.is_none(), &body));
            Ok::<_, StoreError>(Reply { status, code, body })
        };
        let reply = timeout(self.wait, reply)
            .await
            .inspect_err(|_| failed(Local::Deadline))
            .map_err(|e| lost(&e))??;
        self.idle.lock().expect("pool").push(sender);
        Ok(reply)
    }
}

/// The body of a successful reply, or what went wrong.
fn answer(reply: Reply) -> Result<Bytes, StoreError> {
    match (reply.status, reply.code) {
        (200, None) => Ok(reply.body),
        (_, Some(TIMEOUT_EXCEEDED)) => Err(StoreError::TimedOut),
        (status, Some(_)) => {
            let body = &reply.body[..reply.body.len().min(300)];
            let message = String::from_utf8_lossy(body).into_owned();
            Err(StoreError::Refused { status, message })
        }
        (status, None) => Err(StoreError::Indeterminate(format!("status {status}"))),
    }
}

/// The server's name for a call's statement. Attempt IDs are the caller's, so
/// two tenants may choose the same one; neither part can hold a colon.
pub fn query_id(tenant: &TenantId, attempt: &AttemptId) -> String {
    format!("{}:{}", tenant.as_str(), attempt.as_str())
}

/// The URL parameters that carry a call's name and limit. The server refuses a
/// limit over the user's maximum, so a longer one is shortened here.
fn call_params(call: Call<'_>, maximum: Duration) -> Vec<(&'static str, String)> {
    let mut params = Vec::new();
    if let Some(attempt) = call.attempt {
        params.push(("query_id", query_id(call.tenant, attempt)));
    }
    if let Some(limit) = call.time_limit {
        let limit = limit.clamp(Duration::from_millis(1), maximum);
        params.push(("max_execution_time", format!("{:.3}", limit.as_secs_f64())));
    }
    params
}

// ClickHouse's RowBinary format: little-endian numbers, strings behind a LEB128
// length, and a null flag before a nullable value.

fn put_length(out: &mut Vec<u8>, mut length: usize) {
    while length >= 0x80 {
        out.push(length as u8 | 0x80);
        length >>= 7;
    }
    out.push(length as u8);
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    put_length(out, bytes.len());
    out.extend_from_slice(bytes);
}

const TRUNCATED: StoreError = StoreError::Corrupt("reply ends early");

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8], StoreError> {
        if self.0.len() < length {
            return Err(TRUNCATED);
        }
        let (head, tail) = self.0.split_at(length);
        self.0 = tail;
        Ok(head)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], StoreError> {
        self.take(N)?.try_into().map_err(|_| TRUNCATED)
    }

    fn u8(&mut self) -> Result<u8, StoreError> {
        Ok(self.array::<1>()?[0])
    }

    fn u64(&mut self) -> Result<u64, StoreError> {
        Ok(u64::from_le_bytes(self.array()?))
    }

    fn length(&mut self) -> Result<usize, StoreError> {
        let mut length = 0;
        for shift in (0..35).step_by(7) {
            let byte = self.u8()?;
            length |= usize::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(length);
            }
        }
        Err(StoreError::Corrupt("length"))
    }

    fn bytes(&mut self) -> Result<&'a [u8], StoreError> {
        let length = self.length()?;
        self.take(length)
    }

    fn text(&mut self) -> Result<String, StoreError> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| StoreError::Corrupt("text column"))
    }

    fn null(&mut self) -> Result<bool, StoreError> {
        Ok(self.u8()? != 0)
    }
}

/// The lossless copy.
pub(crate) fn encode_data(data: &Data) -> Vec<u8> {
    match data {
        Data::Log(log) => ResourceLogs {
            resource: log.resource.clone(),
            scope_logs: vec![ScopeLogs {
                scope: log.scope.clone(),
                log_records: vec![log.record.clone()],
                schema_url: log.scope_schema_url.clone(),
            }],
            schema_url: log.resource_schema_url.clone(),
        }
        .encode_to_vec(),
        Data::Span(span) => ResourceSpans {
            resource: span.resource.clone(),
            scope_spans: vec![ScopeSpans {
                scope: span.scope.clone(),
                spans: vec![span.span.clone()],
                schema_url: span.scope_schema_url.clone(),
            }],
            schema_url: span.resource_schema_url.clone(),
        }
        .encode_to_vec(),
    }
}

pub(crate) fn decode_data(signal: Signal, bytes: &[u8]) -> Result<Data, StoreError> {
    let corrupt = || StoreError::Corrupt("lossless copy");
    match signal {
        Signal::Logs => {
            let mut copy = ResourceLogs::decode(bytes).map_err(|_| corrupt())?;
            let mut scope = copy.scope_logs.pop().ok_or_else(corrupt)?;
            let record = scope.log_records.pop().ok_or_else(corrupt)?;
            if !copy.scope_logs.is_empty() || !scope.log_records.is_empty() {
                return Err(corrupt());
            }
            Ok(Data::Log(Box::new(LogData {
                resource: copy.resource,
                scope: scope.scope,
                resource_schema_url: copy.schema_url,
                scope_schema_url: scope.schema_url,
                record,
            })))
        }
        Signal::Spans => {
            let mut copy = ResourceSpans::decode(bytes).map_err(|_| corrupt())?;
            let mut scope = copy.scope_spans.pop().ok_or_else(corrupt)?;
            let span = scope.spans.pop().ok_or_else(corrupt)?;
            if !copy.scope_spans.is_empty() || !scope.spans.is_empty() {
                return Err(corrupt());
            }
            Ok(Data::Span(Box::new(SpanData {
                resource: copy.resource,
                scope: scope.scope,
                resource_schema_url: copy.schema_url,
                scope_schema_url: scope.schema_url,
                span,
            })))
        }
    }
}

/// The column list of an insert, in the order [`encode_row`] writes.
pub(crate) fn insert_statement(signal: Signal) -> String {
    let names: Vec<&str> = fields(signal).iter().map(|f| f.name()).collect();
    format!(
        "INSERT INTO {}.records (tenant, time_ns, record_id, list_version, present, rejected, {}, \
         payload) FORMAT RowBinary",
        database(signal),
        names.join(", ")
    )
}

/// Appends one row and says how long its lossless copy is.
pub(crate) fn encode_row(out: &mut Vec<u8>, tenant: &str, row: &Row) -> Result<usize, StoreError> {
    let time = row.data.time_ns();
    if time == 0 {
        return Err(StoreError::Invalid("record has no time"));
    }
    let promoted = promote(&row.data);
    put_bytes(out, tenant.as_bytes());
    out.extend_from_slice(&time.to_le_bytes());
    put_bytes(out, row.id.as_str().as_bytes());
    out.extend_from_slice(&promoted.version.to_le_bytes());
    out.extend_from_slice(&promoted.present().to_le_bytes());
    out.extend_from_slice(&promoted.rejected.to_le_bytes());
    for field in fields(row.data.signal()) {
        let value = promoted.values.get(field);
        // `service` is in the sort key, so it cannot be null; the mask says
        // whether it is there.
        if *field != Field::Service {
            out.push(u8::from(value.is_none()));
        }
        match value {
            Some(Value::Text(text)) => put_bytes(out, text.as_bytes()),
            Some(Value::Int(number)) => out.extend_from_slice(&number.to_le_bytes()),
            None if *field == Field::Service => put_bytes(out, b""),
            None => {}
        }
    }
    let copy = encode_data(&row.data);
    put_bytes(out, &copy);
    Ok(copy.len())
}

/// The columns a read returns, in the order [`decode_page`] reads.
pub(crate) fn select_columns(signal: Signal) -> String {
    let names: Vec<&str> = fields(signal).iter().map(|f| f.name()).collect();
    format!(
        "record_id, time_ns, list_version, present, rejected, {}, payload",
        names.join(", ")
    )
}

fn select_statement(signal: Signal, filter: &str) -> String {
    format!(
        "SELECT {} FROM {}.records \
         WHERE {SCOPE}{filter} ORDER BY time_ns, record_id \
         LIMIT 1 BY time_ns, record_id, payload LIMIT {{limit:UInt64}} FORMAT RowBinary",
        select_columns(signal),
        database(signal)
    )
}

const SCOPE: &str =
    "tenant = {tenant:String} AND time_ns >= {start:UInt64} AND time_ns < {end:UInt64}";

fn decode_row(signal: Signal, reader: &mut Reader<'_>) -> Result<StoredRow, StoreError> {
    let id = RecordId::new(reader.text()?).map_err(|_| StoreError::Corrupt("record ID"))?;
    let time_ns = reader.u64()?;
    let version = u16::from_le_bytes(reader.array()?);
    let present = u32::from_le_bytes(reader.array()?);
    let rejected = u32::from_le_bytes(reader.array()?);
    if version != VERSION {
        return Err(StoreError::Corrupt("promoted field version"));
    }
    let mut values = BTreeMap::new();
    let mut known = 0;
    for field in fields(signal) {
        known |= field.bit();
        let masked = present & field.bit() != 0;
        let value = if *field == Field::Service {
            let text = reader.text()?;
            (masked || !text.is_empty()).then_some(Value::Text(text))
        } else if reader.null()? {
            None
        } else if field.is_int() {
            Some(Value::Int(reader.u64()?))
        } else {
            Some(Value::Text(reader.text()?))
        };
        if value.is_some() != masked {
            return Err(StoreError::Corrupt("column and presence mask disagree"));
        }
        if let Some(value) = value {
            values.insert(*field, value);
        }
    }
    if present & !known != 0 {
        return Err(StoreError::Corrupt("presence mask"));
    }
    let data = decode_data(signal, reader.bytes()?)?;
    if data.time_ns() != time_ns {
        return Err(StoreError::Corrupt("record and time column disagree"));
    }
    Ok(StoredRow {
        id,
        time_ns,
        promoted: Promoted {
            version,
            values,
            rejected,
        },
        data,
    })
}

pub(crate) fn decode_page(signal: Signal, body: &[u8], limit: usize) -> Result<Page, StoreError> {
    let mut reader = Reader(body);
    let mut rows = Vec::new();
    while !reader.0.is_empty() {
        rows.push(decode_row(signal, &mut reader)?);
    }
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    Ok(Page { rows, truncated })
}

/// A promoted column of the signal, as a nullable expression.
fn column(signal: Signal, field: Field) -> Result<String, StoreError> {
    if !fields(signal).contains(&field) {
        return Err(StoreError::Invalid("field is not promoted for the signal"));
    }
    Ok(if field == Field::Service {
        format!(
            "CAST(if(bitTest(present, {}), service, NULL), 'Nullable(String)')",
            field as u32
        )
    } else {
        field.name().to_owned()
    })
}

/// Parameters of a statement, by name.
type Params = Vec<(&'static str, String)>;

/// The statement for an aggregate and the parameters it adds to the scope.
fn aggregate_statement(
    signal: Signal,
    query: AggregateQuery<'_>,
) -> Result<(String, Params), StoreError> {
    // One row per logical record.
    let records = |columns: &str| {
        format!(
            "SELECT {columns} FROM {}.records WHERE {SCOPE} LIMIT 1 BY time_ns, record_id, payload",
            database(signal)
        )
    };
    Ok(match query {
        AggregateQuery::Count { group_by } => {
            let inner = records(&format!("{} AS v", column(signal, group_by)?));
            let statement = format!("SELECT v, count() FROM ({inner}) GROUP BY v FORMAT RowBinary");
            (statement, Vec::new())
        }
        AggregateQuery::TimeBuckets { width_ns } => {
            if width_ns == 0 {
                return Err(StoreError::Invalid("bucket width"));
            }
            let statement = format!(
                "SELECT intDiv(time_ns, {{width:UInt64}}) * {{width:UInt64}} AS bucket, count() \
                 FROM ({}) GROUP BY bucket ORDER BY bucket FORMAT RowBinary",
                records("time_ns")
            );
            (statement, vec![("param_width", width_ns.to_string())])
        }
        AggregateQuery::Quantiles { field, per_mille } => {
            if !field.is_int() {
                return Err(StoreError::Invalid("quantiles need a numeric field"));
            }
            if per_mille.is_empty() || per_mille.iter().any(|q| !(1..=1000).contains(q)) {
                return Err(StoreError::Invalid("quantile level"));
            }
            // The server's own quantile functions use other definitions.
            let inner = records(&format!("{} AS v", column(signal, field)?));
            let statement = format!(
                "SELECT length(arraySort(groupArray(v)) AS s), arrayMap(q -> \
                 s[greatest(1, intDiv(q * length(s) + 999, 1000))], {{levels:Array(UInt16)}}) \
                 FROM ({inner}) FORMAT RowBinary"
            );
            let levels: Vec<String> = per_mille.iter().map(u16::to_string).collect();
            let levels = format!("[{}]", levels.join(","));
            (statement, vec![("param_levels", levels)])
        }
    })
}

fn decode_aggregate(query: AggregateQuery<'_>, body: &[u8]) -> Result<AggregateResult, StoreError> {
    let mut reader = Reader(body);
    let result = match query {
        AggregateQuery::Count { group_by } => {
            let mut groups = Vec::new();
            while !reader.0.is_empty() {
                let value = if reader.null()? {
                    None
                } else if group_by.is_int() {
                    Some(Value::Int(reader.u64()?))
                } else {
                    Some(Value::Text(reader.text()?))
                };
                groups.push((value, reader.u64()?));
            }
            groups.sort();
            AggregateResult::Count(groups)
        }
        AggregateQuery::TimeBuckets { .. } => {
            let mut buckets = Vec::new();
            while !reader.0.is_empty() {
                buckets.push((reader.u64()?, reader.u64()?));
            }
            AggregateResult::TimeBuckets(buckets)
        }
        AggregateQuery::Quantiles { per_mille, .. } => {
            let count = reader.u64()?;
            if reader.length()? != per_mille.len() {
                return Err(StoreError::Corrupt("quantile count"));
            }
            let values = per_mille
                .iter()
                .map(|_| reader.u64())
                .collect::<Result<Vec<_>, _>>()?;
            AggregateResult::Quantiles((count > 0).then_some(values))
        }
    };
    if !reader.0.is_empty() {
        return Err(StoreError::Corrupt("aggregate reply"));
    }
    Ok(result)
}

fn check_window(window: Window) -> Result<(), StoreError> {
    if window.start_ns >= window.end_ns {
        return Err(StoreError::Invalid("time window"));
    }
    Ok(())
}

fn scope_params(call: Call<'_>, window: Window) -> Vec<(&'static str, String)> {
    let mut params = call_params(call, QUERY_LIMIT);
    params.push(("param_tenant", call.tenant.as_str().to_owned()));
    params.push(("param_start", window.start_ns.to_string()));
    params.push(("param_end", window.end_ns.to_string()));
    params
}

pub struct ClickHouse {
    pools: Vec<(Signal, Role, Pool)>,
}

impl ClickHouse {
    /// `password` gives the password of each signal's writer and reader.
    pub fn new(address: SocketAddr, password: impl Fn(Signal, Role) -> String) -> Self {
        let pools = SIGNALS
            .into_iter()
            .flat_map(|signal| ROLES.map(|role| (signal, role)))
            .map(|(signal, role)| {
                let pool = Pool::new(address, user(signal, role), password(signal, role));
                (signal, role, pool)
            })
            .collect();
        ClickHouse { pools }
    }

    pub(crate) fn pool(&self, signal: Signal, role: Role) -> &Pool {
        let found = self.pools.iter().find(|p| p.0 == signal && p.1 == role);
        &found.expect("a pool for every signal and role").2
    }

    async fn read(
        &self,
        call: Call<'_>,
        signal: Signal,
        filter: Option<(&str, &'static str, &str)>,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        check_window(window)?;
        if limit == 0 || limit > MAX_ROWS {
            return Err(StoreError::Invalid("row limit"));
        }
        let mut params = scope_params(call, window);
        // One past the limit, to learn whether more matched.
        params.push(("param_limit", (limit + 1).to_string()));
        let clause = match filter {
            Some((clause, name, value)) => {
                params.push((name, value.to_owned()));
                clause
            }
            None => "",
        };
        let statement = select_statement(signal, clause).into_bytes();
        let reply = self
            .pool(signal, Role::Reader)
            .send(&params, statement)
            .await?;
        decode_page(signal, &answer(reply)?, limit)
    }
}

impl Adapter for ClickHouse {
    fn declarations(&self) -> Declarations {
        DECLARATIONS
    }

    // The batch ID is not sent to the server: see the module's note.
    async fn write(
        &self,
        call: Call<'_>,
        _batch: &BatchId,
        rows: &[Row],
    ) -> Result<(), StoreError> {
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let signal = first.data.signal();
        let mut body = Vec::new();
        for row in rows {
            if row.data.signal() != signal {
                return Err(StoreError::Invalid("a batch holds one signal"));
            }
            encode_row(&mut body, call.tenant.as_str(), row)?;
        }
        if body.len() > MAX_WRITE_BYTES {
            return Err(StoreError::Invalid("batch too large"));
        }
        let mut params = call_params(call, WRITE_LIMIT);
        params.push(("query", insert_statement(signal)));
        let reply = self.pool(signal, Role::Writer).send(&params, body).await?;
        answer(reply).map(drop)
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, signal, None, window, limit).await
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let hex: String = trace.0.iter().map(|b| format!("{b:02x}")).collect();
        let filter = (
            " AND trace_id = {trace:String}",
            "param_trace",
            hex.as_str(),
        );
        self.read(call, signal, Some(filter), window, limit).await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let filter = (" AND record_id = {id:String}", "param_id", id.as_str());
        self.read(call, signal, Some(filter), window, limit).await
    }

    async fn aggregate(
        &self,
        call: Call<'_>,
        signal: Signal,
        query: AggregateQuery<'_>,
        window: Window,
    ) -> Result<AggregateResult, StoreError> {
        check_window(window)?;
        let (statement, extra) = aggregate_statement(signal, query)?;
        let mut params = scope_params(call, window);
        params.extend(extra);
        let reply = self
            .pool(signal, Role::Reader)
            .send(&params, statement.into_bytes())
            .await?;
        decode_aggregate(query, &answer(reply)?)
    }

    async fn delete(
        &self,
        call: Call<'_>,
        signal: Signal,
        ids: &[RecordId],
    ) -> Result<(), StoreError> {
        if ids.len() > MAX_ROWS {
            return Err(StoreError::Invalid("too many record IDs"));
        }
        let statement = format!(
            "DELETE FROM {}.records WHERE tenant = {{tenant:String}} \
             AND record_id IN {{ids:Array(String)}}",
            database(signal)
        );
        // A long list takes several statements, each with its own time limit.
        // One that fails leaves the earlier ones applied.
        for (part, list) in id_lists(ids).into_iter().enumerate() {
            let mut params = call_params(call, WRITE_LIMIT);
            // The server may still hold the name of the statement just answered.
            if let Some((_, name)) = params.iter_mut().find(|p| p.0 == "query_id") {
                if part > 0 {
                    name.push_str(&format!(":{}", part + 1));
                }
            }
            params.push(("param_tenant", call.tenant.as_str().to_owned()));
            params.push(("param_ids", list));
            let reply = self
                .pool(signal, Role::Writer)
                .send(&params, statement.clone().into_bytes())
                .await?;
            answer(reply)?;
        }
        Ok(())
    }
}

/// `ids` as array literals, each at most [`MAX_ID_LIST_BYTES`] once encoded
/// into a URL. Record IDs cannot hold a quote or a backslash.
fn id_lists(ids: &[RecordId]) -> Vec<String> {
    let encoded = |text: &str| -> usize {
        utf8_percent_encode(text, NON_ALPHANUMERIC)
            .map(str::len)
            .sum()
    };
    let mut lists = Vec::new();
    let (mut list, mut bytes) = (String::new(), 0);
    for id in ids {
        let item = format!("'{}',", id.as_str());
        let length = encoded(&item);
        if bytes + length > MAX_ID_LIST_BYTES && !list.is_empty() {
            lists.push(std::mem::take(&mut list));
            bytes = 0;
        }
        list.push_str(&item);
        bytes += length;
    }
    lists.push(list);
    lists
        .into_iter()
        .filter(|list| !list.is_empty())
        .map(|list| format!("[{}]", list.trim_end_matches(',')))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
    use opentelemetry_proto::tonic::logs::v1::LogRecord;
    use opentelemetry_proto::tonic::trace::v1::{span::Event, Span, Status};

    fn attribute(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue {
                value: Some(Any::StringValue(value.into())),
            }),
            key_strindex: 0,
        }
    }

    fn rows() -> [Row; 2] {
        let log = Row {
            id: RecordId::new("r-1").unwrap(),
            data: Data::Log(Box::new(LogData {
                resource: None,
                scope: None,
                resource_schema_url: "r".into(),
                scope_schema_url: "s".into(),
                record: LogRecord {
                    observed_time_unix_nano: 5,
                    severity_number: 9,
                    attributes: vec![attribute("error.type", &"é".repeat(100))],
                    ..Default::default()
                },
            })),
        };
        let span = Row {
            id: RecordId::new("s-1").unwrap(),
            data: Data::Span(Box::new(SpanData {
                resource: None,
                scope: None,
                resource_schema_url: String::new(),
                scope_schema_url: String::new(),
                span: Span {
                    name: "GET /".into(),
                    start_time_unix_nano: 7,
                    end_time_unix_nano: 9,
                    status: Some(Status::default()),
                    events: vec![Event::default()],
                    ..Default::default()
                },
            })),
        };
        [log, span]
    }

    /// A row as the server returns it: the insert's columns in the select's
    /// order, without the tenant.
    fn stored(row: &Row) -> Vec<u8> {
        let mut inserted = Vec::new();
        encode_row(&mut inserted, "t", row).unwrap();
        let mut reader = Reader(&inserted);
        reader.bytes().unwrap();
        let time = reader.take(8).unwrap();
        let mut out = Vec::new();
        put_bytes(&mut out, reader.bytes().unwrap());
        out.extend_from_slice(time);
        // Record ID now comes first.
        out.extend_from_slice(reader.0);
        out
    }

    #[test]
    fn a_row_reads_back_from_its_columns_and_copy() {
        for row in rows() {
            let body = stored(&row);
            let page = decode_page(row.data.signal(), &body, 1).unwrap();
            assert_eq!(page.rows.len(), 1);
            let found = &page.rows[0];
            assert_eq!((&found.id, found.time_ns), (&row.id, row.data.time_ns()));
            assert_eq!(found.data, row.data);
            assert_eq!(found.promoted, promote(&row.data));
            let cut = decode_page(row.data.signal(), &body[..body.len() - 1], 1);
            assert!(matches!(cut, Err(StoreError::Corrupt(_))), "{cut:?}");
        }
    }

    #[test]
    fn a_column_that_disagrees_with_the_mask_is_corrupt() {
        let [log, _] = rows();
        let mut body = stored(&log);
        // The mask follows the ID, the time and the version.
        let mask = 1 + log.id.as_str().len() + 8 + 2;
        body[mask] ^= Field::Severity.bit() as u8;
        let result = decode_page(Signal::Logs, &body, 1);
        assert!(matches!(result, Err(StoreError::Corrupt(_))), "{result:?}");
    }

    #[test]
    fn statements_hold_no_caller_value() {
        for signal in SIGNALS {
            let select = select_statement(signal, " AND record_id = {id:String}");
            assert!(select.contains(&format!("FROM {}.records", database(signal))));
            assert!(select.contains("tenant = {tenant:String}"));
            let bad = aggregate_statement(
                signal,
                AggregateQuery::Count {
                    group_by: if signal == Signal::Logs {
                        Field::Duration
                    } else {
                        Field::Severity
                    },
                },
            );
            assert!(matches!(bad, Err(StoreError::Invalid(_))));
        }
    }

    #[test]
    fn a_call_cannot_ask_for_more_than_the_declared_limit() {
        let tenant = TenantId::new("t").unwrap();
        let params = |limit| call_params(Call::within(&tenant, limit), QUERY_LIMIT);
        assert_eq!(params(Duration::from_secs(60))[0].1, "2.000");
        assert_eq!(params(Duration::ZERO)[0].1, "0.001");
    }

    #[test]
    fn one_attempt_id_names_a_different_query_in_each_tenant() {
        let attempt = AttemptId::new("a").unwrap();
        for name in ["t1", "t2"] {
            let tenant = TenantId::new(name).unwrap();
            let params = call_params(Call::new(&tenant).named(&attempt), QUERY_LIMIT);
            assert_eq!(params, [("query_id", format!("{name}:a"))]);
        }
    }

    #[test]
    fn a_long_id_list_is_split_to_fit_a_url_and_loses_nothing() {
        // The longest ID, of characters that each take three bytes encoded.
        let ids: Vec<RecordId> = (0..MAX_ROWS)
            .map(|n| RecordId::new(format!("{n:-<128}")).unwrap())
            .collect();
        let lists = id_lists(&ids);
        for list in &lists {
            let encoded: usize = utf8_percent_encode(list, NON_ALPHANUMERIC)
                .map(str::len)
                .sum();
            assert!(encoded < 50_000, "{encoded}");
        }
        let joined: Vec<&str> = lists
            .iter()
            .flat_map(|l| l[1..l.len() - 1].split(','))
            .collect();
        assert_eq!(joined.len(), ids.len());
        assert!(joined
            .iter()
            .zip(&ids)
            .all(|(item, id)| item.trim_matches('\'') == id.as_str()));
        assert!(id_lists(&[]).is_empty());
    }
}
