//! VictoriaTraces spans adapter for the pinned VictoriaTraces 0.13.0, over a
//! Unix socket. Ported in part from `backend/headless/src/trace_store.rs` on
//! the unmerged v0.3 branch.
//!
//! Each row is one native span with the adapter's attributes: the protobuf of
//! the typed record in base64 (the one lossless copy, because the store
//! flattens attribute types), its hash, the record ID, the promoted fields and a
//! sort key. The store has no deduplication, so every read collapses repeats of
//! one record ID, time and hash; rows that differ are all kept.
//!
//! **The write path is for this trial only.** The store replies 200 to an insert
//! while the rows are only in its memory: in this trial a killed server lost
//! them for several seconds afterwards. So after an insert the adapter makes the
//! store flush its buffers (`/internal/force_flush`), flush them to files
//! (`/internal/partition/snapshot/create` for each day partition the batch is
//! in, deleting the snapshot again) and then reads the rows back, because the
//! store also replies 200 to rows it drops. All of it goes over one connection,
//! which cannot outlive the server process that took the insert. These are
//! administration endpoints and each write waits for a snapshot, whose cost
//! grows with the partition's parts; no real ingestion path should do this.

use crate::clickhouse::{decode_data, encode_data};
use crate::contract::{
    Adapter, BatchId, Call, Capability, Data, Declarations, Page, RecordId, Row, Signal,
    StoreError, StoredRow, TenantId, TraceId, Window,
};
use crate::promote::{promote, Field, Promoted, Value, SPAN_FIELDS, VERSION};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::client::conn::http1;
use hyper::{header, Method, Request};
use hyper_util::rt::TokioIo;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans, Span};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use prost::Message;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::net::UnixStream;
use tokio::task::JoinSet;
use tokio::time::timeout;

/// `-search.maxQueryDuration` of the server the harness starts. A per-call
/// limit can only shorten it.
pub(crate) const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the adapter waits for any reply, barrier steps included.
const TRANSPORT_TIMEOUT: Duration = Duration::from_secs(10);
/// Snapshots older than this were left behind by a write that did not finish.
pub(crate) const STALE_SNAPSHOT: &str = "60s";
const MAX_WRITE_BYTES: usize = 8 << 20;
const MAX_REPLY_BYTES: usize = 32 << 20;
const MAX_ROWS: usize = 10_000;

const INSERT: &str = "/insert/opentelemetry/v1/traces";
const QUERY: &str = "/select/logsql/query";
const FLUSH: &str = "/internal/force_flush";
const SNAPSHOT: &str = "/internal/partition/snapshot";
const PROTOBUF: &str = "application/x-protobuf";
const FORM: &str = "application/x-www-form-urlencoded";

const TENANT: &str = "observe.tenant";
const BATCH: &str = "observe.batch";
const ID: &str = "observe.id";
const ORDER: &str = "observe.order";
const HASH: &str = "observe.hash";
const UNIT: &str = "observe.unit";
const PROMOTED_VERSION: &str = "observe.version";
const REJECTED: &str = "observe.rejected";

const DECLARATIONS: Declarations = Declarations {
    adapter: "victoriatraces-spans",
    signals: &[Signal::Spans],
    visible_on_success: true,
    batch_dedup: true,
    // Replays are collapsed on read; the store remembers no batch ID.
    batch_dedup_window: None,
    synced_before_ack: false,
    durability: "a plain insert's reply does not survive a killed server; each write is followed \
                 by a flush and a partition snapshot (trial only), after which it did. No fsync \
                 is claimed",
    query_time_limit: Some(QUERY_TIMEOUT),
    write_time_limit: None,
    aggregates: &[],
    deletion: None,
    native_queries: &[
        "tenant spans over [start, end) [with trace_id | record ID], repeats collapsed, in time \
         then ID order, first N",
        "after a write: the stored hashes of one tenant's batch",
    ],
    limits: &[
        "the write path uses administration endpoints and waits for a snapshot of each day it \
         writes: it is not viable for real ingestion",
        "the server authenticates nobody: whoever reaches its socket reads every tenant and can \
         use the administration endpoints",
        "a span without a 16-byte non-zero trace ID, or without a start time, is refused: the \
         store drops the former",
        "the store replies 200 to rows it drops (outside retention, over its size limits); the \
         write then fails as refused",
        "the store keeps every replay and only reads collapse them",
        "unpromoted attributes cannot be searched in this layout",
        "each span name becomes a log stream",
        "attempt names are not sent to the store, so a running query cannot be found or cancelled",
    ],
};

/// [`VictoriaTraces::without_barrier`].
const PLAIN: Declarations = Declarations {
    adapter: "victoriatraces-plain-insert",
    visible_on_success: false,
    durability: "a plain insert's reply does not survive a killed server",
    ..DECLARATIONS
};

/// The key rows sort and are windowed by: the time and then the record ID, each
/// half byte as a letter, so that the store's natural string order is the
/// contract's order and compares no number.
fn order_key(time_ns: u64, id: &str) -> String {
    let bytes = time_ns.to_be_bytes();
    let halves = bytes.iter().chain(id.as_bytes());
    halves
        .flat_map(|b| [b >> 4, b & 15])
        .map(|half| char::from(b'a' + half))
        .collect()
}

/// The name of the store's day partition for a start time: the UTC date.
fn partition(time_ns: u64) -> String {
    // Howard Hinnant's days-to-civil conversion, for days since 1970.
    let z = time_ns / 86_400_000_000_000 + 719_468;
    let (era, of_era) = (z / 146_097, z % 146_097);
    let year_of_era = (of_era - of_era / 1460 + of_era / 36_524 - of_era / 146_096) / 365;
    let of_year = of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    // Months counted from March.
    let month = (5 * of_year + 2) / 153;
    let day = of_year - (153 * month + 2) / 5 + 1;
    let month = if month < 10 { month + 3 } else { month - 9 };
    let year = year_of_era + era * 400 + u64::from(month <= 2);
    format!("{year:04}{month:02}{day:02}")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// The store's tenant pair. Reads also filter on the tenant name, so a shared
/// pair could not show one tenant another's rows.
fn account(tenant: &TenantId) -> (u32, u32) {
    let digest = Sha256::digest(tenant.as_str());
    let word = |at: usize| u32::from_be_bytes(digest[at..at + 4].try_into().expect("4 bytes"));
    (word(0), word(4))
}

fn attribute(key: String, value: String) -> KeyValue {
    KeyValue {
        key,
        value: Some(AnyValue {
            value: Some(Any::StringValue(value)),
        }),
        key_strindex: 0,
    }
}

/// What identifies a stored row: its sort key and the hash of its copy.
type Key = (String, String);

/// The native span for one row.
fn storage_span(tenant: &TenantId, batch: &BatchId, row: &Row) -> Result<(Span, Key), StoreError> {
    let Data::Span(data) = &row.data else {
        return Err(StoreError::Unsupported(Capability::Signal(
            row.data.signal(),
        )));
    };
    let span = &data.span;
    if span.trace_id.len() != 16 || span.trace_id.iter().all(|b| *b == 0) {
        return Err(StoreError::Invalid("span has no trace ID"));
    }
    let time = row.data.time_ns();
    if time == 0 {
        return Err(StoreError::Invalid("record has no time"));
    }
    let unit = encode_data(&row.data);
    let key = (
        order_key(time, row.id.as_str()),
        hex(&Sha256::digest(&unit)),
    );
    let promoted = promote(&row.data);
    let mut attributes: Vec<KeyValue> = [
        (TENANT, tenant.as_str().to_owned()),
        (BATCH, batch.as_str().to_owned()),
        (ID, row.id.as_str().to_owned()),
        (ORDER, key.0.clone()),
        (HASH, key.1.clone()),
        (UNIT, BASE64.encode(unit)),
        (PROMOTED_VERSION, promoted.version.to_string()),
        (REJECTED, promoted.rejected.to_string()),
    ]
    .into_iter()
    .map(|(name, value)| attribute(name.into(), value))
    .collect();
    for (field, value) in &promoted.values {
        // The store drops an empty value, so every value has a mark in front.
        let value = match value {
            Value::Text(text) => format!("={text}"),
            Value::Int(number) => format!("={number}"),
        };
        attributes.push(attribute(column(*field), value));
    }
    let native = Span {
        trace_id: span.trace_id.clone(),
        span_id: span.span_id.clone(),
        parent_span_id: span.parent_span_id.clone(),
        name: span.name.clone(),
        kind: span.kind,
        start_time_unix_nano: span.start_time_unix_nano,
        end_time_unix_nano: span.end_time_unix_nano,
        status: span.status.clone(),
        attributes,
        ..Default::default()
    };
    Ok((native, key))
}

/// The attribute holding a promoted field.
fn column(field: Field) -> String {
    format!("observe.p.{}", field.name())
}

/// A span attribute's field name in a query and in its reply.
fn native(name: &str) -> String {
    format!("span_attr:{name}")
}

fn decode_promoted(columns: &HashMap<String, String>) -> Result<Promoted, StoreError> {
    let corrupt = || StoreError::Corrupt("promoted column");
    let number = |name: &str| -> Result<u64, StoreError> {
        columns
            .get(&native(name))
            .and_then(|v| v.parse().ok())
            .ok_or_else(corrupt)
    };
    if number(PROMOTED_VERSION)? != u64::from(VERSION) {
        return Err(StoreError::Corrupt("promoted field version"));
    }
    let mut values = BTreeMap::new();
    for field in SPAN_FIELDS {
        let Some(value) = columns.get(&native(&column(field))) else {
            continue;
        };
        let value = value.strip_prefix('=').ok_or_else(corrupt)?;
        let value = if field.is_int() {
            Value::Int(value.parse().map_err(|_| corrupt())?)
        } else {
            Value::Text(value.into())
        };
        values.insert(field, value);
    }
    Ok(Promoted {
        version: VERSION,
        values,
        rejected: u32::try_from(number(REJECTED)?).map_err(|_| corrupt())?,
    })
}

fn decode_row(tenant: &TenantId, line: &str) -> Result<StoredRow, StoreError> {
    let unread = || StoreError::Corrupt("query reply");
    let columns: HashMap<String, String> = serde_json::from_str(line).map_err(|_| unread())?;
    // The store leaves an empty field out.
    let field = |name: &str| columns.get(name).map_or("", String::as_str);
    let ours = |name: &str| field(&native(name));
    if ours(TENANT) != tenant.as_str() {
        return Err(StoreError::Corrupt("another tenant's row"));
    }
    let unit = BASE64
        .decode(ours(UNIT))
        .map_err(|_| StoreError::Corrupt("lossless copy"))?;
    if hex(&Sha256::digest(&unit)) != ours(HASH) {
        return Err(StoreError::Corrupt("copy and hash disagree"));
    }
    let data = decode_data(Signal::Spans, &unit)?;
    let Data::Span(copy) = &data else {
        return Err(StoreError::Corrupt("lossless copy"));
    };
    let span = &copy.span;
    let id = RecordId::new(ours(ID)).map_err(|_| StoreError::Corrupt("record ID"))?;
    let time_ns = data.time_ns();
    let end = match field("end_time_unix_nano") {
        "" => Ok(0),
        end => end.parse(),
    };
    if ours(ORDER) != order_key(time_ns, id.as_str())
        || field("trace_id") != hex(&span.trace_id)
        || field("span_id") != hex(&span.span_id)
        || field("name") != span.name
        || field("start_time_unix_nano").parse() != Ok(time_ns)
        || end != Ok(span.end_time_unix_nano)
    {
        return Err(StoreError::Corrupt("native fields and copy disagree"));
    }
    Ok(StoredRow {
        id,
        time_ns,
        promoted: decode_promoted(&columns)?,
        data,
    })
}

/// The pipes of a read: collapse identical rows, then order and cut.
fn read_pipes(limit: usize) -> String {
    let ours = [ORDER, HASH, ID, TENANT, UNIT, PROMOTED_VERSION, REJECTED];
    let fields: Vec<String> = ours
        .into_iter()
        .map(str::to_owned)
        .chain(SPAN_FIELDS.into_iter().map(column))
        .map(|name| format!("\"{}\"", native(&name)))
        .chain(
            [
                "trace_id",
                "span_id",
                "name",
                "start_time_unix_nano",
                "end_time_unix_nano",
            ]
            .map(str::to_owned),
        )
        .collect();
    format!(
        " | uniq by ({}) | sort by (\"{}\") | limit {limit}",
        fields.join(", "),
        native(ORDER)
    )
}

fn refused(status: u16, body: &[u8]) -> StoreError {
    let message = String::from_utf8_lossy(&body[..body.len().min(300)]).into_owned();
    StoreError::Refused { status, message }
}

/// One connection to the server, so that everything sent on it reaches one
/// server process.
pub(crate) struct Connection {
    sender: http1::SendRequest<Full<Bytes>>,
    _transport: JoinSet<()>,
    limit: Duration,
}

/// A reply's status, and its body unless that was cut off.
pub(crate) type Reply = (u16, Result<Bytes, String>);

impl Connection {
    pub(crate) async fn open(socket: &Path, limit: Duration) -> Result<Self, StoreError> {
        let unavailable = |e: &dyn std::fmt::Display| StoreError::Unavailable(e.to_string());
        let stream = UnixStream::connect(socket)
            .await
            .map_err(|e| unavailable(&e))?;
        let (sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| unavailable(&e))?;
        let mut transport = JoinSet::new();
        transport.spawn(async move {
            let _ = connection.await;
        });
        Ok(Connection {
            sender,
            _transport: transport,
            limit,
        })
    }

    pub(crate) async fn send(
        &mut self,
        request: Request<Full<Bytes>>,
    ) -> Result<Reply, StoreError> {
        let lost = |e: &dyn std::fmt::Display| StoreError::Indeterminate(e.to_string());
        let exchange = async {
            self.sender.ready().await.map_err(|e| lost(&e))?;
            let response = self
                .sender
                .send_request(request)
                .await
                .map_err(|e| lost(&e))?;
            let status = response.status().as_u16();
            let body = Limited::new(response.into_body(), MAX_REPLY_BYTES)
                .collect()
                .await
                .map(|body| body.to_bytes())
                .map_err(|e| e.to_string());
            Ok((status, body))
        };
        timeout(self.limit, exchange).await.map_err(|e| lost(&e))?
    }

    /// A POST whose whole reply is needed.
    pub(crate) async fn post(
        &mut self,
        tenant: Option<&TenantId>,
        path: &str,
        content: &str,
        body: Vec<u8>,
    ) -> Result<(u16, Bytes), StoreError> {
        let (status, body) = self.send(request(tenant, path, content, body)?).await?;
        Ok((status, body.map_err(StoreError::Indeterminate)?))
    }

    /// An administration call. Anything but success leaves the outcome unknown.
    pub(crate) async fn internal(&mut self, path: &str) -> Result<Bytes, StoreError> {
        match self.post(None, path, FORM, Vec::new()).await? {
            (200 | 204, body) => Ok(body),
            (status, _) => Err(StoreError::Indeterminate(format!(
                "{path} replied {status}"
            ))),
        }
    }
}

fn request(
    tenant: Option<&TenantId>,
    path: &str,
    content: &str,
    body: Vec<u8>,
) -> Result<Request<Full<Bytes>>, StoreError> {
    let mut request = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, content)
        .header(header::CONTENT_LENGTH, body.len());
    if let Some(tenant) = tenant {
        let (account, project) = account(tenant);
        request = request
            .header("AccountID", account)
            .header("ProjectID", project);
    }
    request
        .body(Full::new(Bytes::from(body)))
        .map_err(|_| StoreError::Invalid("request"))
}

fn form(query: &str, limit: Duration) -> Vec<u8> {
    format!(
        "query={}&disable_latency_offset=1&timeout={}ms",
        utf8_percent_encode(query, NON_ALPHANUMERIC),
        limit.as_millis().max(1)
    )
    .into_bytes()
}

pub struct VictoriaTraces {
    socket: PathBuf,
    barrier: bool,
    transport: Duration,
}

impl VictoriaTraces {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        VictoriaTraces {
            socket: socket.into(),
            barrier: true,
            transport: TRANSPORT_TIMEOUT,
        }
    }

    /// Acknowledges as soon as the store replies to the insert. The kill check's
    /// negative control: it must lose acknowledged rows.
    pub fn without_barrier(socket: impl Into<PathBuf>) -> Self {
        VictoriaTraces {
            barrier: false,
            ..VictoriaTraces::new(socket)
        }
    }

    /// Make the store write what it has taken for the day partitions `days` to
    /// files, then see that `keys` are there.
    async fn persist(
        &self,
        connection: &mut Connection,
        tenant: &TenantId,
        batch: &BatchId,
        keys: &[Key],
        days: BTreeSet<String>,
    ) -> Result<(), StoreError> {
        connection.internal(FLUSH).await?;
        let mut unwritten = None;
        for day in days {
            let create = format!("{SNAPSHOT}/create?partition_prefix={day}");
            let created = connection.internal(&create).await?;
            let paths: Vec<String> = serde_json::from_slice(&created)
                .map_err(|_| StoreError::Indeterminate("unreadable snapshot reply".into()))?;
            if paths.is_empty() {
                unwritten = Some(day);
            }
            for path in paths {
                let path = utf8_percent_encode(&path, NON_ALPHANUMERIC);
                connection
                    .internal(&format!("{SNAPSHOT}/delete?path={path}"))
                    .await?;
            }
        }
        connection
            .internal(&format!("{SNAPSHOT}/delete_stale?max_age={STALE_SNAPSHOT}"))
            .await?;
        // The store replies 200 to rows it drops.
        let query = format!(
            "\"{}\":=\"{}\" \"{}\":=\"{}\" | uniq by (\"{}\", \"{}\")",
            native(TENANT),
            tenant.as_str(),
            native(BATCH),
            batch.as_str(),
            native(ORDER),
            native(HASH),
        );
        let (status, body) = connection
            .post(Some(tenant), QUERY, FORM, form(&query, QUERY_TIMEOUT))
            .await?;
        if status != 200 {
            return Err(StoreError::Indeterminate(format!(
                "reading back replied {status}"
            )));
        }
        let unread = |_| StoreError::Indeterminate("unreadable read-back".into());
        let mut stored = HashSet::new();
        for line in serde_json::Deserializer::from_slice(&body).into_iter() {
            let mut line: HashMap<String, String> = line.map_err(unread)?;
            let mut take = |name| line.remove(&native(name)).unwrap_or_default();
            stored.insert((take(ORDER), take(HASH)));
        }
        let missing = keys.iter().filter(|key| !stored.contains(key)).count();
        if missing > 0 {
            return Err(StoreError::Refused {
                status: 200,
                message: format!(
                    "the store acknowledged {} spans and does not hold {missing} of them",
                    keys.len()
                ),
            });
        }
        // Rows that are there, in a partition no snapshot covered.
        if let Some(day) = unwritten {
            return Err(StoreError::Indeterminate(format!(
                "no partition {day} was written"
            )));
        }
        Ok(())
    }

    async fn query(
        &self,
        call: Call<'_>,
        signal: Signal,
        filter: Option<(String, &str)>,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        if signal != Signal::Spans {
            return Err(StoreError::Unsupported(Capability::Signal(signal)));
        }
        if window.start_ns >= window.end_ns {
            return Err(StoreError::Invalid("time window"));
        }
        if limit == 0 || limit > MAX_ROWS {
            return Err(StoreError::Invalid("row limit"));
        }
        let mut query = format!(
            "\"{}\":=\"{}\" \"{}\":string_range(\"{}\", \"{}\")",
            native(TENANT),
            call.tenant.as_str(),
            native(ORDER),
            order_key(window.start_ns, ""),
            order_key(window.end_ns, ""),
        );
        if let Some((field, value)) = filter {
            // Fixed here or built from types that exclude query syntax.
            query.push_str(&format!(" \"{field}\":=\"{value}\""));
        }
        query.push_str(&read_pipes(limit + 1));
        let time_limit = call
            .time_limit
            .map_or(QUERY_TIMEOUT, |l| l.min(QUERY_TIMEOUT));
        let mut connection = Connection::open(&self.socket, self.transport).await?;
        let request = request(Some(call.tenant), QUERY, FORM, form(&query, time_limit))?;
        let started = Instant::now();
        let body = match connection.send(request).await? {
            (200, Ok(body)) => body,
            // A reply already under way is cut off when the limit passes.
            (200, Err(_)) if started.elapsed() >= time_limit => return Err(StoreError::TimedOut),
            (503, Ok(body))
                if String::from_utf8_lossy(&body).contains("-search.maxQueryDuration") =>
            {
                return Err(StoreError::TimedOut)
            }
            (_, Err(error)) => return Err(StoreError::Indeterminate(error)),
            (status, Ok(body)) => return Err(refused(status, &body)),
        };
        let text = std::str::from_utf8(&body).map_err(|_| StoreError::Corrupt("query reply"))?;
        let mut rows = text
            .lines()
            .map(|line| decode_row(call.tenant, line))
            .collect::<Result<Vec<_>, _>>()?;
        let truncated = rows.len() > limit;
        rows.truncate(limit);
        Ok(Page { rows, truncated })
    }
}

impl Adapter for VictoriaTraces {
    fn declarations(&self) -> Declarations {
        if self.barrier {
            DECLARATIONS
        } else {
            PLAIN
        }
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        if let Some(row) = rows.iter().find(|r| r.data.signal() != Signal::Spans) {
            return Err(StoreError::Unsupported(Capability::Signal(
                row.data.signal(),
            )));
        }
        if call.time_limit.is_some() {
            return Err(StoreError::Unsupported(Capability::WriteTimeLimit));
        }
        let (spans, keys): (Vec<Span>, Vec<Key>) = rows
            .iter()
            .map(|row| storage_span(call.tenant, batch, row))
            .collect::<Result<Vec<_>, _>>()?
            .into_iter()
            .unzip();
        if spans.is_empty() {
            return Ok(());
        }
        let days = rows.iter().map(|r| partition(r.data.time_ns())).collect();
        let body = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                scope_spans: vec![ScopeSpans {
                    spans,
                    ..Default::default()
                }],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        if body.len() > MAX_WRITE_BYTES {
            return Err(StoreError::Invalid("batch too large"));
        }
        let mut connection = Connection::open(&self.socket, self.transport).await?;
        match connection
            .post(Some(call.tenant), INSERT, PROTOBUF, body)
            .await?
        {
            // A full success is an empty response message.
            (200, reply) if reply.is_empty() => {}
            (status, reply) => return Err(refused(status, &reply)),
        }
        if !self.barrier {
            return Ok(());
        }
        self.persist(&mut connection, call.tenant, batch, &keys, days)
            .await
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.query(call, signal, None, window, limit).await
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let filter = ("trace_id".to_owned(), hex(&trace.0));
        let filter = Some((filter.0, filter.1.as_str()));
        self.query(call, signal, filter, window, limit).await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let filter = Some((native(ID), id.as_str()));
        self.query(call, signal, filter, window, limit).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::SpanData;
    use serde_json::{json, Value as Json};
    use std::sync::{Arc, Mutex};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixListener;

    fn row(id: &str, time: u64) -> Row {
        Row {
            id: RecordId::new(id).unwrap(),
            data: Data::Span(Box::new(SpanData {
                resource: None,
                scope: None,
                resource_schema_url: String::new(),
                scope_schema_url: String::new(),
                span: Span {
                    trace_id: vec![1; 16],
                    span_id: vec![2; 8],
                    name: "op".into(),
                    start_time_unix_nano: time,
                    end_time_unix_nano: time + 5,
                    attributes: vec![attribute("error.type".into(), String::new())],
                    ..Default::default()
                },
            })),
        }
    }

    fn tenant() -> TenantId {
        TenantId::new("t").unwrap()
    }

    fn batch() -> BatchId {
        BatchId::new("b").unwrap()
    }

    /// What the store would answer a query with for `row`.
    fn reply_line(row: &Row) -> String {
        let (span, _) = storage_span(&tenant(), &batch(), row).unwrap();
        let mut line = serde_json::Map::new();
        for kv in &span.attributes {
            let Some(Any::StringValue(value)) = &kv.value.as_ref().unwrap().value else {
                panic!("a string");
            };
            line.insert(native(&kv.key), value.as_str().into());
        }
        for (name, value) in [
            ("trace_id", hex(&span.trace_id)),
            ("span_id", hex(&span.span_id)),
            ("name", span.name.clone()),
            (
                "start_time_unix_nano",
                span.start_time_unix_nano.to_string(),
            ),
            ("end_time_unix_nano", span.end_time_unix_nano.to_string()),
        ] {
            line.insert(name.into(), Json::from(value));
        }
        Json::from(line).to_string()
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Failure {
        Status,
        HangUp,
        Silent,
    }

    /// The connection number and path of each request a stub got.
    type Seen = Arc<Mutex<Vec<(usize, String)>>>;

    /// A store that answers every step, except that step `fail` goes wrong.
    /// Records the path of each request and the connection it came on.
    fn stub(
        socket: &Path,
        fail: Option<(&'static str, Failure)>,
        read_back: String,
    ) -> (JoinSet<()>, Seen) {
        let listener = UnixListener::bind(socket).unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let record = seen.clone();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let mut connections = JoinSet::new();
            let mut number = 0;
            while let Ok((mut client, _)) = listener.accept().await {
                number += 1;
                let (record, read_back) = (record.clone(), read_back.clone());
                connections.spawn(async move {
                    let mut pending = Vec::new();
                    loop {
                        let head = loop {
                            let text = String::from_utf8_lossy(&pending);
                            if let Some(end) = text.find("\r\n\r\n") {
                                let head = text[..end + 4].to_owned();
                                let length = head
                                    .lines()
                                    .find_map(|l| l.strip_prefix("content-length: "))
                                    .map_or(0, |n| n.parse().unwrap());
                                // The head is ASCII; the body may not be.
                                if pending.len() >= head.len() + length {
                                    pending.drain(..head.len() + length);
                                    break head;
                                }
                            }
                            let mut chunk = [0; 4096];
                            let Ok(read @ 1..) = client.read(&mut chunk).await else {
                                return;
                            };
                            pending.extend_from_slice(&chunk[..read]);
                        };
                        let path = head.split(' ').nth(1).unwrap().to_owned();
                        record.lock().unwrap().push((number, path.clone()));
                        let failing = fail.filter(|(at, _)| path.starts_with(at));
                        let (status, body) = match failing {
                            Some((_, Failure::HangUp)) => return,
                            Some((_, Failure::Silent)) => return std::future::pending().await,
                            Some((_, Failure::Status)) => (500, String::new()),
                            None if path.starts_with(&format!("{SNAPSHOT}/create")) => {
                                (200, json!(["/data/snapshots/1"]).to_string())
                            }
                            None if path == QUERY => (200, read_back.clone()),
                            None => (200, String::new()),
                        };
                        let reply = format!(
                            "HTTP/1.1 {status} X\r\ncontent-length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        if client.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        (tasks, seen)
    }

    struct Directory(PathBuf);

    impl Directory {
        fn new(name: &str) -> Self {
            let path = std::env::temp_dir().join(format!("obs-vt-{name}-{}", std::process::id()));
            std::fs::create_dir(&path).unwrap();
            Directory(path)
        }

        fn socket(&self, name: usize) -> PathBuf {
            self.0.join(format!("s{name}"))
        }
    }

    impl Drop for Directory {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn write(
        socket: &Path,
        fail: Option<(&'static str, Failure)>,
        read_back: String,
    ) -> (Result<(), StoreError>, Vec<(usize, String)>) {
        let (_server, seen) = stub(socket, fail, read_back);
        let adapter = VictoriaTraces {
            transport: Duration::from_millis(500),
            ..VictoriaTraces::new(socket)
        };
        let result = adapter
            .write(Call::new(&tenant()), &batch(), &[row("r", 10)])
            .await;
        let seen = seen.lock().unwrap().clone();
        (result, seen)
    }

    #[tokio::test]
    async fn a_write_is_ok_only_after_every_step_on_one_connection() {
        let directory = Directory::new("ok");
        let (result, seen) = write(&directory.socket(0), None, reply_line(&row("r", 10))).await;
        assert_eq!(result, Ok(()));
        let delete = format!("{SNAPSHOT}/delete?path=%2Fdata%2Fsnapshots%2F1");
        let stale = format!("{SNAPSHOT}/delete_stale?max_age={STALE_SNAPSHOT}");
        let create = format!("{SNAPSHOT}/create?partition_prefix=19700101");
        let steps = [INSERT, FLUSH, &create, &delete, &stale, QUERY];
        assert_eq!(seen, steps.map(|path| (1, path.to_owned())));
    }

    #[tokio::test]
    async fn a_failed_or_timed_out_barrier_is_unknown_never_ok() {
        let directory = Directory::new("fail");
        let steps = [
            FLUSH,
            "/internal/partition/snapshot/create",
            "/internal/partition/snapshot/delete?",
            "/internal/partition/snapshot/delete_stale",
            QUERY,
        ];
        let mut socket = 0;
        for step in steps {
            for failure in [Failure::Status, Failure::HangUp, Failure::Silent] {
                socket += 1;
                let fail = Some((step, failure));
                let line = reply_line(&row("r", 10));
                let (result, _) = write(&directory.socket(socket), fail, line).await;
                assert!(
                    matches!(result, Err(StoreError::Indeterminate(_))),
                    "{step} {failure:?}: {result:?}"
                );
            }
        }
    }

    #[tokio::test]
    async fn rows_the_store_dropped_are_refused() {
        let directory = Directory::new("dropped");
        let (result, _) = write(&directory.socket(0), None, String::new()).await;
        assert!(
            matches!(result, Err(StoreError::Refused { status: 200, .. })),
            "{result:?}"
        );
    }

    #[tokio::test]
    async fn what_cannot_be_stored_is_refused_before_anything_is_sent() {
        let adapter = VictoriaTraces::new("/nowhere");
        let tenant = tenant();
        let call = Call::new(&tenant);
        let mut lost = row("r", 10);
        if let Data::Span(data) = &mut lost.data {
            data.span.trace_id = vec![0; 16];
        }
        for (row, wanted) in [
            (lost, "span has no trace ID"),
            (row("r", 0), "record has no time"),
        ] {
            let result = adapter.write(call, &batch(), &[row]).await;
            assert_eq!(result, Err(StoreError::Invalid(wanted)));
        }
        let limited = Call::within(&tenant, Duration::from_secs(1));
        assert_eq!(
            adapter.write(limited, &batch(), &[row("r", 10)]).await,
            Err(StoreError::Unsupported(Capability::WriteTimeLimit))
        );
    }

    #[test]
    fn a_stored_row_reads_back_and_a_changed_one_is_corrupt() {
        let written = row("r", 10);
        let line = reply_line(&written);
        let stored = decode_row(&tenant(), &line).unwrap();
        assert_eq!(stored.data, written.data);
        assert_eq!(stored.promoted, promote(&written.data));
        assert_eq!(
            stored.promoted.values[&Field::ErrorType],
            Value::Text(String::new())
        );
        let other = TenantId::new("u").unwrap();
        assert!(matches!(
            decode_row(&other, &line),
            Err(StoreError::Corrupt(_))
        ));
        let renamed = line.replace("\"name\":\"op\"", "\"name\":\"other\"");
        assert!(matches!(
            decode_row(&tenant(), &renamed),
            Err(StoreError::Corrupt(_))
        ));
    }

    #[test]
    fn a_time_is_in_its_utc_day_partition() {
        const DAY: u64 = 86_400_000_000_000;
        for (time, day) in [
            (0, "19700101"),
            (DAY - 1, "19700101"),
            (DAY, "19700102"),
            (11_016 * DAY, "20000229"),
            (20_453 * DAY, "20251231"),
            (20_813 * DAY, "20261226"),
            (21_243 * DAY, "20280229"),
        ] {
            assert_eq!(partition(time), day, "{time}");
        }
    }

    #[test]
    fn the_sort_key_orders_by_time_then_id() {
        let mut rows = [
            (10, "b-9"),
            (10, "b-10"),
            (10, "b"),
            (11, "a"),
            (9, "c"),
            (266, "z"),
            (265, "y"),
            (u64::MAX, "a"),
        ];
        let mut by_key = rows;
        rows.sort_unstable();
        by_key.sort_unstable_by_key(|(time, id)| order_key(*time, id));
        assert_eq!(rows, by_key);
        assert!(order_key(10, "") < order_key(10, "a") && order_key(10, "zz") < order_key(11, ""));
    }
}
