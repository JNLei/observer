//! Loki logs adapter for the pinned Loki 3.7.10 run with `../loki.yaml`. Ported
//! in part from `backend/headless/src/storage.rs` on the unmerged v0.3 branch.
//!
//! Each row is one entry in one stream per tenant. The line is the record ID and
//! the protobuf of the typed record in base64: the one lossless copy. Promoted
//! fields are structured metadata. The ID is in the line so that Loki never
//! sees two different records as the same entry. Unpromoted attributes cannot
//! be searched with LogQL in this layout.
//!
//! A page over about 16 MiB fails. Loki reports its own message cap as a
//! timeout, so a caller cannot tell that from a slow query; ask for fewer rows.
//! Loki refuses a line over 256 KiB, about 190 KB of record; the other rows of
//! the batch are stored.
//!
//! Loki turns U+FFFD in structured metadata into a space, so text columns are
//! escaped. A future filter on such a column must escape its value the same way.

use crate::contract::{
    Adapter, BatchId, Call, Capability, Data, Declarations, LogData, Page, RecordId, Row, Signal,
    StoreError, StoredRow, TenantId, TraceId, Window,
};
use crate::diagnosis::{begin, note, Local};
use crate::promote::{promote, Field, Promoted, Value, LOG_FIELDS, VERSION};
use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use bytes::Bytes;
use http_body_util::{BodyExt, Full, Limited};
use hyper::{client::conn::http1, header, Method, Request};
use hyper_util::rt::TokioIo;
use opentelemetry_proto::tonic::logs::v1::{ResourceLogs, ScopeLogs};
use percent_encoding::{utf8_percent_encode, NON_ALPHANUMERIC};
use prost::Message;
use serde::Deserialize;
use serde_json::{json, Map, Value as Json};
use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::net::UnixStream;
use tokio::task::JoinSet;
use tokio::time::timeout;

const STREAM: &str = r#"{observer_store="logs_v1"}"#;
/// `query_timeout` in `loki.yaml`. A per-call limit can only shorten it.
const QUERY_TIMEOUT: Duration = Duration::from_secs(2);
/// How long the adapter waits for any reply. Longer than the server's limit, so
/// a query that times out is normally reported by Loki.
const TRANSPORT_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_WRITE_BYTES: usize = 4 << 20;
const MAX_REPLY_BYTES: usize = 16 << 20;
/// One under Loki's default entry limit, to leave room for the look-ahead row.
const MAX_ROWS: usize = 4999;

const DECLARATIONS: Declarations = Declarations {
    adapter: "loki-logs",
    signals: &[Signal::Logs],
    visible_on_success: true,
    batch_dedup: false,
    batch_dedup_window: None,
    synced_before_ack: false,
    durability: "no sync before the reply is configured",
    query_time_limit: Some(QUERY_TIMEOUT),
    write_time_limit: None,
    aggregates: &[],
    deletion: None,
    native_queries: &[
        r#"{observer_store="logs_v1"} over [start, end)"#,
        r#"{observer_store="logs_v1"} | obs_trace_id="<32 hex digits>""#,
        r#"{observer_store="logs_v1"} | obs_id="<record ID>""#,
    ],
    limits: &["unpromoted attributes cannot be searched in this layout"],
};

/// The column holding a promoted field.
fn column(field: Field) -> String {
    format!("obs_{}", field.name())
}

/// One HTTP exchange over a new connection to a Unix socket.
pub(crate) async fn exchange(
    socket: &Path,
    request: Request<Full<Bytes>>,
) -> Result<(u16, Bytes), StoreError> {
    let unavailable = |e: &dyn std::fmt::Display| StoreError::Unavailable(e.to_string());
    let lost = |e: &dyn std::fmt::Display| StoreError::Indeterminate(e.to_string());
    begin();
    let failed = |local| note(|x| x.local = Some(local));
    let stream = UnixStream::connect(socket)
        .await
        .inspect_err(|_| failed(Local::Connect))
        .map_err(|e| unavailable(&e))?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .inspect_err(|_| failed(Local::Connect))
        .map_err(|e| unavailable(&e))?;
    let mut transport = JoinSet::new();
    transport.spawn(connection);
    let reply = async {
        note(|x| x.sent = true);
        let response = sender
            .send_request(request)
            .await
            .inspect_err(|_| failed(Local::Transport))
            .map_err(|e| lost(&e))?;
        let status = response.status().as_u16();
        note(|x| x.status = Some(status));
        let body = Limited::new(response.into_body(), MAX_REPLY_BYTES)
            .collect()
            .await
            .inspect_err(|e| failed(Local::of_body(&**e)))
            .map_err(|e| lost(&e))?
            .to_bytes();
        note(|x| x.body(status < 300, &body));
        Ok((status, body))
    };
    timeout(TRANSPORT_TIMEOUT, reply)
        .await
        .inspect_err(|_| failed(Local::Deadline))
        .map_err(|e| lost(&e))?
}

/// A text column as stored: `\` becomes `\\` and U+FFFD becomes `\u`.
fn escape(value: &str) -> String {
    value.replace('\\', "\\\\").replace('\u{fffd}', "\\u")
}

fn unescape(stored: &str) -> Result<String, StoreError> {
    let mut chars = stored.chars();
    let mut value = String::with_capacity(stored.len());
    while let Some(c) = chars.next() {
        value.push(match c {
            '\\' => match chars.next() {
                Some('\\') => '\\',
                Some('u') => '\u{fffd}',
                _ => return Err(StoreError::Corrupt("escaped column")),
            },
            other => other,
        });
    }
    Ok(value)
}

fn refused(status: u16, body: &[u8]) -> StoreError {
    let message = String::from_utf8_lossy(&body[..body.len().min(300)]).into_owned();
    StoreError::Refused { status, message }
}

/// The push entry for one row: `[timestamp, line, structured metadata]`.
fn entry(row: &Row) -> Result<Json, StoreError> {
    let Data::Log(log) = &row.data else {
        return Err(StoreError::Unsupported(Capability::Signal(
            row.data.signal(),
        )));
    };
    let time = row.data.time_ns();
    if time == 0 {
        return Err(StoreError::Invalid("record has no time"));
    }
    let copy = ResourceLogs {
        resource: log.resource.clone(),
        scope_logs: vec![ScopeLogs {
            scope: log.scope.clone(),
            log_records: vec![log.record.clone()],
            schema_url: log.scope_schema_url.clone(),
        }],
        schema_url: log.resource_schema_url.clone(),
    };
    let line = format!(
        "{} {}",
        row.id.as_str(),
        BASE64.encode(copy.encode_to_vec())
    );
    let promoted = promote(&row.data);
    let mut columns = Map::new();
    columns.insert("obs_id".into(), row.id.as_str().into());
    columns.insert("obs_v".into(), promoted.version.to_string().into());
    columns.insert("obs_present".into(), promoted.present().to_string().into());
    columns.insert("obs_rejected".into(), promoted.rejected.to_string().into());
    for (field, value) in &promoted.values {
        let value = match value {
            Value::Text(text) => escape(text),
            Value::Int(number) => number.to_string(),
        };
        columns.insert(column(*field), value.into());
    }
    Ok(json!([time.to_string(), line, columns]))
}

fn decode_copy(encoded: &str) -> Result<LogData, StoreError> {
    let corrupt = StoreError::Corrupt("lossless copy");
    let bytes = BASE64.decode(encoded).map_err(|_| corrupt.clone())?;
    let mut copy = ResourceLogs::decode(bytes.as_slice()).map_err(|_| corrupt.clone())?;
    let mut scope = copy.scope_logs.pop().ok_or_else(|| corrupt.clone())?;
    let record = scope.log_records.pop().ok_or_else(|| corrupt.clone())?;
    if !copy.scope_logs.is_empty() || !scope.log_records.is_empty() {
        return Err(corrupt);
    }
    Ok(LogData {
        resource: copy.resource,
        scope: scope.scope,
        resource_schema_url: copy.schema_url,
        scope_schema_url: scope.schema_url,
        record,
    })
}

/// Read the columns back. The presence mask says which fields exist: Loki drops
/// an empty value, so a present text field with no column is the empty string.
fn decode_promoted(columns: &HashMap<String, String>) -> Result<Promoted, StoreError> {
    let number = |key: &str| -> Result<u64, StoreError> {
        columns
            .get(key)
            .and_then(|v| v.parse().ok())
            .ok_or(StoreError::Corrupt("promoted column"))
    };
    if number("obs_v")? != u64::from(VERSION) {
        return Err(StoreError::Corrupt("promoted field version"));
    }
    let present = number("obs_present")?;
    let mut known = 0;
    let mut values = BTreeMap::new();
    for field in LOG_FIELDS {
        let key = column(field);
        known |= u64::from(field.bit());
        if present & u64::from(field.bit()) == 0 {
            if columns.contains_key(&key) {
                return Err(StoreError::Corrupt("column not in the presence mask"));
            }
            continue;
        }
        let value = if field.is_int() {
            Value::Int(number(&key)?)
        } else {
            Value::Text(unescape(columns.get(&key).map_or("", String::as_str))?)
        };
        values.insert(field, value);
    }
    if present & !known != 0 {
        return Err(StoreError::Corrupt("presence mask"));
    }
    let rejected =
        u32::try_from(number("obs_rejected")?).map_err(|_| StoreError::Corrupt("rejected mask"))?;
    Ok(Promoted {
        version: VERSION,
        values,
        rejected,
    })
}

#[derive(Deserialize)]
struct Reply {
    status: String,
    data: ReplyData,
}

#[derive(Deserialize)]
struct ReplyData {
    #[serde(rename = "resultType")]
    result_type: String,
    result: Vec<Stream>,
}

/// Loki folds structured metadata into the stream labels of a query result.
#[derive(Deserialize)]
struct Stream {
    stream: HashMap<String, String>,
    values: Vec<(String, String)>,
}

fn decode_page(bytes: &[u8], limit: usize) -> Result<Page, StoreError> {
    let unread = StoreError::Corrupt("query reply");
    let reply: Reply = serde_json::from_slice(bytes).map_err(|_| unread.clone())?;
    if reply.status != "success" || reply.data.result_type != "streams" {
        return Err(unread);
    }
    let mut rows = Vec::new();
    for stream in reply.data.result {
        for (stamp, line) in &stream.values {
            let (id, copy) = line
                .split_once(' ')
                .ok_or(StoreError::Corrupt("stored line"))?;
            let data = Data::Log(Box::new(decode_copy(copy)?));
            let time_ns = data.time_ns();
            if stream.stream.get("obs_id").map(String::as_str) != Some(id)
                || stamp.parse() != Ok(time_ns)
            {
                return Err(StoreError::Corrupt("line and columns disagree"));
            }
            rows.push(StoredRow {
                id: RecordId::new(id).map_err(|_| StoreError::Corrupt("record ID"))?,
                time_ns,
                promoted: decode_promoted(&stream.stream)?,
                data,
            });
        }
    }
    rows.sort_by(|a, b| (a.time_ns, &a.id).cmp(&(b.time_ns, &b.id)));
    let truncated = rows.len() > limit;
    rows.truncate(limit);
    Ok(Page { rows, truncated })
}

pub struct Loki {
    socket: PathBuf,
}

impl Loki {
    pub fn new(socket: impl Into<PathBuf>) -> Self {
        Loki {
            socket: socket.into(),
        }
    }

    fn request(method: Method, path: &str, tenant: &TenantId) -> hyper::http::request::Builder {
        Request::builder()
            .method(method)
            .uri(path)
            .header(header::HOST, "localhost")
            .header("X-Scope-OrgID", tenant.as_str())
    }

    async fn query(
        &self,
        call: Call<'_>,
        signal: Signal,
        filter: Option<(&str, &str)>,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        if signal != Signal::Logs {
            return Err(StoreError::Unsupported(Capability::Signal(signal)));
        }
        if window.start_ns >= window.end_ns || window.end_ns > i64::MAX as u64 {
            return Err(StoreError::Invalid("time window"));
        }
        if limit == 0 || limit > MAX_ROWS {
            return Err(StoreError::Invalid("row limit"));
        }
        let mut query = STREAM.to_owned();
        if let Some((column, value)) = filter {
            // Both are fixed here or built from types that exclude LogQL syntax.
            query.push_str(&format!(r#" | {column}="{value}""#));
        }
        let path = format!(
            "/loki/api/v1/query_range?query={}&start={}&end={}&limit={}&direction=forward",
            utf8_percent_encode(&query, NON_ALPHANUMERIC),
            window.start_ns,
            window.end_ns,
            limit + 1
        );
        let mut request = Self::request(Method::GET, &path, call.tenant);
        if let Some(time_limit) = call.time_limit {
            let ms = time_limit.min(QUERY_TIMEOUT).as_millis().max(1);
            request = request.header(
                "X-Loki-Query-Limits",
                format!(r#"{{"maxQueryTime":"{ms}ms"}}"#),
            );
        }
        let request = request
            .body(Full::default())
            .map_err(|_| StoreError::Invalid("request"))?;
        match exchange(&self.socket, request).await? {
            (200, body) => decode_page(&body, limit),
            (504, _) => Err(StoreError::TimedOut),
            (status, body) => Err(refused(status, &body)),
        }
    }
}

impl Adapter for Loki {
    fn declarations(&self) -> Declarations {
        DECLARATIONS
    }

    async fn write(
        &self,
        call: Call<'_>,
        _batch: &BatchId,
        rows: &[Row],
    ) -> Result<(), StoreError> {
        if call.time_limit.is_some() {
            return Err(StoreError::Unsupported(Capability::WriteTimeLimit));
        }
        let values = rows.iter().map(entry).collect::<Result<Vec<_>, _>>()?;
        if values.is_empty() {
            return Ok(());
        }
        let body =
            json!({"streams": [{"stream": {"observer_store": "logs_v1"}, "values": values}]})
                .to_string();
        if body.len() > MAX_WRITE_BYTES {
            return Err(StoreError::Invalid("batch too large"));
        }
        let request = Self::request(Method::POST, "/loki/api/v1/push", call.tenant)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| StoreError::Invalid("request"))?;
        match exchange(&self.socket, request).await? {
            (204, _) => Ok(()),
            (status @ 400..=499, body) => Err(refused(status, &body)),
            (status, _) => Err(StoreError::Indeterminate(format!("status {status}"))),
        }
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
        let hex: String = trace.0.iter().map(|b| format!("{b:02x}")).collect();
        let filter = column(Field::TraceId);
        self.query(call, signal, Some((&filter, &hex)), window, limit)
            .await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.query(call, signal, Some(("obs_id", id.as_str())), window, limit)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
    use opentelemetry_proto::tonic::logs::v1::LogRecord;

    /// A query reply for `entry`, as Loki sends it: empty columns dropped and
    /// U+FFFD turned into a space.
    fn reply(entry: &Json) -> Vec<u8> {
        let mut columns = entry[2].as_object().unwrap().clone();
        columns.retain(|_, v| v != "");
        for value in columns.values_mut() {
            *value = value.as_str().unwrap().replace('\u{fffd}', " ").into();
        }
        columns.insert("observer_store".into(), "logs_v1".into());
        json!({"status": "success", "data": {"resultType": "streams", "result": [
            {"stream": columns, "values": [[entry[0], entry[1]]]}
        ]}})
        .to_string()
        .into_bytes()
    }

    fn row() -> Row {
        let text = |key: &str, value: &str| KeyValue {
            key: key.into(),
            value: Some(AnyValue {
                value: Some(Any::StringValue(value.into())),
            }),
            key_strindex: 0,
        };
        let empty = text("error.type", "");
        let rewritten = text("gen_ai.tool.name", "caf\u{fffd} \\ \\u");
        Row {
            id: RecordId::new("r-1").unwrap(),
            data: Data::Log(Box::new(LogData {
                resource: None,
                scope: None,
                resource_schema_url: "r".into(),
                scope_schema_url: "s".into(),
                record: LogRecord {
                    observed_time_unix_nano: 5,
                    severity_number: 9,
                    attributes: vec![empty, rewritten],
                    ..Default::default()
                },
            })),
        }
    }

    #[test]
    fn an_entry_reads_back_with_its_dropped_empty_value() {
        let row = row();
        let page = decode_page(&reply(&entry(&row).unwrap()), 1).unwrap();
        assert_eq!(page.rows.len(), 1);
        let stored = &page.rows[0];
        assert_eq!((&stored.id, stored.time_ns), (&row.id, 5));
        assert_eq!(stored.data, row.data);
        assert_eq!(stored.promoted, promote(&row.data));
    }

    #[test]
    fn columns_that_disagree_with_the_mask_or_line_are_corrupt() {
        let good = entry(&row()).unwrap();
        for (column, value) in [
            ("obs_service", "invented"),
            ("obs_id", "other"),
            ("obs_v", "2"),
            ("obs_present", "1048576"),
        ] {
            let mut bad = good.clone();
            bad[2][column] = value.into();
            let result = decode_page(&reply(&bad), 1);
            assert!(matches!(result, Err(StoreError::Corrupt(_))), "{column}");
        }
    }

    #[test]
    fn declared_limits_match_the_config() {
        let config = include_str!("../loki.yaml");
        let seconds = QUERY_TIMEOUT.as_secs();
        assert!(config.contains(&format!("query_timeout: {seconds}s")));
        assert!(config.contains("per_request_limits_enabled: true"));
        assert!(config.contains(&format!("grpc_server_max_recv_msg_size: {MAX_REPLY_BYTES}")));
    }
}
