//! Benchmark-only bbolt logs and spans adapter: an exploratory trial arm,
//! outside ADR-020's candidates, that selects no engine or language. The store
//! is a private Go process (`benchmarks/storage/bbolt`) reached over a Unix
//! socket. It keeps payloads opaque; the time, trace ID and promoted columns it
//! holds are derived here when a batch is written.

use crate::clickhouse::{decode_data, encode_data, fields};
use crate::contract::{
    Adapter, BatchId, Call, Capability, Data, Declarations, Page, RecordId, Row, Signal,
    StoreError, StoredRow, TraceId, Window,
};
use crate::loki::exchange;
use crate::promote::{promote, Promoted, Value};
use base64::engine::general_purpose::STANDARD as BASE64;
use base64::Engine;
use bytes::Bytes;
use http_body_util::Full;
use hyper::Request;
use serde_json::{json, Value as Json};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const MAX_ROWS: usize = 1000;
const MAX_REQUEST_BYTES: usize = 16 << 20;

const DECLARATIONS: Declarations = Declarations {
    adapter: "bbolt",
    signals: &[Signal::Logs, Signal::Spans],
    visible_on_success: true,
    batch_dedup: true,
    // Markers are never removed.
    batch_dedup_window: Some(u32::MAX),
    synced_before_ack: true,
    durability: "configured: bbolt NoSync, NoGrowSync and NoFreelistSync false, reply only after \
                 Update returns nil; not traced, unproven",
    query_time_limit: None,
    write_time_limit: None,
    aggregates: &[],
    deletion: None,
    native_queries: &[
        "POST /write: one batch of one tenant and signal, one transaction",
        "POST /range: by tenant, signal and time",
        "POST /trace: by tenant, signal, trace ID and time",
        "POST /record: by tenant, signal, record ID and time",
    ],
    limits: &[
        "tenant separation is the adapter's and the process's: whoever reaches the socket can \
         name any tenant",
        "one process, one file and one writer at a time serve both signals and every tenant",
        "no call can be cancelled and no execution time limit is enforced",
        "a batch ID sent again with other rows is refused, not silently dropped",
        "identical rows of one tenant and signal collapse, even across batches",
        "batch markers and rows are never removed: no deletion, retention, compaction or space \
         reclaim",
        "a page over 11 MiB of row bytes is refused, whatever its row limit",
        "no aggregates and no attribute search",
    ],
};

pub(crate) fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "logs",
        Signal::Spans => "spans",
    }
}

fn promoted_json(promoted: &Promoted) -> Json {
    let values: Vec<Json> = promoted
        .values
        .iter()
        .map(|(field, value)| match value {
            Value::Text(text) => json!([field.name(), text]),
            Value::Int(number) => json!([field.name(), number]),
        })
        .collect();
    json!({"version": promoted.version, "rejected": promoted.rejected, "values": values})
}

fn promoted_from(signal: Signal, bytes: &[u8]) -> Result<Promoted, StoreError> {
    let corrupt = || StoreError::Corrupt("promoted columns");
    let stored: Json = serde_json::from_slice(bytes).map_err(|_| corrupt())?;
    let number = |key: &str| stored[key].as_u64().ok_or_else(corrupt);
    let mut values = BTreeMap::new();
    for entry in stored["values"].as_array().ok_or_else(corrupt)? {
        let field = fields(signal)
            .iter()
            .find(|f| Some(f.name()) == entry[0].as_str())
            .ok_or_else(corrupt)?;
        let value = match &entry[1] {
            Json::String(text) if !field.is_int() => Value::Text(text.clone()),
            other if field.is_int() => Value::Int(other.as_u64().ok_or_else(corrupt)?),
            _ => return Err(corrupt()),
        };
        values.insert(*field, value);
    }
    Ok(Promoted {
        version: u16::try_from(number("version")?).map_err(|_| corrupt())?,
        rejected: u32::try_from(number("rejected")?).map_err(|_| corrupt())?,
        values,
    })
}

fn wire_row(row: &Row) -> Result<Json, StoreError> {
    let time = row.data.time_ns();
    if time == 0 {
        return Err(StoreError::Invalid("record has no time"));
    }
    let trace = match &row.data {
        Data::Log(log) => &log.record.trace_id,
        Data::Span(span) => &span.span.trace_id,
    };
    let mut wire = json!({
        "id": row.id.as_str(),
        "time_ns": time,
        "promoted": BASE64.encode(promoted_json(&promote(&row.data)).to_string()),
        "payload": BASE64.encode(encode_data(&row.data)),
    });
    // An absent or invalid OTLP trace ID is not indexed.
    if trace.len() == 16 && trace.iter().any(|b| *b != 0) {
        wire["trace"] = BASE64.encode(trace).into();
    }
    Ok(wire)
}

fn stored_row(signal: Signal, row: &Json) -> Result<StoredRow, StoreError> {
    let corrupt = || StoreError::Corrupt("reply row");
    let bytes = |key: &str| {
        row[key]
            .as_str()
            .and_then(|text| BASE64.decode(text).ok())
            .ok_or_else(corrupt)
    };
    Ok(StoredRow {
        id: RecordId::new(row["id"].as_str().ok_or_else(corrupt)?)?,
        time_ns: row["time_ns"].as_u64().ok_or_else(corrupt)?,
        promoted: promoted_from(signal, &bytes("promoted")?)?,
        data: decode_data(signal, &bytes("payload")?)?,
    })
}

pub struct Bbolt {
    socket: PathBuf,
}

impl Bbolt {
    pub fn new(socket: PathBuf) -> Self {
        Bbolt { socket }
    }

    async fn post(&self, path: &str, body: &Json) -> Result<Json, StoreError> {
        let body = body.to_string();
        if body.len() > MAX_REQUEST_BYTES {
            return Err(StoreError::Invalid("request too large"));
        }
        let request = Request::post(path)
            .header("host", "localhost")
            .header("content-type", "application/json")
            .body(Full::new(Bytes::from(body)))
            .map_err(|_| StoreError::Invalid("request"))?;
        let (status, reply) = exchange(&self.socket, request).await?;
        if status != 200 {
            let message = String::from_utf8_lossy(&reply[..reply.len().min(300)]).into_owned();
            return Err(StoreError::Refused { status, message });
        }
        serde_json::from_slice(&reply).map_err(|_| StoreError::Indeterminate("reply".into()))
    }

    /// [`Adapter::write`], also saying whether the store already held the
    /// batch's marker and so wrote nothing.
    pub(crate) async fn write_reporting(
        &self,
        call: Call<'_>,
        batch: &BatchId,
        rows: &[Row],
    ) -> Result<bool, StoreError> {
        if call.time_limit.is_some() {
            return Err(StoreError::Unsupported(Capability::WriteTimeLimit));
        }
        let Some(first) = rows.first() else {
            return Ok(false);
        };
        let signal = first.data.signal();
        if rows.iter().any(|row| row.data.signal() != signal) {
            return Err(StoreError::Invalid("a batch holds one signal"));
        }
        if rows.len() > MAX_ROWS {
            return Err(StoreError::Invalid("batch too large"));
        }
        let rows = rows.iter().map(wire_row).collect::<Result<Vec<_>, _>>()?;
        let body = json!({
            "tenant": call.tenant.as_str(),
            "signal": signal_name(signal),
            "batch": batch.as_str(),
            "rows": rows,
        });
        self.post("/write", &body).await?["replayed"]
            .as_bool()
            .ok_or_else(|| StoreError::Indeterminate("reply".into()))
    }

    async fn read(
        &self,
        call: Call<'_>,
        path: &str,
        signal: Signal,
        window: Window,
        limit: usize,
        key: (&str, Option<String>),
    ) -> Result<Page, StoreError> {
        if call.time_limit.is_some() {
            return Err(StoreError::Unsupported(Capability::QueryTimeLimit));
        }
        if window.start_ns >= window.end_ns {
            return Err(StoreError::Invalid("empty window"));
        }
        if limit == 0 || limit > MAX_ROWS {
            return Err(StoreError::Invalid("limit"));
        }
        let mut body = json!({
            "tenant": call.tenant.as_str(),
            "signal": signal_name(signal),
            "start_ns": window.start_ns,
            "end_ns": window.end_ns,
            "limit": limit,
        });
        if let (name, Some(value)) = key {
            body[name] = value.into();
        }
        let reply = self.post(path, &body).await?;
        let corrupt = || StoreError::Corrupt("reply");
        Ok(Page {
            rows: reply["rows"]
                .as_array()
                .ok_or_else(corrupt)?
                .iter()
                .map(|row| stored_row(signal, row))
                .collect::<Result<_, _>>()?,
            truncated: reply["truncated"].as_bool().ok_or_else(corrupt)?,
        })
    }
}

impl Adapter for Bbolt {
    fn declarations(&self) -> Declarations {
        DECLARATIONS
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        self.write_reporting(call, batch, rows).await.map(drop)
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, "/range", signal, window, limit, ("", None))
            .await
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let key = ("trace", Some(BASE64.encode(trace.0)));
        self.read(call, "/trace", signal, window, limit, key).await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let key = ("id", Some(id.as_str().to_owned()));
        self.read(call, "/record", signal, window, limit, key).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::TenantId;
    use crate::suite::{log_rows, span_rows, Config};
    use p1_bench::record::Corpus;
    use std::time::Duration;

    fn rows() -> (Row, Row) {
        let config = Config {
            namespace: "unit".into(),
            seed: 42,
            time_base_ns: 1_700_000_000_000_000_000,
            settle_wait: Duration::ZERO,
        };
        let mut log = log_rows(&config, Corpus::default(), "a", 1).unwrap();
        let mut span = span_rows(&config, Corpus::default(), "a", 1).unwrap();
        (log.remove(0), span.remove(0))
    }

    #[test]
    fn promoted_columns_survive_the_wire_copy() {
        let (log, span) = rows();
        for row in [log, span] {
            let promoted = promote(&row.data);
            assert!(!promoted.values.is_empty());
            let stored = promoted_json(&promoted).to_string();
            let back = promoted_from(row.data.signal(), stored.as_bytes()).unwrap();
            assert_eq!(back, promoted);
        }
    }

    #[tokio::test]
    async fn what_cannot_be_sent_is_refused_before_sending() {
        // No process listens: anything that is sent answers Unavailable.
        let adapter = Bbolt::new("/nonexistent/socket".into());
        let tenant = TenantId::new("a").unwrap();
        let batch = BatchId::new("b").unwrap();
        let (log, span) = rows();
        let window = Window {
            start_ns: 1,
            end_ns: 2,
        };
        let write = |rows: Vec<Row>| {
            let (adapter, tenant, batch) = (&adapter, &tenant, &batch);
            async move { adapter.write(Call::new(tenant), batch, &rows).await }
        };
        assert!(matches!(
            write(vec![log.clone(), span]).await,
            Err(StoreError::Invalid(_))
        ));
        assert!(matches!(
            write(vec![log.clone()]).await,
            Err(StoreError::Unavailable(_))
        ));
        let limited = Call::within(&tenant, Duration::from_secs(1));
        assert_eq!(
            adapter.write(limited, &batch, &[log]).await,
            Err(StoreError::Unsupported(Capability::WriteTimeLimit))
        );
        assert_eq!(
            adapter
                .time_range(limited, Signal::Logs, window, 1)
                .await
                .unwrap_err(),
            StoreError::Unsupported(Capability::QueryTimeLimit)
        );
        for limit in [0, MAX_ROWS + 1] {
            let got = adapter
                .time_range(Call::new(&tenant), Signal::Logs, window, limit)
                .await;
            assert!(matches!(got, Err(StoreError::Invalid(_))), "{limit}");
        }
    }
}
