//! The storage adapter contract (spec 28.4). Callers get fixed, parameterised
//! operations only; no operation accepts a native query. Each adapter declares
//! what it supports, and a call it does not support returns
//! [`StoreError::Unsupported`].

use crate::promote::{Field, Promoted, Value};
use opentelemetry_proto::tonic::common::v1::InstrumentationScope;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::Span;
use serde::Serialize;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Signal {
    Logs,
    Spans,
}

/// A name made only of characters that cannot change the meaning of a header or
/// a native query.
fn plain_name(value: &str, max: usize) -> bool {
    !value.is_empty()
        && value.len() <= max
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The authenticated tenant. It comes from the caller's trusted context, never
/// from the telemetry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TenantId(String);

impl TenantId {
    pub fn new(value: impl Into<String>) -> Result<Self, StoreError> {
        let value = value.into();
        if !plain_name(&value, 64) {
            return Err(StoreError::Invalid("tenant ID"));
        }
        Ok(TenantId(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

macro_rules! plain_id {
    ($(#[$doc:meta])* $name:ident, $what:literal) => {
        $(#[$doc])*
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
        pub struct $name(String);

        impl $name {
            pub fn new(value: impl Into<String>) -> Result<Self, StoreError> {
                let value = value.into();
                if !plain_name(&value, 128) {
                    return Err(StoreError::Invalid($what));
                }
                Ok($name(value))
            }

            pub fn as_str(&self) -> &str {
                &self.0
            }
        }
    };
}

plain_id!(
    /// Assigned before the record is stored and reused on replay (spec 27.7).
    RecordId,
    "record ID"
);
plain_id!(
    /// Names one batch of one tenant. A replay of the batch carries the same ID.
    BatchId,
    "batch ID"
);
plain_id!(
    /// Names one try at a call, so that it can be found in the store.
    AttemptId,
    "attempt ID"
);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TraceId(pub [u8; 16]);

/// Event time, `start_ns` included and `end_ns` excluded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    pub start_ns: u64,
    pub end_ns: u64,
}

/// One typed log record with its request context. Absent resource and scope stay
/// absent.
#[derive(Clone, Debug, PartialEq)]
pub struct LogData {
    pub resource: Option<Resource>,
    pub scope: Option<InstrumentationScope>,
    pub resource_schema_url: String,
    pub scope_schema_url: String,
    pub record: LogRecord,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpanData {
    pub resource: Option<Resource>,
    pub scope: Option<InstrumentationScope>,
    pub resource_schema_url: String,
    pub scope_schema_url: String,
    pub span: Span,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Data {
    Log(Box<LogData>),
    Span(Box<SpanData>),
}

impl Data {
    pub fn signal(&self) -> Signal {
        match self {
            Data::Log(_) => Signal::Logs,
            Data::Span(_) => Signal::Spans,
        }
    }

    /// A log's event time, or its observed time when it has none; a span's
    /// start. Zero means the record carries no time.
    pub fn time_ns(&self) -> u64 {
        match self {
            Data::Log(log) if log.record.time_unix_nano != 0 => log.record.time_unix_nano,
            Data::Log(log) => log.record.observed_time_unix_nano,
            Data::Span(span) => span.span.start_time_unix_nano,
        }
    }
}

/// A record to store.
#[derive(Clone, Debug, PartialEq)]
pub struct Row {
    pub id: RecordId,
    pub data: Data,
}

/// A row as the store returned it: `promoted` is what the store's columns hold,
/// `data` is decoded from the adapter's one lossless copy.
#[derive(Clone, Debug, PartialEq)]
pub struct StoredRow {
    pub id: RecordId,
    pub time_ns: u64,
    pub promoted: Promoted,
    pub data: Data,
}

/// Rows ordered by event time, then record ID. A store may return the same
/// record more than once; collapse by ID before counting.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Page {
    pub rows: Vec<StoredRow>,
    /// More rows matched than `limit`, which bounds rows as the store returns
    /// them, repeats included.
    pub truncated: bool,
}

/// Who is calling, and for how long the store may work.
#[derive(Clone, Copy, Debug)]
pub struct Call<'a> {
    pub tenant: &'a TenantId,
    /// An execution limit the store itself enforces. An adapter that cannot
    /// enforce one for this operation refuses the call.
    pub time_limit: Option<Duration>,
    /// An adapter whose store can name a running call uses this as the name.
    pub attempt: Option<&'a AttemptId>,
}

impl<'a> Call<'a> {
    pub fn new(tenant: &'a TenantId) -> Self {
        Call {
            tenant,
            time_limit: None,
            attempt: None,
        }
    }

    pub fn within(tenant: &'a TenantId, limit: Duration) -> Self {
        Call {
            tenant,
            time_limit: Some(limit),
            attempt: None,
        }
    }

    pub fn named(self, attempt: &'a AttemptId) -> Self {
        Call {
            attempt: Some(attempt),
            ..self
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Aggregate {
    Count,
    TimeBuckets,
    Quantiles,
}

impl Aggregate {
    pub const ALL: [Aggregate; 3] = [
        Aggregate::Count,
        Aggregate::TimeBuckets,
        Aggregate::Quantiles,
    ];
}

/// An aggregate over the logical records of one tenant and signal in a window:
/// repeats of a record are counted once, and conflicting versions of one record
/// ID each count (spec 27.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AggregateQuery<'a> {
    /// Records per value of a promoted field of the signal.
    Count { group_by: Field },
    /// Records per bucket of `width_ns`, buckets starting at multiples of it.
    TimeBuckets { width_ns: u64 },
    /// Nearest-rank quantiles of a numeric promoted field over the records that
    /// carry it: the smallest value with at least that many thousandths of the
    /// values at or below it.
    Quantiles { field: Field, per_mille: &'a [u16] },
}

impl AggregateQuery<'_> {
    pub fn kind(&self) -> Aggregate {
        match self {
            AggregateQuery::Count { .. } => Aggregate::Count,
            AggregateQuery::TimeBuckets { .. } => Aggregate::TimeBuckets,
            AggregateQuery::Quantiles { .. } => Aggregate::Quantiles,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AggregateResult {
    /// Ascending; `None` holds records without the field.
    Count(Vec<(Option<Value>, u64)>),
    /// Bucket start and count, ascending; empty buckets are left out.
    TimeBuckets(Vec<(u64, u64)>),
    /// One value per level asked for; `None` when no record carries the field.
    Quantiles(Option<Vec<u64>>),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Capability {
    Signal(Signal),
    QueryTimeLimit,
    WriteTimeLimit,
    Aggregate(Aggregate),
    Deletion,
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Declarations {
    pub adapter: &'static str,
    pub signals: &'static [Signal],
    /// A successful write is visible to the next query.
    pub visible_on_success: bool,
    /// Writing the same batch again adds no row to a query's result, whether
    /// the store drops the replay or reads collapse it. Says nothing about rows
    /// within one batch, or about copies the store keeps.
    pub batch_dedup: bool,
    /// How many later batches the store remembers a batch ID through. `None`:
    /// the store does not deduplicate by batch ID.
    pub batch_dedup_window: Option<u32>,
    /// The store syncs a write to disk before acknowledging it. The suite cannot
    /// prove this and reports a `true` as unverified.
    pub synced_before_ack: bool,
    /// What the store is configured to do about syncing, behind the flag above.
    pub durability: &'static str,
    /// The longest a query may run in the store. `None`: no enforced limit.
    pub query_time_limit: Option<Duration>,
    /// The same for a write.
    pub write_time_limit: Option<Duration>,
    pub aggregates: &'static [Aggregate],
    /// `None`: nothing can be deleted through this adapter.
    pub deletion: Option<&'static str>,
    /// Every native query shape the adapter may send (S09).
    pub native_queries: &'static [&'static str],
    /// What a caller must not assume.
    pub limits: &'static [&'static str],
}

#[derive(Clone, Debug, PartialEq)]
pub enum StoreError {
    Unsupported(Capability),
    /// Refused before anything was sent.
    Invalid(&'static str),
    /// Nothing was sent.
    Unavailable(String),
    /// The store replied and refused. Part of a written batch may be stored.
    Refused {
        status: u16,
        message: String,
    },
    /// The store's own execution limit ended the call.
    TimedOut,
    /// Sent, with no usable reply. A write may have committed.
    Indeterminate(String),
    /// A stored row does not decode to what the adapter writes.
    Corrupt(&'static str),
}

impl std::fmt::Display for StoreError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for StoreError {}

#[allow(async_fn_in_trait)] // One suite drives these on one task.
pub trait Adapter {
    fn declarations(&self) -> Declarations;

    /// `Ok` means the store acknowledged every row. Rows that share an ID and
    /// differ are all kept (spec 27.7). A batch holds one signal. A batch ID
    /// stands for its rows: a store that deduplicates by it drops other rows
    /// sent under an ID it remembers. After `TimedOut` or `Indeterminate` the
    /// batch may be stored; write it again under the same ID, and `Ok` then
    /// means its rows are stored, however the first try ended.
    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError>;

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError>;

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError>;

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError>;

    async fn aggregate(
        &self,
        _call: Call<'_>,
        _signal: Signal,
        query: AggregateQuery<'_>,
        _window: Window,
    ) -> Result<AggregateResult, StoreError> {
        Err(StoreError::Unsupported(Capability::Aggregate(query.kind())))
    }

    /// Delete every version of each record ID in the tenant. `Ok` means the
    /// store applied it; unknown IDs are not an error. After an error some or
    /// all of them may be deleted, or may yet be; ask again.
    async fn delete(
        &self,
        _call: Call<'_>,
        _signal: Signal,
        _ids: &[RecordId],
    ) -> Result<(), StoreError> {
        Err(StoreError::Unsupported(Capability::Deletion))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_that_could_change_a_header_or_a_query_are_refused() {
        // `a|b` would read two tenants where Loki allows multi-tenant queries.
        for bad in ["", "a|b", "a b", "a\r\nX: y", "a\"", "a\\", "é"] {
            assert!(TenantId::new(bad).is_err(), "{bad:?}");
            assert!(RecordId::new(bad).is_err(), "{bad:?}");
        }
        assert!(TenantId::new("x".repeat(65)).is_err());
        assert!(RecordId::new("x".repeat(129)).is_err());
        assert!(TenantId::new("team_A-1").is_ok());
    }
}
