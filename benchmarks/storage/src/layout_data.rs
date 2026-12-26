//! The data of the TEST-064 layout experiment, and the answers its queries must
//! give. Every record is a pure function of the seed and its index, so the rows
//! the loader writes and the answers expected of them cannot drift apart.
//!
//! Records come in traces of [`TRACE_SIZE`], for logs as for spans, over
//! [`DAYS`] days. A trace belongs to one of four tenants (75, 15, 7 and 3 per
//! cent of traces) and draws four services for its pairs of records from twenty,
//! of which the first takes 30 per cent. Index order is time order.

use crate::contract::{Data, LogData, RecordId, Row, Signal, SpanData};
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as Any, AnyValue, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::resource::v1::Resource;
use opentelemetry_proto::tonic::trace::v1::{span::Event, Span, Status};
use std::collections::BTreeMap;

pub const TRACE_SIZE: u64 = 8;
pub const DAYS: u64 = 7;
pub const TENANTS: usize = 4;
pub const SERVICES: usize = 20;
const OPERATIONS: u64 = 10;
/// Traces in a row that share a run ID, within one tenant.
const RUN_TRACES: u64 = 64;
const ERROR_PER_CENT: u64 = 3;
/// One word of each log body is one of this many.
const NEEDLES: u64 = 1000;

pub const HOUR_NS: u64 = 3_600_000_000_000;
pub const DAY_NS: u64 = 24 * HOUR_NS;
/// 2026-12-01T00:00:00Z. Fixed, so that a seed gives the same data every time.
pub const START_NS: u64 = 20_788 * DAY_NS;
pub const END_NS: u64 = START_NS + DAYS * DAY_NS;
pub const BUCKET_NS: u64 = 300_000_000_000;
/// The rows a "newest" query asks for.
pub const NEWEST: usize = 100;
/// More than any run has.
pub const RUN_LIMIT: usize = 1000;
pub const PER_MILLE: u64 = 950;

/// SplitMix64 over the seed and two numbers.
fn hash(seed: u64, a: u64, b: u64) -> u64 {
    let mut x = seed
        .wrapping_add(a.wrapping_mul(0x9e37_79b9_7f4a_7c15))
        .wrapping_add(b.wrapping_mul(0xd1b5_4a32_d192_ed03));
    for _ in 0..2 {
        x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
    }
    x
}

/// Streams of [`hash`], so that no two choices share their randomness.
const TENANT: u64 = 1;
const SERVICE: u64 = 2;
const RECORD: u64 = 3;
const TRACE_ID: u64 = 4;
const SPAN_ID: u64 = 5;
const TEXT: u64 = 6;
const ABSENT: u64 = 7;
const QUERY: u64 = 8;

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Shape {
    pub seed: u64,
    /// A whole number of traces.
    pub rows: u64,
}

/// What the answers depend on, of one record.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Record {
    pub time_ns: u64,
    pub trace: u64,
    pub duration_ns: u64,
    pub needle: u16,
    pub tenant: u8,
    pub service: u8,
    pub operation: u8,
    pub error: bool,
}

impl Shape {
    pub fn traces(self) -> u64 {
        self.rows / TRACE_SIZE
    }

    /// Time between the starts of two traces.
    fn spacing(self) -> u64 {
        DAYS * DAY_NS / self.traces()
    }

    pub fn tenant_of(self, trace: u64) -> u8 {
        match hash(self.seed, TENANT, trace) % 100 {
            0..75 => 0,
            75..90 => 1,
            90..97 => 2,
            _ => 3,
        }
    }

    pub fn record(self, index: u64) -> Record {
        let (trace, place) = (index / TRACE_SIZE, index % TRACE_SIZE);
        let pick = hash(self.seed, SERVICE, trace * 4 + place / 2) % 1000;
        let service = if pick < 300 {
            0
        } else {
            1 + (pick - 300) * (SERVICES as u64 - 1) / 700
        };
        let own = hash(self.seed, RECORD, index);
        let spacing = self.spacing();
        Record {
            // Places are a tenth of the spacing apart and jitter is half that.
            time_ns: START_NS
                + trace * spacing
                + place * (spacing / 10)
                + (own >> 40) % (spacing / 20),
            trace,
            duration_ns: (100_000 << (own % 14)) + (own >> 8) % 100_000,
            needle: ((own >> 16) % NEEDLES) as u16,
            tenant: self.tenant_of(trace),
            service: service as u8,
            operation: ((own >> 32) % OPERATIONS) as u8,
            error: (own >> 24) % 100 < ERROR_PER_CENT,
        }
    }

    pub fn trace_id(self, trace: u64) -> [u8; 16] {
        let mut id = [0; 16];
        id[..8].copy_from_slice(&hash(self.seed, TRACE_ID, trace).to_be_bytes());
        id[8..].copy_from_slice(&hash(self.seed, TRACE_ID, !trace).to_be_bytes());
        id
    }

    /// The row the loader writes for `index`.
    pub fn row(self, signal: Signal, index: u64) -> Row {
        let record = self.record(index);
        let run = run_id(record.tenant, record.trace / RUN_TRACES);
        let mut bits = hash(self.seed, TEXT, index);
        let mut next = move || {
            bits = hash(bits, TEXT, 0);
            bits
        };
        let service = service_name(record.service);
        let resource = Resource {
            attributes: vec![
                text("service.name", &service),
                text("deployment.environment.name", "prod"),
                text("service.version", "1.4.2"),
                text("deployment.id", &format!("d-{:02}", record.service)),
                text("host.name", &format!("host-{}", next() % 40)),
            ],
            ..Default::default()
        };
        let mut attributes = vec![
            text("observer.run.id", &run),
            text("session.id", &format!("session-{run}")),
            text("gen_ai.request.model", MODELS[(next() % 4) as usize]),
            text("gen_ai.tool.name", TOOLS[(next() % 8) as usize]),
            text("client.address", &format!("{:016x}", next())),
            attribute(
                "observer.attempt",
                Any::IntValue(i64::from(next() as u8 % 3)),
            ),
        ];
        if record.error {
            attributes.push(text("error.type", "upstream_timeout"));
        }
        let scope = InstrumentationScope {
            name: "layout-experiment".into(),
            ..Default::default()
        };
        let trace_id = self.trace_id(record.trace).to_vec();
        let span_id = hash(self.seed, SPAN_ID, index).to_be_bytes().to_vec();
        let data = match signal {
            Signal::Logs => {
                let mut body = format!("zq{:04}", record.needle);
                for _ in 0..14 {
                    body.push(' ');
                    body.push_str(WORDS[(next() % 32) as usize]);
                }
                body.push_str(&format!(
                    " request={:016x} code={}",
                    next(),
                    200 + next() % 300
                ));
                let (number, severity) = if record.error {
                    (17, "ERROR")
                } else if next() % 10 == 0 {
                    (13, "WARN")
                } else {
                    (9, "INFO")
                };
                Data::Log(Box::new(LogData {
                    resource: Some(resource),
                    scope: Some(scope),
                    resource_schema_url: String::new(),
                    scope_schema_url: String::new(),
                    record: LogRecord {
                        time_unix_nano: record.time_ns,
                        observed_time_unix_nano: record.time_ns + 1,
                        severity_number: number,
                        severity_text: severity.into(),
                        body: Some(AnyValue {
                            value: Some(Any::StringValue(body)),
                        }),
                        attributes,
                        trace_id,
                        span_id,
                        ..Default::default()
                    },
                }))
            }
            Signal::Spans => {
                let events = if record.error {
                    vec![Event {
                        time_unix_nano: record.time_ns + 1,
                        name: "exception".into(),
                        attributes: vec![text("exception.type", "upstream_timeout")],
                        dropped_attributes_count: 0,
                    }]
                } else {
                    Vec::new()
                };
                Data::Span(Box::new(SpanData {
                    resource: Some(resource),
                    scope: Some(scope),
                    resource_schema_url: String::new(),
                    scope_schema_url: String::new(),
                    span: Span {
                        trace_id,
                        span_id,
                        name: operation_name(record.service, record.operation),
                        kind: 2,
                        start_time_unix_nano: record.time_ns,
                        end_time_unix_nano: record.time_ns + record.duration_ns,
                        attributes,
                        events,
                        status: Some(Status {
                            code: if record.error { 2 } else { 1 },
                            message: String::new(),
                        }),
                        ..Default::default()
                    },
                }))
            }
        };
        Row {
            id: record_id(index),
            data,
        }
    }
}

const MODELS: [&str; 4] = ["model-small", "model-medium", "model-large", "model-code"];
const TOOLS: [&str; 8] = [
    "search", "fetch", "query", "write", "plan", "rank", "notify", "parse",
];
const WORDS: [&str; 32] = [
    "request",
    "response",
    "upstream",
    "retry",
    "timeout",
    "cache",
    "miss",
    "hit",
    "queue",
    "worker",
    "agent",
    "tool",
    "call",
    "failed",
    "succeeded",
    "started",
    "finished",
    "payload",
    "token",
    "limit",
    "budget",
    "index",
    "shard",
    "replica",
    "commit",
    "rollback",
    "session",
    "context",
    "model",
    "score",
    "batch",
    "flush",
];

fn attribute(key: &str, value: Any) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

fn text(key: &str, value: &str) -> KeyValue {
    attribute(key, Any::StringValue(value.into()))
}

pub fn record_id(index: u64) -> RecordId {
    RecordId::new(format!("r{index}")).expect("a record ID")
}

pub fn tenant_name(tenant: u8) -> String {
    format!("t{tenant}")
}

pub fn service_name(service: u8) -> String {
    format!("svc-{service:02}")
}

pub fn operation_name(service: u8, operation: u8) -> String {
    format!("svc-{service:02}.op-{operation}")
}

fn run_id(tenant: u8, block: u64) -> String {
    format!("run-{tenant}-{block}")
}

pub fn needle(number: u16) -> String {
    format!("zq{number:04}")
}

/// The query classes, in the order of the brief.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Class {
    /// One service, 6 hours, newest 100.
    Newest,
    /// One service, 24 hours, errors in 5-minute buckets.
    ErrorBuckets,
    TracePresent,
    TraceAbsent,
    /// Another tenant's trace: must return nothing.
    TraceOtherTenant,
    /// All services, 1 hour, newest 100 errors.
    Errors,
    /// Every record of a run, over the 7 days.
    Run,
    /// Spans: p95 duration by operation over 1 hour, all services. Logs: newest
    /// 100 whose body holds a word, over 1 hour.
    Last,
}

impl Class {
    pub const ALL: [Class; 8] = [
        Class::Newest,
        Class::ErrorBuckets,
        Class::TracePresent,
        Class::TraceAbsent,
        Class::TraceOtherTenant,
        Class::Errors,
        Class::Run,
        Class::Last,
    ];
    pub const TRACES: [Class; 3] = [
        Class::TracePresent,
        Class::TraceAbsent,
        Class::TraceOtherTenant,
    ];

    pub fn name(self, signal: Signal) -> &'static str {
        match self {
            Class::Newest => "1_service_6h_newest",
            Class::ErrorBuckets => "2_service_24h_error_buckets",
            Class::TracePresent => "3_trace_present",
            Class::TraceAbsent => "4_trace_absent",
            Class::TraceOtherTenant => "5_trace_other_tenant",
            Class::Errors => "6_all_services_1h_errors",
            Class::Run => "7_run_7d",
            Class::Last if signal == Signal::Spans => "8_p95_by_operation_1h",
            Class::Last => "8_body_substring_1h",
        }
    }
}

/// One query's parameters; a class uses some of them.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Query {
    pub class: Class,
    pub tenant: u8,
    pub service: u8,
    pub start_ns: u64,
    pub end_ns: u64,
    pub trace: [u8; 16],
    /// The block of [`RUN_TRACES`] traces.
    pub run: u64,
    pub needle: u16,
}

impl Query {
    pub fn run_id(&self) -> String {
        run_id(self.tenant, self.run)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum Answer {
    /// Record IDs in the order the query returns them.
    Rows(Vec<String>),
    /// Bucket start and count, ascending.
    Buckets(Vec<(u64, u64)>),
    /// Operation and its p95 duration, by operation.
    Quantiles(Vec<(String, u64)>),
}

impl Answer {
    pub fn len(&self) -> usize {
        match self {
            Answer::Rows(rows) => rows.len(),
            Answer::Buckets(buckets) => buckets.len(),
            Answer::Quantiles(quantiles) => quantiles.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Every record's facts, with the lists the expected answers are read from.
pub struct Model {
    pub shape: Shape,
    records: Vec<Record>,
    /// Record indexes of each tenant and service, and of each tenant, in time
    /// order.
    services: Vec<Vec<u32>>,
    tenants: Vec<Vec<u32>>,
}

impl Model {
    pub fn new(shape: Shape) -> Self {
        assert!(shape.rows.is_multiple_of(TRACE_SIZE) && shape.rows <= u64::from(u32::MAX));
        let mut records = Vec::with_capacity(shape.rows as usize);
        let mut services = vec![Vec::new(); TENANTS * SERVICES];
        let mut tenants = vec![Vec::new(); TENANTS];
        for index in 0..shape.rows {
            let record = shape.record(index);
            let tenant = usize::from(record.tenant);
            services[tenant * SERVICES + usize::from(record.service)].push(index as u32);
            tenants[tenant].push(index as u32);
            records.push(record);
        }
        Model {
            shape,
            records,
            services,
            tenants,
        }
    }

    /// The `n`th query of a class. Tenant and service come from a record drawn
    /// at random, so each is asked for as often as it holds records.
    pub fn query(&self, class: Class, n: u64) -> Query {
        let seed = self.shape.seed;
        let draw = |stream: u64| hash(seed, QUERY + 16 * class as u64, n * 8 + stream);
        let record = self.records[(draw(0) % self.shape.rows) as usize];
        let width = match class {
            Class::Newest => 6 * HOUR_NS,
            Class::ErrorBuckets => 24 * HOUR_NS,
            Class::Errors | Class::Last => HOUR_NS,
            _ => DAYS * DAY_NS,
        };
        let start_ns = START_NS + draw(1) % (DAYS * DAY_NS - width + 1);
        let mut query = Query {
            class,
            tenant: record.tenant,
            service: record.service,
            start_ns,
            end_ns: start_ns + width,
            trace: self.shape.trace_id(record.trace),
            run: record.trace / RUN_TRACES,
            needle: (draw(2) % NEEDLES) as u16,
        };
        match class {
            Class::TraceAbsent => {
                query.trace[..8].copy_from_slice(&hash(seed, ABSENT, n).to_be_bytes());
                query.trace[8..].copy_from_slice(&hash(seed, ABSENT, !n).to_be_bytes());
            }
            Class::TraceOtherTenant => {
                query.tenant = (record.tenant + 1 + (draw(3) % 3) as u8) % TENANTS as u8;
            }
            _ => {}
        }
        query
    }

    /// The part of a time-ordered list inside the query's window.
    fn window<'a>(&self, list: &'a [u32], query: &Query) -> &'a [u32] {
        let time = |index: &u32| self.records[*index as usize].time_ns;
        let from = list.partition_point(|i| time(i) < query.start_ns);
        let to = list.partition_point(|i| time(i) < query.end_ns);
        &list[from..to]
    }

    /// The newest [`NEWEST`] of `list` that pass, newest first.
    fn newest(&self, list: &[u32], passes: impl Fn(&Record) -> bool) -> Answer {
        let found = list
            .iter()
            .rev()
            .filter(|i| passes(&self.records[**i as usize]))
            .take(NEWEST)
            .map(|i| format!("r{i}"));
        Answer::Rows(found.collect())
    }

    /// The records of the traces in `traces` that belong to `tenant`.
    fn of_traces(&self, tenant: u8, traces: std::ops::Range<u64>) -> Answer {
        let found = traces
            .filter(|t| *t < self.shape.traces() && self.shape.tenant_of(*t) == tenant)
            .flat_map(|t| t * TRACE_SIZE..(t + 1) * TRACE_SIZE)
            .map(|i| format!("r{i}"));
        Answer::Rows(found.take(RUN_LIMIT).collect())
    }

    pub fn expected(&self, signal: Signal, query: &Query) -> Answer {
        let tenant = usize::from(query.tenant);
        let service = || {
            let list = &self.services[tenant * SERVICES + usize::from(query.service)];
            self.window(list, query)
        };
        let all = || self.window(&self.tenants[tenant], query);
        match query.class {
            Class::Newest => self.newest(service(), |_| true),
            Class::ErrorBuckets => {
                let mut buckets = BTreeMap::new();
                for index in service() {
                    let record = &self.records[*index as usize];
                    if record.error {
                        let bucket = record.time_ns / BUCKET_NS * BUCKET_NS;
                        *buckets.entry(bucket).or_insert(0) += 1;
                    }
                }
                Answer::Buckets(buckets.into_iter().collect())
            }
            Class::TracePresent | Class::TraceAbsent | Class::TraceOtherTenant => {
                // Only the query knows which trace; find it by its records.
                let found = self.tenants[tenant]
                    .iter()
                    .step_by(TRACE_SIZE as usize)
                    .map(|i| u64::from(*i) / TRACE_SIZE);
                let mut found = found.filter(|t| self.shape.trace_id(*t) == query.trace);
                match found.next() {
                    Some(trace) => self.of_traces(query.tenant, trace..trace + 1),
                    None => Answer::Rows(Vec::new()),
                }
            }
            Class::Errors => self.newest(all(), |r| r.error),
            Class::Run => {
                let first = query.run * RUN_TRACES;
                self.of_traces(query.tenant, first..first + RUN_TRACES)
            }
            Class::Last if signal == Signal::Logs => {
                self.newest(all(), |r| r.needle == query.needle)
            }
            Class::Last => {
                let mut durations: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                for index in all() {
                    let record = &self.records[*index as usize];
                    let name = operation_name(record.service, record.operation);
                    durations.entry(name).or_default().push(record.duration_ns);
                }
                let p95 = durations.into_iter().map(|(name, mut values)| {
                    values.sort_unstable();
                    let rank = (PER_MILLE as usize * values.len()).div_ceil(1000).max(1);
                    (name, values[rank - 1])
                });
                Answer::Quantiles(p95.collect())
            }
        }
    }

    /// The expected answers of queries `0..count` of a class.
    pub fn answers(&self, signal: Signal, class: Class, count: u64) -> Vec<(Query, Answer)> {
        let queries: Vec<Query> = (0..count).map(|n| self.query(class, n)).collect();
        if !Class::TRACES.contains(&class) {
            return queries
                .into_iter()
                .map(|q| (q, self.expected(signal, &q)))
                .collect();
        }
        // One pass over the traces instead of one per query.
        let mut wanted: BTreeMap<[u8; 16], Option<u64>> =
            queries.iter().map(|q| (q.trace, None)).collect();
        for trace in 0..self.shape.traces() {
            if let Some(found) = wanted.get_mut(&self.shape.trace_id(trace)) {
                *found = Some(trace);
            }
        }
        queries
            .into_iter()
            .map(|q| {
                let answer = match wanted[&q.trace] {
                    Some(trace) => self.of_traces(q.tenant, trace..trace + 1),
                    None => Answer::Rows(Vec::new()),
                };
                (q, answer)
            })
            .collect()
    }

    /// Records per tenant.
    pub fn tenant_rows(&self) -> Vec<u64> {
        self.tenants.iter().map(|t| t.len() as u64).collect()
    }

    /// The share of rows of the first service, and the mean count of distinct
    /// services in a trace.
    pub fn service_shape(&self) -> (f64, f64) {
        let first = self.records.iter().filter(|r| r.service == 0).count();
        let distinct: u64 = self
            .records
            .chunks(TRACE_SIZE as usize)
            .map(|trace| {
                let seen = trace.iter().fold(0u32, |mask, r| mask | 1 << r.service);
                u64::from(seen.count_ones())
            })
            .sum();
        (
            first as f64 / self.records.len() as f64,
            distinct as f64 / self.shape.traces() as f64,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::promote::{promote, Field, Value};

    const SHAPE: Shape = Shape {
        seed: 42,
        rows: 80_000,
    };

    #[test]
    fn the_data_has_the_declared_shape() {
        let model = Model::new(SHAPE);
        let tenants = model.tenant_rows();
        for (rows, share) in tenants.iter().zip([0.75, 0.15, 0.07, 0.03]) {
            let got = *rows as f64 / SHAPE.rows as f64;
            assert!((got - share).abs() < 0.01, "{got} not {share}");
        }
        let (first, distinct) = model.service_shape();
        assert!((first - 0.30).abs() < 0.01, "{first}");
        assert!((3.0..4.0).contains(&distinct), "{distinct}");
        let records = &model.records;
        assert!(records.windows(2).all(|w| w[0].time_ns < w[1].time_ns));
        assert!(records[0].time_ns >= START_NS && records.last().unwrap().time_ns < END_NS);
    }

    /// What a query would compute from the written rows alone.
    #[test]
    fn expected_answers_match_the_rows_themselves() {
        let shape = Shape {
            seed: 7,
            rows: 8_000,
        };
        let model = Model::new(shape);
        for signal in [Signal::Logs, Signal::Spans] {
            let rows: Vec<Row> = (0..shape.rows).map(|i| shape.row(signal, i)).collect();
            let columns: Vec<_> = rows.iter().map(|r| promote(&r.data)).collect();
            let text = |i: usize, field| match columns[i].values.get(&field) {
                Some(Value::Text(text)) => text.as_str(),
                _ => "",
            };
            let number = |i: usize, field| match columns[i].values.get(&field) {
                Some(Value::Int(n)) => *n,
                _ => 0,
            };
            let is_error = |i: usize| match signal {
                Signal::Logs => number(i, Field::Severity) >= 17,
                Signal::Spans => number(i, Field::Status) == 2,
            };
            let body = |i: usize| match &rows[i].data {
                Data::Log(log) => match log.record.body.as_ref().and_then(|b| b.value.as_ref()) {
                    Some(Any::StringValue(s)) => s.clone(),
                    _ => String::new(),
                },
                Data::Span(_) => String::new(),
            };
            for class in Class::ALL {
                let mut nonempty = 0;
                for (query, expected) in model.answers(signal, class, 40) {
                    assert_eq!(expected, model.expected(signal, &query), "{class:?}");
                    let tenant = tenant_name(query.tenant);
                    let inside: Vec<usize> = (0..rows.len())
                        .filter(|i| {
                            let time = rows[*i].data.time_ns();
                            (query.start_ns..query.end_ns).contains(&time)
                                && tenant_name(model.records[*i].tenant) == tenant
                        })
                        .collect();
                    let newest = |passes: &dyn Fn(usize) -> bool| {
                        let found = inside.iter().rev().filter(|i| passes(**i)).take(NEWEST);
                        Answer::Rows(found.map(|i| rows[*i].id.as_str().to_owned()).collect())
                    };
                    let ascending = |passes: &dyn Fn(usize) -> bool| {
                        let found = inside.iter().filter(|i| passes(**i));
                        Answer::Rows(found.map(|i| rows[*i].id.as_str().to_owned()).collect())
                    };
                    let service = service_name(query.service);
                    let hex: String = query.trace.iter().map(|b| format!("{b:02x}")).collect();
                    let got = match class {
                        Class::Newest => newest(&|i| text(i, Field::Service) == service),
                        Class::ErrorBuckets => {
                            let mut buckets = BTreeMap::new();
                            for &i in &inside {
                                if text(i, Field::Service) == service && is_error(i) {
                                    let time = rows[i].data.time_ns();
                                    *buckets.entry(time / BUCKET_NS * BUCKET_NS).or_insert(0) += 1;
                                }
                            }
                            Answer::Buckets(buckets.into_iter().collect())
                        }
                        Class::TracePresent | Class::TraceAbsent | Class::TraceOtherTenant => {
                            ascending(&|i| text(i, Field::TraceId) == hex)
                        }
                        Class::Errors => newest(&is_error),
                        Class::Run => ascending(&|i| text(i, Field::RunId) == query.run_id()),
                        Class::Last if signal == Signal::Logs => {
                            newest(&|i| body(i).contains(&needle(query.needle)))
                        }
                        Class::Last => {
                            let mut groups: BTreeMap<String, Vec<u64>> = BTreeMap::new();
                            for &i in &inside {
                                groups
                                    .entry(text(i, Field::Operation).to_owned())
                                    .or_default()
                                    .push(number(i, Field::Duration));
                            }
                            let p95 = groups.into_iter().map(|(name, mut v)| {
                                v.sort_unstable();
                                let at = (v.len() * 95).div_ceil(100) - 1;
                                (name, v[at])
                            });
                            Answer::Quantiles(p95.collect())
                        }
                    };
                    assert_eq!(got, expected, "{signal:?} {class:?} {query:?}");
                    nonempty += usize::from(!expected.is_empty());
                }
                // Each class that can return rows did, and the other two never.
                let none = matches!(class, Class::TraceAbsent | Class::TraceOtherTenant);
                assert_eq!(nonempty == 0, none, "{signal:?} {class:?}: {nonempty}");
            }
        }
    }
}
