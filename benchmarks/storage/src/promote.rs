//! Promoted fields, version 1 (spec 28.1): the short list copied out of a record
//! into typed columns. Tenant, record ID and timestamps are structural and not
//! on the list. A field that is absent is not stored at all, so it can never be
//! read back as zero or empty. A value of the wrong type or over
//! [`MAX_VALUE_BYTES`] is not promoted; its bit in `rejected` is set and the
//! record keeps it in full.

use crate::contract::Data;
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, KeyValue};
use std::collections::BTreeMap;

pub const VERSION: u16 = 1;
pub const MAX_FIELDS: usize = 16;
pub const MAX_VALUE_BYTES: usize = 256;

/// The discriminant is the field's bit in the presence and rejected masks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Field {
    Service,
    Environment,
    Version,
    Deployment,
    Severity,
    TraceId,
    SpanId,
    RunId,
    SessionId,
    Model,
    Tool,
    ErrorType,
    Status,
    Operation,
    Duration,
}

impl Field {
    pub fn name(self) -> &'static str {
        match self {
            Field::Service => "service",
            Field::Environment => "environment",
            Field::Version => "version",
            Field::Deployment => "deployment",
            Field::Severity => "severity",
            Field::TraceId => "trace_id",
            Field::SpanId => "span_id",
            Field::RunId => "run_id",
            Field::SessionId => "session_id",
            Field::Model => "model",
            Field::Tool => "tool",
            Field::ErrorType => "error_type",
            Field::Status => "status",
            Field::Operation => "operation",
            Field::Duration => "duration",
        }
    }

    pub fn bit(self) -> u32 {
        1 << self as u32
    }

    /// Whether the column holds a number.
    pub fn is_int(self) -> bool {
        matches!(self, Field::Severity | Field::Status | Field::Duration)
    }
}

pub const LOG_FIELDS: [Field; 12] = [
    Field::Service,
    Field::Environment,
    Field::Version,
    Field::Deployment,
    Field::Severity,
    Field::TraceId,
    Field::SpanId,
    Field::RunId,
    Field::SessionId,
    Field::Model,
    Field::Tool,
    Field::ErrorType,
];

pub const SPAN_FIELDS: [Field; 14] = [
    Field::Service,
    Field::Environment,
    Field::Version,
    Field::Deployment,
    Field::TraceId,
    Field::SpanId,
    Field::RunId,
    Field::SessionId,
    Field::Model,
    Field::Tool,
    Field::ErrorType,
    Field::Status,
    Field::Operation,
    Field::Duration,
];

const _: () = assert!(LOG_FIELDS.len() <= MAX_FIELDS && SPAN_FIELDS.len() <= MAX_FIELDS);

/// Source keys, first match wins. OpenTelemetry has no settled key for a run or
/// a deployment; `observer.run.id` and `deployment.id` are this trial's choice.
const RESOURCE_KEYS: [(Field, &[&str]); 4] = [
    (Field::Service, &["service.name"]),
    (
        Field::Environment,
        &["deployment.environment.name", "deployment.environment"],
    ),
    (Field::Version, &["service.version"]),
    (Field::Deployment, &["deployment.id"]),
];

const RECORD_KEYS: [(Field, &[&str]); 5] = [
    (Field::RunId, &["observer.run.id"]),
    (Field::SessionId, &["session.id", "gen_ai.conversation.id"]),
    (
        Field::Model,
        &["gen_ai.request.model", "gen_ai.response.model"],
    ),
    (Field::Tool, &["gen_ai.tool.name"]),
    (Field::ErrorType, &["error.type"]),
];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Value {
    Text(String),
    Int(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Promoted {
    pub version: u16,
    pub values: BTreeMap<Field, Value>,
    /// Fields whose source value was there but could not be promoted.
    pub rejected: u32,
}

impl Promoted {
    pub fn present(&self) -> u32 {
        self.values.keys().fold(0, |mask, field| mask | field.bit())
    }

    fn put(&mut self, field: Field, value: Result<Value, ()>) {
        match value {
            Ok(value) => {
                self.values.insert(field, value);
            }
            Err(()) => self.rejected |= field.bit(),
        }
    }

    fn text(&mut self, field: Field, value: &str) {
        let fits = value.len() <= MAX_VALUE_BYTES;
        self.put(field, fits.then(|| Value::Text(value.into())).ok_or(()));
    }

    fn attributes(&mut self, attributes: &[KeyValue], keys: &[(Field, &[&str])]) {
        for (field, names) in keys {
            let found = names
                .iter()
                .find_map(|name| attributes.iter().find(|a| a.key == *name));
            match found.map(|a| a.value.as_ref().and_then(|v| v.value.as_ref())) {
                None => {}
                Some(Some(Any::StringValue(s))) => self.text(*field, s),
                Some(_) => self.put(*field, Err(())),
            }
        }
    }

    /// An OTLP ID: empty is absent; a wrong length or all zeros is invalid.
    fn id(&mut self, field: Field, bytes: &[u8], length: usize) {
        if bytes.is_empty() {
            return;
        }
        let valid = bytes.len() == length && bytes.iter().any(|b| *b != 0);
        let hex = || Value::Text(bytes.iter().map(|b| format!("{b:02x}")).collect());
        self.put(field, valid.then(hex).ok_or(()));
    }
}

pub fn promote(data: &Data) -> Promoted {
    let mut out = Promoted {
        version: VERSION,
        values: BTreeMap::new(),
        rejected: 0,
    };
    let (resource, attributes) = match data {
        Data::Log(log) => (&log.resource, &log.record.attributes),
        Data::Span(span) => (&span.resource, &span.span.attributes),
    };
    if let Some(resource) = resource {
        out.attributes(&resource.attributes, &RESOURCE_KEYS);
    }
    out.attributes(attributes, &RECORD_KEYS);
    match data {
        Data::Log(log) => {
            let record = &log.record;
            out.id(Field::TraceId, &record.trace_id, 16);
            out.id(Field::SpanId, &record.span_id, 8);
            // 0 is OTLP's "unspecified".
            match record.severity_number {
                0 => {}
                n @ 1..=24 => out.put(Field::Severity, Ok(Value::Int(n as u64))),
                _ => out.put(Field::Severity, Err(())),
            }
        }
        Data::Span(span) => {
            let span = &span.span;
            out.id(Field::TraceId, &span.trace_id, 16);
            out.id(Field::SpanId, &span.span_id, 8);
            if let Some(status) = &span.status {
                let code = u64::try_from(status.code).ok().filter(|c| *c <= 2);
                out.put(Field::Status, code.map(Value::Int).ok_or(()));
            }
            if !span.name.is_empty() {
                out.text(Field::Operation, &span.name);
            }
            let (start, end) = (span.start_time_unix_nano, span.end_time_unix_nano);
            if start != 0 && end != 0 {
                let duration = end.checked_sub(start).map(Value::Int);
                out.put(Field::Duration, duration.ok_or(()));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contract::{LogData, SpanData};
    use opentelemetry_proto::tonic::common::v1::AnyValue;
    use opentelemetry_proto::tonic::logs::v1::LogRecord;
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{Span, Status};

    fn attr(key: &str, value: Any) -> KeyValue {
        KeyValue {
            key: key.into(),
            value: Some(AnyValue { value: Some(value) }),
            key_strindex: 0,
        }
    }

    fn text(key: &str, value: &str) -> KeyValue {
        attr(key, Any::StringValue(value.into()))
    }

    fn resource() -> Option<Resource> {
        Some(Resource {
            attributes: vec![
                text("service.name", "api"),
                text("deployment.environment", "old-key"),
                text("deployment.environment.name", "prod"),
                text("service.version", "1.2"),
                text("deployment.id", "d-7"),
            ],
            ..Default::default()
        })
    }

    fn log(record: LogRecord) -> Data {
        Data::Log(Box::new(LogData {
            resource: resource(),
            scope: None,
            resource_schema_url: String::new(),
            scope_schema_url: String::new(),
            record,
        }))
    }

    fn get(promoted: &Promoted, field: Field) -> Option<&str> {
        match promoted.values.get(&field) {
            Some(Value::Text(s)) => Some(s),
            _ => None,
        }
    }

    #[test]
    fn every_log_field_has_its_source_key() {
        let promoted = promote(&log(LogRecord {
            severity_number: 9,
            trace_id: vec![1; 16],
            span_id: vec![2; 8],
            attributes: vec![
                text("observer.run.id", "run"),
                text("gen_ai.conversation.id", "conversation"),
                text("gen_ai.response.model", "answered"),
                text("gen_ai.request.model", "asked"),
                text("gen_ai.tool.name", "search"),
                text("error.type", "timeout"),
            ],
            ..Default::default()
        }));
        assert_eq!(promoted.version, VERSION);
        assert_eq!(promoted.rejected, 0);
        let all = LOG_FIELDS.iter().fold(0, |mask, f| mask | f.bit());
        assert_eq!(promoted.present(), all);
        assert_eq!(get(&promoted, Field::Environment), Some("prod"));
        assert_eq!(get(&promoted, Field::Deployment), Some("d-7"));
        assert_eq!(get(&promoted, Field::SessionId), Some("conversation"));
        assert_eq!(get(&promoted, Field::Model), Some("asked"));
        assert_eq!(promoted.values[&Field::Severity], Value::Int(9));
    }

    #[test]
    fn absent_stays_absent_and_empty_stays_empty() {
        let mut data = log(LogRecord::default());
        if let Data::Log(log) = &mut data {
            log.resource = None;
        }
        let nothing = promote(&data);
        assert_eq!((nothing.present(), nothing.rejected), (0, 0));

        let empty = promote(&log(LogRecord {
            attributes: vec![text("error.type", "")],
            ..Default::default()
        }));
        assert_eq!(get(&empty, Field::ErrorType), Some(""));
    }

    #[test]
    fn a_wrong_type_or_oversize_value_is_flagged_not_promoted() {
        let longest = "é".repeat(MAX_VALUE_BYTES / 2);
        let promoted = promote(&log(LogRecord {
            severity_number: 25,
            trace_id: vec![0; 16],
            span_id: vec![1; 7],
            attributes: vec![
                attr("gen_ai.tool.name", Any::IntValue(3)),
                text("error.type", &longest),
                text("observer.run.id", &format!("{longest}x")),
                // A bad first key does not fall back to the second.
                attr("session.id", Any::BoolValue(true)),
                text("gen_ai.conversation.id", "conversation"),
            ],
            ..Default::default()
        }));
        let bad = [
            Field::Severity,
            Field::TraceId,
            Field::SpanId,
            Field::Tool,
            Field::RunId,
            Field::SessionId,
        ];
        assert_eq!(promoted.rejected, bad.iter().fold(0, |m, f| m | f.bit()));
        assert_eq!(promoted.present() & promoted.rejected, 0);
        assert_eq!(get(&promoted, Field::ErrorType), Some(longest.as_str()));
    }

    #[test]
    fn spans_promote_status_operation_and_duration_but_no_severity() {
        let span = |span: Span| {
            promote(&Data::Span(Box::new(SpanData {
                resource: resource(),
                scope: None,
                resource_schema_url: String::new(),
                scope_schema_url: String::new(),
                span,
            })))
        };
        let full = span(Span {
            name: "GET /x".into(),
            start_time_unix_nano: 10,
            end_time_unix_nano: 10,
            status: Some(Status::default()),
            ..Default::default()
        });
        // A present, unset status and a zero duration are values, not absences.
        assert_eq!(full.values[&Field::Status], Value::Int(0));
        assert_eq!(full.values[&Field::Duration], Value::Int(0));
        assert_eq!(get(&full, Field::Operation), Some("GET /x"));
        assert!(full.values.keys().all(|f| SPAN_FIELDS.contains(f)));

        let backwards = span(Span {
            start_time_unix_nano: 10,
            end_time_unix_nano: 9,
            ..Default::default()
        });
        assert_eq!(backwards.rejected, Field::Duration.bit());
        assert!(!backwards.values.contains_key(&Field::Status));
    }
}
