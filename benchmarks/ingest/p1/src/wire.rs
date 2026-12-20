//! OTLP/HTTP wire helpers shared by the generator and sink: build and decode
//! logs/traces requests and their responses. Both sides use the same encoder so
//! the sink decodes exactly what the generator emits (modulo the Collector).

use crate::record::{self, ScopeInfo};
use opentelemetry_proto::tonic::collector::logs::v1::{
    ExportLogsServiceRequest, ExportLogsServiceResponse,
};
use opentelemetry_proto::tonic::collector::trace::v1::{
    ExportTraceServiceRequest, ExportTraceServiceResponse,
};
use opentelemetry_proto::tonic::common::v1::KeyValue;
use opentelemetry_proto::tonic::logs::v1::LogRecord;
use opentelemetry_proto::tonic::trace::v1::Span;
use prost::Message;

/// One decoded log record plus its own request context. Carrying resource,
/// scope and both schema URLs per record means a merged request cannot leak one
/// group's context onto another group's records, and a later group's corruption
/// stays attached to its own records instead of being silently dropped.
pub struct LogEntry {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub record: LogRecord,
}

pub struct TraceEntry {
    pub resource: Vec<KeyValue>,
    pub scope: ScopeInfo,
    pub schema_url: String,
    pub scope_schema_url: String,
    pub span: Span,
}

pub struct LogsBatch {
    pub entries: Vec<LogEntry>,
}

pub struct TracesBatch {
    pub entries: Vec<TraceEntry>,
}

fn scope_info(name: String, version: String, attributes: Vec<KeyValue>) -> ScopeInfo {
    ScopeInfo {
        name,
        version,
        attributes,
    }
}

pub fn encode_logs_request(records: Vec<LogRecord>) -> Vec<u8> {
    ExportLogsServiceRequest {
        resource_logs: vec![opentelemetry_proto::tonic::logs::v1::ResourceLogs {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                attributes: record::resource_attributes(),
                ..Default::default()
            }),
            scope_logs: vec![opentelemetry_proto::tonic::logs::v1::ScopeLogs {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                        name: record::SCOPE_NAME.to_string(),
                        version: record::SCOPE_VERSION.to_string(),
                        ..Default::default()
                    },
                ),
                log_records: records,
                schema_url: record::SCOPE_SCHEMA_URL.to_string(),
            }],
            schema_url: record::SCHEMA_URL.to_string(),
        }],
    }
    .encode_to_vec()
}

pub fn encode_traces_request(spans: Vec<Span>) -> Vec<u8> {
    ExportTraceServiceRequest {
        resource_spans: vec![opentelemetry_proto::tonic::trace::v1::ResourceSpans {
            resource: Some(opentelemetry_proto::tonic::resource::v1::Resource {
                attributes: record::resource_attributes(),
                ..Default::default()
            }),
            scope_spans: vec![opentelemetry_proto::tonic::trace::v1::ScopeSpans {
                scope: Some(
                    opentelemetry_proto::tonic::common::v1::InstrumentationScope {
                        name: record::SCOPE_NAME.to_string(),
                        version: record::SCOPE_VERSION.to_string(),
                        ..Default::default()
                    },
                ),
                spans,
                schema_url: record::SCOPE_SCHEMA_URL.to_string(),
            }],
            schema_url: record::SCHEMA_URL.to_string(),
        }],
    }
    .encode_to_vec()
}

/// Decode a logs request body into its records and request context, in order.
/// Any decode failure is mapped to the HTTP status the sink should return.
pub fn decode_logs_request(bytes: &[u8]) -> Result<LogsBatch, u16> {
    let request = ExportLogsServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut entries = Vec::new();
    for group in request.resource_logs {
        let schema_url = group.schema_url;
        let resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        for scope_logs in group.scope_logs {
            let scope_schema_url = scope_logs.schema_url;
            let scope = match scope_logs.scope {
                Some(s) => scope_info(s.name, s.version, s.attributes),
                None => ScopeInfo::default(),
            };
            for record in scope_logs.log_records {
                entries.push(LogEntry {
                    resource: resource.clone(),
                    scope: scope.clone(),
                    schema_url: schema_url.clone(),
                    scope_schema_url: scope_schema_url.clone(),
                    record,
                });
            }
        }
    }
    Ok(LogsBatch { entries })
}

/// Decode a traces request body into its spans and request context, in order.
pub fn decode_traces_request(bytes: &[u8]) -> Result<TracesBatch, u16> {
    let request = ExportTraceServiceRequest::decode(bytes).map_err(|_| 400u16)?;
    let mut entries = Vec::new();
    for group in request.resource_spans {
        let schema_url = group.schema_url;
        let resource = group.resource.map(|r| r.attributes).unwrap_or_default();
        for scope_spans in group.scope_spans {
            let scope_schema_url = scope_spans.schema_url;
            let scope = match scope_spans.scope {
                Some(s) => scope_info(s.name, s.version, s.attributes),
                None => ScopeInfo::default(),
            };
            for span in scope_spans.spans {
                entries.push(TraceEntry {
                    resource: resource.clone(),
                    scope: scope.clone(),
                    schema_url: schema_url.clone(),
                    scope_schema_url: scope_schema_url.clone(),
                    span,
                });
            }
        }
    }
    Ok(TracesBatch { entries })
}

/// Decode a logs response, returning the rejected-record count (`None` when the
/// response carries no partial-success block).
pub fn decode_logs_response(bytes: &[u8]) -> Result<Option<usize>, ()> {
    let response = ExportLogsServiceResponse::decode(bytes).map_err(|_| ())?;
    Ok(response
        .partial_success
        .map(|p| p.rejected_log_records.max(0) as usize))
}

pub fn decode_traces_response(bytes: &[u8]) -> Result<Option<usize>, ()> {
    let response = ExportTraceServiceResponse::decode(bytes).map_err(|_| ())?;
    Ok(response
        .partial_success
        .map(|p| p.rejected_spans.max(0) as usize))
}

pub fn encode_logs_response(rejected: usize) -> Vec<u8> {
    ExportLogsServiceResponse {
        partial_success: (rejected > 0).then(|| {
            opentelemetry_proto::tonic::collector::logs::v1::ExportLogsPartialSuccess {
                rejected_log_records: rejected as i64,
                error_message: "record failed sink fixture rule".to_string(),
            }
        }),
    }
    .encode_to_vec()
}

pub fn encode_traces_response(rejected: usize) -> Vec<u8> {
    ExportTraceServiceResponse {
        partial_success: (rejected > 0).then(|| {
            opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                rejected_spans: rejected as i64,
                error_message: "span failed sink fixture rule".to_string(),
            }
        }),
    }
    .encode_to_vec()
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::any_value::Value as AV;
    use opentelemetry_proto::tonic::common::v1::{AnyValue, InstrumentationScope, KeyValue};
    use opentelemetry_proto::tonic::logs::v1::{LogRecord, ResourceLogs, ScopeLogs};
    use opentelemetry_proto::tonic::resource::v1::Resource;
    use opentelemetry_proto::tonic::trace::v1::{ResourceSpans, ScopeSpans};
    use prost::Message;

    fn kv(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(AnyValue {
                value: Some(AV::StringValue(value.to_string())),
            }),
            key_strindex: 0,
        }
    }

    fn str_attr(resource: &[KeyValue], key: &str) -> Option<String> {
        resource.iter().find(|k| k.key == key).and_then(|k| {
            k.value.as_ref().and_then(|v| match v.value.as_ref() {
                Some(AV::StringValue(s)) => Some(s.clone()),
                _ => None,
            })
        })
    }

    fn group(resource: Vec<KeyValue>, schema_url: &str, records: Vec<LogRecord>) -> ResourceLogs {
        ResourceLogs {
            resource: Some(Resource {
                attributes: resource,
                ..Default::default()
            }),
            scope_logs: vec![ScopeLogs {
                scope: Some(InstrumentationScope {
                    name: "s".into(),
                    version: "1".into(),
                    ..Default::default()
                }),
                log_records: records,
                schema_url: "scope-schema".into(),
            }],
            schema_url: schema_url.into(),
        }
    }

    /// A request whose instrumentation scope is absent must decode to an
    /// *absent* scope (empty name/version), never silently upgraded to the
    /// corpus's populated scope. The reconciler compares stored content against
    /// the populated scope, so conflating the two would hide a missing scope.
    #[test]
    fn missing_log_scope_decodes_as_absent() {
        let req = ExportLogsServiceRequest {
            resource_logs: vec![ResourceLogs {
                resource: Some(Resource {
                    attributes: record::resource_attributes(),
                    ..Default::default()
                }),
                scope_logs: vec![ScopeLogs {
                    scope: None, // absent instrumentation scope
                    log_records: vec![record::gen_log(1, "a", 1, "run")],
                    schema_url: record::SCOPE_SCHEMA_URL.to_string(),
                }],
                schema_url: record::SCHEMA_URL.to_string(),
            }],
        };
        let batch = decode_logs_request(&req.encode_to_vec()).unwrap();
        assert_eq!(batch.entries.len(), 1);
        let scope = &batch.entries[0].scope;
        assert_eq!(scope.name, "", "absent scope must decode to an empty name");
        assert_eq!(
            scope.version, "",
            "absent scope must decode to an empty version"
        );
        assert!(scope.attributes.is_empty());
        // The point of the fix: absent must be visibly different from the
        // expected populated scope, or a missing scope would silently pass.
        assert_ne!(*scope, record::ScopeInfo::canonical());
    }

    #[test]
    fn missing_trace_scope_decodes_as_absent() {
        let req = ExportTraceServiceRequest {
            resource_spans: vec![ResourceSpans {
                resource: Some(Resource {
                    attributes: record::resource_attributes(),
                    ..Default::default()
                }),
                scope_spans: vec![ScopeSpans {
                    scope: None, // absent instrumentation scope
                    spans: vec![record::gen_span(1, "a", 1, "run")],
                    schema_url: record::SCOPE_SCHEMA_URL.to_string(),
                }],
                schema_url: record::SCHEMA_URL.to_string(),
            }],
        };
        let batch = decode_traces_request(&req.encode_to_vec()).unwrap();
        assert_eq!(batch.entries.len(), 1);
        let scope = &batch.entries[0].scope;
        assert_eq!(scope.name, "", "absent scope must decode to an empty name");
        assert_eq!(
            scope.version, "",
            "absent scope must decode to an empty version"
        );
        assert!(scope.attributes.is_empty());
        assert_ne!(*scope, record::ScopeInfo::canonical());
    }

    /// The generator's populated scope must survive a decode round-trip with its
    /// name and version intact (the expected-populated side of the distinction).
    #[test]
    fn populated_log_scope_decodes_to_canonical() {
        let body = encode_logs_request(vec![record::gen_log(1, "a", 1, "run")]);
        let batch = decode_logs_request(&body).unwrap();
        assert_eq!(batch.entries[0].scope, record::ScopeInfo::canonical());
    }

    #[test]
    fn populated_trace_scope_decodes_to_canonical() {
        let body = encode_traces_request(vec![record::gen_span(1, "a", 1, "run")]);
        let batch = decode_traces_request(&body).unwrap();
        assert_eq!(batch.entries[0].scope, record::ScopeInfo::canonical());
    }

    /// A merged request must keep each record's own resource, scope and schema
    /// URLs: the second group's (here corrupted) context must not be dropped or
    /// overwritten by the first group's.
    #[test]
    fn multi_group_decode_keeps_per_record_context() {
        let req = ExportLogsServiceRequest {
            resource_logs: vec![
                group(
                    vec![kv("service.name", "g0")],
                    "schema/0",
                    vec![record::gen_log(1, "a", 1, "run")],
                ),
                group(
                    vec![kv("service.name", "g1")],
                    "schema/1",
                    vec![record::gen_log(1, "a", 2, "run")],
                ),
            ],
        };
        let batch = decode_logs_request(&req.encode_to_vec()).unwrap();
        assert_eq!(batch.entries.len(), 2);
        assert_eq!(batch.entries[0].schema_url, "schema/0");
        assert_eq!(
            str_attr(&batch.entries[0].resource, "service.name").as_deref(),
            Some("g0")
        );
        assert_eq!(batch.entries[1].schema_url, "schema/1");
        assert_eq!(
            str_attr(&batch.entries[1].resource, "service.name").as_deref(),
            Some("g1")
        );
    }
}
