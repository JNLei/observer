//! What a store returned for one record, compared field by field with what was
//! sent. A value that survives under another JSON type, or a time cut to
//! microseconds, is a fidelity difference; an absent field is a lost field; any
//! other mismatch is a changed value.

use crate::contract::Data;
use opentelemetry_proto::tonic::common::v1::{any_value::Value as Any, AnyValue, KeyValue};
use p1_bench::record::{self, SCHEMA_URL, SCOPE_NAME, SCOPE_VERSION};
use serde_json::{json, Map, Value as Json};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Verdict {
    Exact,
    /// The same value as another JSON type or text form.
    Retyped,
    /// A time or duration cut to microseconds.
    Reduced,
    Absent,
    Changed,
}

impl Verdict {
    pub fn name(self) -> &'static str {
        match self {
            Verdict::Exact => "exact",
            Verdict::Retyped => "retyped",
            Verdict::Reduced => "reduced_precision",
            Verdict::Absent => "absent",
            Verdict::Changed => "changed",
        }
    }
}

/// One field sent: its name, what a flattening store may call it, its value, and
/// whether that value is the type's default, which a store may leave out.
struct Sent {
    field: String,
    column: String,
    value: Json,
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

fn scalar(value: &AnyValue) -> Json {
    match value.value.as_ref() {
        Some(Any::StringValue(s)) => json!(s),
        Some(Any::BoolValue(b)) => json!(b),
        Some(Any::IntValue(i)) => json!(i),
        Some(Any::DoubleValue(d)) => json!(d),
        Some(Any::BytesValue(b)) => json!({ "bytes": b }),
        Some(Any::ArrayValue(a)) => Json::Array(a.values.iter().map(scalar).collect()),
        Some(Any::KvlistValue(k)) => Json::Object(
            k.values
                .iter()
                .map(|kv| (kv.key.clone(), kv.value.as_ref().map_or(Json::Null, scalar)))
                .collect::<Map<_, _>>(),
        ),
        Some(Any::StringValueStrindex(_)) | None => Json::Null,
    }
}

fn column(key: &str) -> String {
    key.replace('.', "_")
}

/// A map is expected as one column per entry, any other value as one column.
fn attributes(out: &mut Vec<Sent>, prefix: &str, column_prefix: &str, attrs: &[KeyValue]) {
    for kv in attrs {
        let value = kv.value.as_ref().map_or(Json::Null, scalar);
        let name = format!("{column_prefix}{}", column(&kv.key));
        match value {
            Json::Object(map) if !map.contains_key("bytes") => {
                for (key, value) in map {
                    out.push(Sent {
                        field: format!("{prefix}{}.{key}", kv.key),
                        column: format!("{name}_{}", column(&key)),
                        value,
                    });
                }
            }
            value => out.push(Sent {
                field: format!("{prefix}{}", kv.key),
                column: name,
                value,
            }),
        }
    }
}

fn is_default(value: &Json) -> bool {
    match value {
        Json::Null => true,
        Json::String(s) => s.is_empty(),
        Json::Number(n) => n.as_u64() == Some(0),
        Json::Array(a) => a.is_empty(),
        _ => false,
    }
}

/// Whether `got` carries `sent` as another JSON type: a number or boolean as
/// text, an array or map as JSON text, bytes as a JSON array or raw text.
fn retyped(sent: &Json, got: &Json) -> bool {
    match (sent, got) {
        // A double may be written without its fraction.
        (Json::Number(n), Json::String(s)) => {
            *s == n.to_string() || (n.is_f64() && s.parse::<f64>().ok() == n.as_f64())
        }
        (Json::Bool(b), Json::String(s)) => *s == b.to_string(),
        (Json::Object(o), Json::String(s)) if o.contains_key("bytes") => {
            let bytes: Vec<u8> = serde_json::from_value(o["bytes"].clone()).unwrap_or_default();
            s.as_bytes() == bytes
                || serde_json::from_str::<Vec<u8>>(s).is_ok_and(|parsed| parsed == bytes)
        }
        (Json::Object(o), Json::Array(_)) if o.contains_key("bytes") => o["bytes"] == *got,
        (Json::Array(a), Json::String(s)) => {
            serde_json::from_str::<Vec<Json>>(s).is_ok_and(|parsed| {
                parsed.len() == a.len()
                    && a.iter().zip(&parsed).all(|(a, p)| a == p || retyped(a, p))
            })
        }
        _ => false,
    }
}

fn judge(sent: &Json, got: Option<&Json>) -> Verdict {
    match got {
        None | Some(Json::Null) if is_default(sent) => Verdict::Exact,
        None | Some(Json::Null) => Verdict::Absent,
        Some(got) if got == sent => Verdict::Exact,
        Some(got) if retyped(sent, got) => Verdict::Retyped,
        Some(_) => Verdict::Changed,
    }
}

/// A time sent in nanoseconds, held in `unit` nanoseconds.
fn judge_time(sent_ns: u64, got: Option<&Json>, unit: u64) -> Verdict {
    match got.and_then(Json::as_u64) {
        None if sent_ns == 0 => Verdict::Exact,
        None => Verdict::Absent,
        Some(got) if got == sent_ns => Verdict::Exact,
        Some(got) if unit > 1 && got == sent_ns / unit => {
            if sent_ns.is_multiple_of(unit) {
                Verdict::Retyped
            } else {
                Verdict::Reduced
            }
        }
        Some(_) => Verdict::Changed,
    }
}

/// Events and links come back as JSON text. Each sent item is compared with the
/// item at the same index, member by member.
fn nested(
    out: &mut Vec<(String, Verdict)>,
    name: &str,
    sent: Vec<Vec<(&str, Json)>>,
    got: Option<&Json>,
    member: impl Fn(&str, &Json) -> Option<Json>,
) {
    let items: Vec<Json> = got
        .and_then(Json::as_str)
        .and_then(|text| serde_json::from_str(text).ok())
        .unwrap_or_default();
    if items.len() > sent.len() {
        out.push((name.to_string(), Verdict::Changed));
    }
    for (index, fields) in sent.into_iter().enumerate() {
        for (key, value) in fields {
            let found = items.get(index).and_then(|item| member(key, item));
            out.push((format!("{name}.{key}"), judge(&value, found.as_ref())));
        }
    }
}

/// Compare a flattened OpenObserve row with the record sent.
pub fn flattened(sent: &Data, hit: &Json) -> Vec<(String, Verdict)> {
    let get = |name: &str| hit.get(name);
    let mut fields = Vec::new();
    let mut out: Vec<(String, Verdict)> = Vec::new();
    let mut push = |field: &str, column: &str, value: Json| {
        fields.push(Sent {
            field: field.into(),
            column: column.into(),
            value,
        })
    };
    let resource = match sent {
        Data::Log(log) => &log.resource,
        Data::Span(span) => &span.resource,
    };
    let resource = resource.as_ref().map_or(&[][..], |r| &r.attributes);
    match sent {
        Data::Log(log) => {
            let r = &log.record;
            push(
                "severity_number",
                "severity_number",
                json!(r.severity_number),
            );
            push("severity_text", "severity", json!(r.severity_text));
            push("trace_id", "trace_id", json!(hex(&r.trace_id)));
            push("span_id", "span_id", json!(hex(&r.span_id)));
            push("flags", "flags", json!(r.flags));
            push("event_name", "event_name", json!(r.event_name));
            push("body", "body", r.body.as_ref().map_or(Json::Null, scalar));
            push(
                "dropped_attributes_count",
                "dropped_attributes_count",
                json!(r.dropped_attributes_count),
            );
            push(
                "scope.name",
                "instrumentation_library_name",
                json!(SCOPE_NAME),
            );
            push(
                "scope.version",
                "instrumentation_library_version",
                json!(SCOPE_VERSION),
            );
            push("resource.schema_url", "schema_url", json!(SCHEMA_URL));
            attributes(&mut fields, "", "", &r.attributes);
            attributes(&mut fields, "resource.", "", resource);
            out.push((
                "time_unix_nano".into(),
                judge_time(r.time_unix_nano, get("_timestamp"), 1000),
            ));
            out.push((
                "observed_time_unix_nano".into(),
                judge_time(
                    r.observed_time_unix_nano,
                    get("observed_time_unix_nano").or_else(|| get("observed_timestamp")),
                    1000,
                ),
            ));
        }
        Data::Span(span) => {
            let s = &span.span;
            let status = s.status.clone().unwrap_or_default();
            let status_text = match status.code {
                1 => "OK",
                2 => "ERROR",
                _ => "UNSET",
            };
            push("trace_id", "trace_id", json!(hex(&s.trace_id)));
            push("span_id", "span_id", json!(hex(&s.span_id)));
            push(
                "parent_span_id",
                "reference_parent_span_id",
                json!(hex(&s.parent_span_id)),
            );
            push("trace_state", "trace_state", json!(s.trace_state));
            push("name", "operation_name", json!(s.name));
            push("kind", "span_kind", json!(s.kind));
            push("status.code", "status_code", json!(status.code));
            push("status.name", "span_status", json!(status_text));
            push("status.message", "status_message", json!(status.message));
            push("flags", "flags", json!(s.flags));
            push(
                "dropped_attributes_count",
                "dropped_attributes_count",
                json!(s.dropped_attributes_count),
            );
            push(
                "dropped_events_count",
                "dropped_events_count",
                json!(s.dropped_events_count),
            );
            push(
                "dropped_links_count",
                "dropped_links_count",
                json!(s.dropped_links_count),
            );
            push(
                "scope.name",
                "instrumentation_library_name",
                json!(SCOPE_NAME),
            );
            push(
                "scope.version",
                "instrumentation_library_version",
                json!(SCOPE_VERSION),
            );
            push("resource.schema_url", "schema_url", json!(SCHEMA_URL));
            attributes(&mut fields, "", "", &s.attributes);
            let mut resources = Vec::new();
            attributes(&mut resources, "resource.", "", resource);
            for mut sent in resources {
                if sent.column != "service_name" {
                    sent.column = format!("service_{}", sent.column);
                }
                fields.push(sent);
            }
            out.push((
                "start_time_unix_nano".into(),
                judge_time(s.start_time_unix_nano, get("start_time"), 1),
            ));
            out.push((
                "end_time_unix_nano".into(),
                judge_time(s.end_time_unix_nano, get("end_time"), 1),
            ));
            let lasted = s.end_time_unix_nano - s.start_time_unix_nano;
            out.push(("duration".into(), judge_time(lasted, get("duration"), 1000)));
            nested(
                &mut out,
                "events",
                s.events
                    .iter()
                    .map(|e| {
                        let mut list = vec![
                            ("name", json!(e.name)),
                            ("time_unix_nano", json!(e.time_unix_nano)),
                            (
                                "dropped_attributes_count",
                                json!(e.dropped_attributes_count),
                            ),
                        ];
                        list.extend(e.attributes.iter().map(|kv| {
                            (
                                kv.key.as_str(),
                                kv.value.as_ref().map_or(Json::Null, scalar),
                            )
                        }));
                        list
                    })
                    .collect(),
                get("events"),
                |key, item| match key {
                    "time_unix_nano" => item.get("_timestamp").cloned(),
                    "dropped_attributes_count" => item.get("droppedAttributesCount").cloned(),
                    other => item.get(other).cloned(),
                },
            );
            nested(
                &mut out,
                "links",
                s.links
                    .iter()
                    .map(|l| {
                        let mut list = vec![
                            ("traceId", json!(hex(&l.trace_id))),
                            ("spanId", json!(hex(&l.span_id))),
                            ("traceState", json!(l.trace_state)),
                            ("traceFlags", json!(l.flags)),
                            ("droppedAttributesCount", json!(l.dropped_attributes_count)),
                        ];
                        list.extend(l.attributes.iter().map(|kv| {
                            (
                                kv.key.as_str(),
                                kv.value.as_ref().map_or(Json::Null, scalar),
                            )
                        }));
                        list
                    })
                    .collect(),
                get("links"),
                |key, item| {
                    item.get("context")
                        .and_then(|context| context.get(key))
                        .or_else(|| item.get(key))
                        .cloned()
                },
            );
        }
    }
    out.extend(
        fields
            .into_iter()
            .map(|sent| (sent.field, judge(&sent.value, hit.get(&sent.column)))),
    );
    out
}

/// Compare a lossless copy with the record sent. `got` must already be free of
/// the attributes Observer stamps on delivery.
pub fn typed(sent: &Data, got: &Data) -> Vec<(String, Verdict)> {
    let content = |data: &Data| -> Json {
        let (resource, scope, resource_url, scope_url) = match data {
            Data::Log(l) => (
                &l.resource,
                &l.scope,
                &l.resource_schema_url,
                &l.scope_schema_url,
            ),
            Data::Span(s) => (
                &s.resource,
                &s.scope,
                &s.resource_schema_url,
                &s.scope_schema_url,
            ),
        };
        let resource = resource.as_ref().map(|r| r.attributes.clone());
        let scope = scope
            .as_ref()
            .map(|s| p1_bench::record::ScopeInfo {
                name: s.name.clone(),
                version: s.version.clone(),
                attributes: s.attributes.clone(),
            })
            .unwrap_or_default();
        let resource = resource.unwrap_or_default();
        match data {
            Data::Log(l) => {
                record::canonical_log_content(&resource, &scope, resource_url, scope_url, &l.record)
            }
            Data::Span(s) => {
                record::canonical_span_content(&resource, &scope, resource_url, scope_url, &s.span)
            }
        }
    };
    let (sent, got) = (content(sent), content(got));
    let mut out = Vec::new();
    for (key, value) in sent.as_object().into_iter().flatten() {
        if key == "record" {
            for (key, value) in value.as_object().into_iter().flatten() {
                let same = got["record"].get(key) == Some(value);
                out.push((key.clone(), verdict(same)));
            }
        } else {
            out.push((key.clone(), verdict(got.get(key) == Some(value))));
        }
    }
    out
}

fn verdict(same: bool) -> Verdict {
    if same {
        Verdict::Exact
    } else {
        Verdict::Changed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_value_is_told_apart_from_its_loss_and_its_change() {
        let cases = [
            (json!(5), Some(json!(5)), Verdict::Exact),
            (json!(5), Some(json!("5")), Verdict::Retyped),
            (json!(true), Some(json!("true")), Verdict::Retyped),
            (
                json!(["a", 7]),
                Some(json!("[\"a\",\"7\"]")),
                Verdict::Retyped,
            ),
            (
                json!({"bytes": [1, 2]}),
                Some(json!("[1,2]")),
                Verdict::Retyped,
            ),
            (
                json!({"bytes": [1, 2]}),
                Some(json!("\u{1}\u{2}")),
                Verdict::Retyped,
            ),
            (
                json!([{"bytes": [1, 2]}]),
                Some(json!("[[1,2]]")),
                Verdict::Retyped,
            ),
            (json!({"bytes": [200]}), Some(json!("")), Verdict::Changed),
            (json!(1.0), Some(json!("1")), Verdict::Retyped),
            (json!(5), None, Verdict::Absent),
            (json!(0), None, Verdict::Exact),
            (json!(""), None, Verdict::Exact),
            (json!(5), Some(json!(6)), Verdict::Changed),
            (json!(["a"]), Some(json!("[\"b\"]")), Verdict::Changed),
        ];
        for (sent, got, expected) in cases {
            assert_eq!(judge(&sent, got.as_ref()), expected, "{sent} {got:?}");
        }
        assert_eq!(judge_time(1_500, Some(&json!(1)), 1000), Verdict::Reduced);
        assert_eq!(judge_time(2_000, Some(&json!(2)), 1000), Verdict::Retyped);
        assert_eq!(judge_time(1_500, Some(&json!(2)), 1000), Verdict::Changed);
        assert_eq!(judge_time(1_500, None, 1000), Verdict::Absent);
    }
}
