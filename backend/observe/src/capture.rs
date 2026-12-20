//! Capture policy and value redaction, applied before any persistence.
//!
//! Two independent transformations run on the decoded request, in this order:
//!
//! 1. **Redaction** (always, every capture mode): every **string** value — log
//!    bodies, attribute values, resource entity-ref keys, scope name/version,
//!    schema URLs, span names, status messages, event and link details,
//!    exception messages — is compared against the configured blocked
//!    substrings and replaced with a marker. It recurses into nested
//!    `ArrayValue` and `KvListValue` values, closing the nested-map/array
//!    redaction gap the A3 exercise demonstrated. Opaque `BytesValue` payloads
//!    and numeric/bool scalars are not substring-scanned: they are withheld
//!    under metadata-only (bodies/attributes/entities are cleared) and
//!    preserved verbatim under full capture.
//! 2. **Capture withholding** (metadata-only only): content fields are
//!    withheld (bodies, attribute values, resource/scope, span names, events,
//!    links, status messages) and the record is marked withheld.
//!
//! Nothing after this module sees an unreplaced secret, and no error or
//! diagnostic path prints raw payload bytes.

use crate::authority::Capture;
use opentelemetry_proto::tonic::{
    common::v1::{any_value, AnyValue, InstrumentationScope, KeyValue},
    logs::v1::LogRecord,
    resource::v1::Resource,
    trace::v1::Span,
};

/// Value substitution for a blocked string. Constant, so it can never itself
/// carry a secret.
pub const REDACTED: &str = "[REDACTED]";

/// Blocked-value configuration. A string value is redacted when it contains
/// any configured substring. (Deliberate simplification over regex; richer
/// patterns are deferred.)
#[derive(Debug, Clone)]
pub struct RedactionConfig {
    pub blocked_substrings: Vec<String>,
}

impl Default for RedactionConfig {
    fn default() -> Self {
        Self {
            blocked_substrings: vec!["p1-secret-".to_string()],
        }
    }
}

impl RedactionConfig {
    fn blocked(&self, s: &str) -> bool {
        self.blocked_substrings
            .iter()
            .any(|p| s.contains(p.as_str()))
    }

    fn redact_string(&self, value: &mut String) -> bool {
        if self.blocked(value) {
            *value = REDACTED.to_string();
            true
        } else {
            false
        }
    }
}

/// Recursively redact an [`AnyValue`] (string, nested array, nested kvlist).
pub fn redact_anyvalue(v: &mut AnyValue, cfg: &RedactionConfig) -> bool {
    let Some(val) = v.value.as_mut() else {
        return false;
    };
    match val {
        any_value::Value::StringValue(s) => cfg.redact_string(s),
        any_value::Value::ArrayValue(arr) => {
            let mut hit = false;
            for item in arr.values.iter_mut() {
                hit |= redact_anyvalue(item, cfg);
            }
            hit
        }
        any_value::Value::KvlistValue(list) => {
            let mut hit = false;
            for kv in list.values.iter_mut() {
                hit |= redact_keyvalue(kv, cfg);
            }
            hit
        }
        // Opaque bytes and non-string scalars carry no substring to scan.
        any_value::Value::BytesValue(_)
        | any_value::Value::IntValue(_)
        | any_value::Value::DoubleValue(_)
        | any_value::Value::BoolValue(_)
        | any_value::Value::StringValueStrindex(_) => false,
    }
}

/// Redact a [`KeyValue`]: both the key (defensive) and the value (recursively).
pub fn redact_keyvalue(kv: &mut KeyValue, cfg: &RedactionConfig) -> bool {
    let key_hit = cfg.redact_string(&mut kv.key);
    let val_hit = kv
        .value
        .as_mut()
        .map(|v| redact_anyvalue(v, cfg))
        .unwrap_or(false);
    key_hit || val_hit
}

fn redact_kvlist(attrs: &mut [KeyValue], cfg: &RedactionConfig) -> bool {
    let mut hit = false;
    for kv in attrs.iter_mut() {
        hit |= redact_keyvalue(kv, cfg);
    }
    hit
}

pub fn redact_resource(res: &mut Option<Resource>, cfg: &RedactionConfig) -> bool {
    res.as_mut()
        .map(|r| {
            let mut hit = redact_kvlist(&mut r.attributes, cfg);
            // Entity refs are typed strings (schema URL and id/description
            // keys); redact them like any other string field.
            for er in r.entity_refs.iter_mut() {
                hit |= cfg.redact_string(&mut er.schema_url);
                hit |= cfg.redact_string(&mut er.r#type);
                for k in er.id_keys.iter_mut() {
                    hit |= cfg.redact_string(k);
                }
                for k in er.description_keys.iter_mut() {
                    hit |= cfg.redact_string(k);
                }
            }
            hit
        })
        .unwrap_or(false)
}

pub fn redact_scope(scope: &mut Option<InstrumentationScope>, cfg: &RedactionConfig) -> bool {
    scope
        .as_mut()
        .map(|s| {
            let mut hit = cfg.redact_string(&mut s.name);
            hit |= cfg.redact_string(&mut s.version);
            hit |= redact_kvlist(&mut s.attributes, cfg);
            hit
        })
        .unwrap_or(false)
}

/// Full-capture redaction of one log record's own fields. Returns whether any
/// value was replaced.
pub fn redact_log(record: &mut LogRecord, cfg: &RedactionConfig) -> bool {
    let mut hit = cfg.redact_string(&mut record.severity_text);
    hit |= cfg.redact_string(&mut record.event_name);
    hit |= redact_kvlist(&mut record.attributes, cfg);
    if let Some(body) = record.body.as_mut() {
        hit |= redact_anyvalue(body, cfg);
    }
    hit
}

/// Full-capture redaction of one span's own fields (including events, links,
/// status message and exception attributes). Returns whether any was replaced.
pub fn redact_span(span: &mut Span, cfg: &RedactionConfig) -> bool {
    let mut hit = cfg.redact_string(&mut span.name);
    hit |= cfg.redact_string(&mut span.trace_state);
    hit |= redact_kvlist(&mut span.attributes, cfg);
    if let Some(status) = span.status.as_mut() {
        hit |= cfg.redact_string(&mut status.message);
    }
    for event in span.events.iter_mut() {
        hit |= cfg.redact_string(&mut event.name);
        hit |= redact_kvlist(&mut event.attributes, cfg);
    }
    for link in span.links.iter_mut() {
        hit |= cfg.redact_string(&mut link.trace_state);
        hit |= redact_kvlist(&mut link.attributes, cfg);
    }
    hit
}

// ---------------------------------------------------------------------------
// Metadata-only withholding (v0.3 field set, recursing where the v0.3 redactor
// could not). Content is removed; metadata (ids, times, severity number, kind,
// flags, dropped counts) is preserved.
// ---------------------------------------------------------------------------

/// Withhold a log record's content (body, attributes, event name). Severity
/// text is standardized metadata and is kept (it is redacted upstream by
/// [`redact_log`], which always runs before withholding).
pub fn withhold_log(record: &mut LogRecord) {
    record.body = None;
    record.attributes.clear();
    record.event_name.clear();
}

/// Withhold a span's content (name, trace/span state, attributes, status
/// message, event names and attributes, link state and attributes).
pub fn withhold_span(span: &mut Span) {
    span.name.clear();
    span.trace_state.clear();
    span.attributes.clear();
    if let Some(status) = span.status.as_mut() {
        status.message.clear();
    }
    for event in span.events.iter_mut() {
        event.name.clear();
        event.attributes.clear();
    }
    for link in span.links.iter_mut() {
        link.trace_state.clear();
        link.attributes.clear();
    }
}

/// Redact one free string field (e.g. a resource/scope `schema_url`).
pub fn redact_str(value: &mut String, cfg: &RedactionConfig) -> bool {
    cfg.redact_string(value)
}

/// True when capture mode withholds content.
pub fn is_metadata_only(capture: Capture) -> bool {
    capture == Capture::MetadataOnly
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry_proto::tonic::common::v1::{ArrayValue, KeyValueList};

    fn sv(s: &str) -> AnyValue {
        AnyValue {
            value: Some(any_value::Value::StringValue(s.to_string())),
        }
    }

    fn kv(key: &str, v: AnyValue) -> KeyValue {
        KeyValue {
            key: key.to_string(),
            value: Some(v),
            key_strindex: 0,
        }
    }

    #[test]
    fn nested_canary_is_redacted() {
        // A secret nested inside map -> array -> map must be replaced.
        let arr = AnyValue {
            value: Some(any_value::Value::ArrayValue(ArrayValue {
                values: vec![sv("keep"), sv("p1-secret-00cafec0de")],
            })),
        };
        let mut nested = AnyValue {
            value: Some(any_value::Value::KvlistValue(KeyValueList {
                values: vec![kv("inner", arr)],
            })),
        };
        let cfg = RedactionConfig::default();
        assert!(redact_anyvalue(&mut nested, &cfg));
        let text = format!("{nested:?}");
        assert!(!text.contains("p1-secret-"));
    }
}
