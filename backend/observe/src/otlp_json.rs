//! Decode bounded ProtoJSON using the same OTLP descriptors as the binary
//! receiver, then transcode to the generated protobuf types so the two
//! encodings share one validate/redact/commit path.
//!
//! Port of the v0.3 `otlp_json.rs`, with the fixed limits replaced by
//! [`Limits`].

use crate::{otlp::Limits, Error, Result};
use base64::{engine::general_purpose::STANDARD, Engine};
use prost::Message;
use prost_reflect::{DescriptorPool, DynamicMessage, FieldDescriptor, Kind, MessageDescriptor};
use serde_json::Value;
use std::sync::LazyLock;

const LOG_RECORD: &str = "opentelemetry.proto.logs.v1.LogRecord";
pub const LOGS_REQUEST: &str = "opentelemetry.proto.collector.logs.v1.ExportLogsServiceRequest";
pub const TRACES_REQUEST: &str = "opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest";

pub static POOL: LazyLock<DescriptorPool> = LazyLock::new(|| {
    DescriptorPool::decode(opentelemetry_proto::DESCRIPTORS).expect("pinned OTLP descriptors")
});

pub fn decode<M: Message + Default>(raw: &[u8], descriptor: &str, limits: &Limits) -> Result<M> {
    let desc = POOL
        .get_message_by_name(descriptor)
        .expect("pinned OTLP descriptor");
    json_budget(raw, limits)?;
    let mut json: Value = serde_json::from_slice(raw).map_err(|_| Error::Invalid)?;
    let mut remaining = limits.max_records;
    adapt_message(&mut json, &desc, &mut remaining, limits)?;
    DynamicMessage::deserialize(desc, json)
        .map_err(|_| Error::Invalid)?
        .transcode_to()
        .map_err(|_| Error::Invalid)
}

fn adapt_message(
    json: &mut Value,
    desc: &MessageDescriptor,
    remaining: &mut usize,
    limits: &Limits,
) -> Result<()> {
    if matches!(
        desc.full_name(),
        LOG_RECORD | "opentelemetry.proto.trace.v1.Span"
    ) {
        *remaining = remaining.checked_sub(1).ok_or(Error::TooLarge)?;
    }
    let fields = json.as_object_mut().ok_or(Error::Invalid)?;
    for (name, mut value) in std::mem::take(fields) {
        // OTLP recognizes lowerCamelCase field names and ignores unknown fields.
        let Some(field) = desc.get_field_by_json_name(&name) else {
            continue;
        };
        // ProtoJSON null leaves the field unset.
        if value.is_null() {
            continue;
        }
        if field.is_list() {
            for item in value.as_array_mut().ok_or(Error::Invalid)? {
                if item.is_null() {
                    return Err(Error::Invalid);
                }
                adapt_value(item, &field, remaining, limits)?;
            }
        } else {
            adapt_value(&mut value, &field, remaining, limits)?;
        }
        fields.insert(name, value);
    }
    Ok(())
}

fn adapt_value(
    value: &mut Value,
    field: &FieldDescriptor,
    remaining: &mut usize,
    limits: &Limits,
) -> Result<()> {
    match field.kind() {
        Kind::Message(message) => adapt_message(value, &message, remaining, limits)?,
        Kind::Enum(_) if !value.is_i64() && !value.is_u64() => return Err(Error::Invalid),
        Kind::Bytes if matches!(field.name(), "trace_id" | "span_id" | "parent_span_id") => {
            let bytes =
                hex::decode(value.as_str().ok_or(Error::Invalid)?).map_err(|_| Error::Invalid)?;
            *value = Value::String(STANDARD.encode(bytes));
        }
        Kind::Double => {
            // Keep ProtoJSON's three special strings. A finite JSON number may
            // have a longer decimal spelling than its nearest IEEE double.
            let finite = match value {
                Value::String(s) if matches!(s.as_str(), "NaN" | "Infinity" | "-Infinity") => {
                    return Ok(())
                }
                Value::String(s) => s
                    .parse::<serde_json::Number>()
                    .ok()
                    .and_then(|n| n.as_f64()),
                Value::Number(n) => n.as_f64(),
                _ => None,
            };
            *value = Value::from(finite.filter(|n| n.is_finite()).ok_or(Error::Invalid)?);
        }
        Kind::Fixed64 | Kind::Int64 | Kind::Uint64 | Kind::Fixed32 | Kind::Int32 | Kind::Uint32 => {
            // prost-reflect accepts decimal integer strings. Preserve the exact
            // value of integral decimal/exponent notation without a float round trip.
            let text = match value {
                Value::String(s) if s.contains(['.', 'e', 'E']) => s.clone(),
                Value::Number(n) if !(n.is_i64() || n.is_u64()) => n.to_string(),
                _ => return Ok(()),
            };
            *value = Value::String(integer_notation(&text).ok_or(Error::Invalid)?);
        }
        _ => (),
    }
    Ok(())
}

fn integer_notation(text: &str) -> Option<String> {
    // Validate the JSON number grammar, including for quoted numbers.
    text.parse::<serde_json::Number>().ok()?;
    let unsigned = text.strip_prefix('-').unwrap_or(text);
    let (mantissa, exponent) = unsigned.split_once(['e', 'E']).unwrap_or((unsigned, "0"));
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = format!("{whole}{fraction}");
    let significant = digits.trim_start_matches('0');
    if significant.is_empty() {
        return Some("0".into());
    }
    let point = (significant.len() as i64 - fraction.len() as i64)
        .checked_add(exponent.parse::<i64>().ok()?)?;
    if !(1..=20).contains(&point) {
        return None;
    }
    let point = point as usize;
    if significant
        .as_bytes()
        .get(point..)
        .is_some_and(|tail| tail.iter().any(|&b| b != b'0'))
    {
        return None;
    }
    let mut result = if text.starts_with('-') {
        "-".to_owned()
    } else {
        String::new()
    };
    result.push_str(&significant[..point.min(significant.len())]);
    result.extend(std::iter::repeat_n(
        '0',
        point.saturating_sub(significant.len()),
    ));
    Some(result)
}

fn json_budget(data: &[u8], limits: &Limits) -> Result<()> {
    if data.len() > limits.decompressed_bytes {
        return Err(Error::TooLarge);
    }
    let (mut quoted, mut escaped, mut structural, mut depth) = (false, false, 0, 0i32);
    for &b in data {
        if quoted {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                quoted = false;
            }
        } else {
            match b {
                b'"' => quoted = true,
                b'{' | b'[' => {
                    depth += 1;
                    structural += 1;
                }
                b'}' | b']' => depth -= 1,
                b',' => structural += 1,
                _ => (),
            }
            if depth > limits.max_depth as i32 || structural > limits.max_fields {
                return Err(Error::TooLarge);
            }
        }
    }
    Ok(())
}
