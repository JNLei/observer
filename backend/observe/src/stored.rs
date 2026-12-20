//! Versioned, self-describing stored-batch envelope.
//!
//! The payload committed to the ingest log is this envelope: a format version,
//! the signal tag, the rejected-record count, a per-accepted-record capture
//! status, and the sanitized/redacted OTLP request protobuf. The ingest-log
//! layer independently stores tenant, credential, policy version, batch id,
//! ingest time, `n` and a SHA-256 over this payload.
//!
//! Record IDs are **derived**, not stored: `batch_id + ordinal`, where the
//! ingest-log assigns `batch_id` before commit and `ordinal` is the index of
//! the record inside the sanitized request. Replay therefore reuses the same
//! stable ID without a stored per-record ID column.

/// Envelope format version.
pub const FORMAT_VERSION: u32 = 1;
/// Signal tag for log batches.
pub const SIGNAL_LOGS: u8 = 1;
/// Signal tag for span batches.
pub const SIGNAL_SPANS: u8 = 2;

/// Per-record capture status, one byte per accepted record, ordered by
/// ordinal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum CaptureStatus {
    /// Full capture, no redaction applied.
    Captured = 0,
    /// Full capture, one or more blocked values replaced.
    Redacted = 1,
    /// Metadata-only capture; content withheld by policy.
    Withheld = 2,
}

impl CaptureStatus {
    fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(CaptureStatus::Captured),
            1 => Some(CaptureStatus::Redacted),
            2 => Some(CaptureStatus::Withheld),
            _ => None,
        }
    }
}

/// A decoded stored batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredBatch {
    pub signal: u8,
    pub rejected: u64,
    pub capture: Vec<CaptureStatus>,
    /// Sanitized (captured + redacted) OTLP request protobuf.
    pub request: Vec<u8>,
}

/// Decode error (distinct from intake [`crate::Error`]; a corrupt stored batch
/// is a storage problem, not a client problem).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DecodeError {
    Truncated,
    BadVersion,
    BadSignal,
    BadCapture,
    BadLength,
}

impl std::fmt::Display for DecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for DecodeError {}

fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn get_u32(data: &[u8], at: &mut usize) -> Result<u32, DecodeError> {
    let end = at.checked_add(4).ok_or(DecodeError::Truncated)?;
    let bytes: [u8; 4] = data
        .get(*at..end)
        .ok_or(DecodeError::Truncated)?
        .try_into()
        .unwrap();
    *at = end;
    Ok(u32::from_le_bytes(bytes))
}

fn get_u64(data: &[u8], at: &mut usize) -> Result<u64, DecodeError> {
    let end = at.checked_add(8).ok_or(DecodeError::Truncated)?;
    let bytes: [u8; 8] = data
        .get(*at..end)
        .ok_or(DecodeError::Truncated)?
        .try_into()
        .unwrap();
    *at = end;
    Ok(u64::from_le_bytes(bytes))
}

pub fn encode(b: &StoredBatch) -> Vec<u8> {
    let mut out = Vec::with_capacity(32 + b.capture.len() + b.request.len());
    put_u32(&mut out, FORMAT_VERSION);
    out.push(b.signal);
    put_u64(&mut out, b.rejected);
    put_u32(&mut out, b.capture.len() as u32);
    for c in &b.capture {
        out.push(*c as u8);
    }
    put_u64(&mut out, b.request.len() as u64);
    out.extend_from_slice(&b.request);
    out
}

pub fn decode(data: &[u8]) -> Result<StoredBatch, DecodeError> {
    let mut at = 0usize;
    let version = get_u32(data, &mut at)?;
    if version != FORMAT_VERSION {
        return Err(DecodeError::BadVersion);
    }
    let signal = *data.get(at).ok_or(DecodeError::Truncated)?;
    at += 1;
    if signal != SIGNAL_LOGS && signal != SIGNAL_SPANS {
        return Err(DecodeError::BadSignal);
    }
    let rejected = get_u64(data, &mut at)?;
    let capture_len = get_u32(data, &mut at)? as usize;
    if capture_len > data.len().saturating_sub(at) {
        return Err(DecodeError::BadLength);
    }
    let mut capture = Vec::with_capacity(capture_len);
    for _ in 0..capture_len {
        let v = *data.get(at).ok_or(DecodeError::Truncated)?;
        at += 1;
        capture.push(CaptureStatus::from_u8(v).ok_or(DecodeError::BadCapture)?);
    }
    let request_len = get_u64(data, &mut at)? as usize;
    if request_len != data.len().saturating_sub(at) {
        return Err(DecodeError::BadLength);
    }
    let request = data[at..].to_vec();
    Ok(StoredBatch {
        signal,
        rejected,
        capture,
        request,
    })
}

/// Replay-stable record id: `batch_id` (16 bytes, hex) + ordinal.
pub fn record_id(batch_id: &[u8; 16], ordinal: u64) -> String {
    format!("{}-{ordinal}", hex::encode(batch_id))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(b: &StoredBatch) {
        let enc = encode(b);
        let dec = decode(&enc).unwrap();
        assert_eq!(&dec, b);
    }

    #[test]
    fn roundtrip_logs() {
        roundtrip(&StoredBatch {
            signal: SIGNAL_LOGS,
            rejected: 0,
            capture: vec![CaptureStatus::Captured, CaptureStatus::Withheld],
            request: vec![1, 2, 3],
        });
    }

    #[test]
    fn roundtrip_spans_with_rejected() {
        roundtrip(&StoredBatch {
            signal: SIGNAL_SPANS,
            rejected: 7,
            capture: vec![CaptureStatus::Redacted],
            request: vec![],
        });
    }

    #[test]
    fn rejects_corruption() {
        let b = StoredBatch {
            signal: SIGNAL_LOGS,
            rejected: 0,
            capture: vec![CaptureStatus::Captured],
            request: vec![9, 9],
        };
        let mut enc = encode(&b);
        enc[0] ^= 0xff; // corrupt version
        assert_eq!(decode(&enc), Err(DecodeError::BadVersion));
        let enc = encode(&b);
        assert_eq!(decode(&enc[..enc.len() - 1]), Err(DecodeError::BadLength));
    }

    #[test]
    fn record_id_is_stable() {
        let id = [7u8; 16];
        assert_eq!(record_id(&id, 0), format!("{}-0", "07".repeat(16)));
        assert_eq!(record_id(&id, 3), format!("{}-3", "07".repeat(16)));
    }
}
