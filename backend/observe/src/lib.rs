//! Observer P1 increment I3a: authenticated, bounded OTLP/HTTP intake for
//! logs and spans, committed through the I2 durable ingest log (`local_sync`)
//! before any acknowledgement.
//!
//! # Scope (local-only)
//!
//! This crate owns the admission boundary only. It is deliberately **not** a
//! delivery loop and **not** a sink:
//!
//! * authenticate, resolve tenant/credential/capture policy from the authority;
//! * bound connections, bodies, decompression, decode depth/time/bytes before
//!   allocation, per tenant and globally;
//! * decode OTLP logs/spans (protobuf and JSON), validate, redact by capture
//!   policy, and commit the sanitized batch to a per-signal `SqliteLog`;
//! * reply with OTLP success / partial-success / 4xx / 429 / 503 semantics.
//!
//! There is **no consumer, no adapter, no sink and no delivery** in I3a: a
//! 200 means *durably committed to the local ingest log*, never *indexed or
//! searchable*. Those follow in I3b/I4. See `docs/implementation/otlp-intake.md`.
//!
//! # Trust boundary
//!
//! Tenant, credential and capture-policy version come only from the authority.
//! No client attribute or header is ever trusted to choose a tenant.
//!
//! # Security
//!
//! * Default-deny: an unknown, malformed or revoked bearer is refused (401).
//! * Credentials are stored as SHA-256 digests; raw tokens exist only in
//!   operator-private files (mode 0600) and the one-time issue response.
//! * Redaction/capture runs before any persistence; no secret, error text or
//!   diagnostic carries raw payload bytes.

pub mod admission;
pub mod api;
pub mod authority;
pub mod capture;
mod clock;
pub mod consumer;
pub mod ingest;
mod log_read;
pub mod otlp;
pub mod otlp_json;
pub mod status;
pub mod stored;

use std::fmt;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub use authority::{
    Action, Authority, Capture, Credential, CredentialConfig, Grant, Key, TenantConfig,
};

/// Unified intake error. Every variant maps to one HTTP status; messages are
/// deliberately terse and never contain payload bytes or secrets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Error {
    /// Malformed request: undecodable body, bad headers, bad IDs.
    Invalid,
    /// Missing, malformed, unknown or revoked bearer (or guard-barred commit).
    Unauthenticated,
    /// Authenticated but not permitted for the action.
    Denied,
    /// Unknown management resource.
    Missing,
    /// Management resource already exists.
    Conflict,
    /// Body read exceeded its deadline.
    ReadTimeout,
    /// Compressed body or decoded payload over its limit.
    TooLarge,
    /// Unsupported content type or encoding.
    Media,
    /// Tenant admission or retained-byte quota exhausted (429).
    QuotaExceeded,
    /// Global admission, capacity, I/O, overload or ambiguous-commit (503).
    Unavailable,
    /// Internal error (500); the client cannot fix it.
    Internal,
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

impl Error {
    pub fn status(self) -> (u16, &'static str) {
        match self {
            Error::Invalid => (400, "invalid_request"),
            Error::Unauthenticated => (401, "denied"),
            Error::Denied => (403, "denied"),
            Error::Missing => (404, "not_found"),
            Error::Conflict => (409, "conflict"),
            Error::ReadTimeout => (408, "body_timeout"),
            Error::TooLarge => (413, "request_limit"),
            Error::Media => (415, "unsupported_media"),
            Error::QuotaExceeded => (429, "capacity"),
            Error::Unavailable => (503, "unavailable"),
            Error::Internal => (500, "internal_error"),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self)
    }
}

impl std::error::Error for Error {}

impl From<rusqlite::Error> for Error {
    fn from(_: rusqlite::Error) -> Self {
        Error::Internal
    }
}

impl From<std::io::Error> for Error {
    fn from(_: std::io::Error) -> Self {
        Error::Internal
    }
}

/// Current wall-clock time as nanoseconds since the Unix epoch.
pub fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Per-signal sink visibility contract reported by `GET /v1/status`.
///
/// `queryable` is only ever claimed when a **configured synthetic consumer**
/// carries an **explicit** synchronous-visibility declaration. A missing
/// consumer, an unknown adapter, or a mere URL is [`VisibilityContract::Unknown`]:
/// the endpoint then reports `queryable: null` and `queryable_basis: "unknown"`
/// and asserts nothing about when (or whether) a settled row becomes visible.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VisibilityContract {
    /// No consumer, an unknown adapter, or a bare URL: nothing is asserted
    /// about sink visibility.
    #[default]
    Unknown,
    /// The configured synthetic sink declares synchronous visibility: it
    /// commits before replying 200, so a settled row is visible once indexed.
    AdapterDeclaredSyncVisible,
}

/// Intake configuration: decode limits, redaction, quotas and admission
/// budgets. Defaults are the plan §4 starting proposals (local-only).
#[derive(Debug, Clone)]
pub struct Config {
    pub limits: otlp::Limits,
    pub redaction: capture::RedactionConfig,
    /// Retained-byte quota per tenant (None = unbounded). Enforced by the log.
    pub tenant_byte_quota: Option<u64>,
    /// Retained-byte quota across tenants (None = unbounded). Enforced by the log.
    pub global_byte_quota: Option<u64>,
    /// Maximum concurrent connections (pre-auth, global).
    pub max_connections: usize,
    /// Maximum concurrent decoders (bounded decode work).
    pub max_decoders: usize,
    /// Maximum concurrent durable commits **per signal**. The two signals get
    /// independent capacity so a stalled writer on one never blocks the other.
    pub commit_concurrency: usize,
    /// Maximum concurrent management revocations. Bounds the blocking work a
    /// stalled writer can make pending, so repeated revoke retries cannot pin
    /// the shared blocking pool.
    pub revoke_concurrency: usize,
    /// Maximum concurrent `GET /v1/status` snapshots. Each snapshot uses one
    /// independent read-only connection (never the writer) and is refused with
    /// 503 when the bound is saturated, so a status flood can never exhaust the
    /// blocking pool or stall ingestion.
    pub status_concurrency: usize,
    /// Per-signal sink visibility declaration for `GET /v1/status`. `Unknown`
    /// (the default) means no consumer, an unknown adapter, or a bare URL:
    /// `queryable` is `null` and `queryable_basis` is `"unknown"`. Only an
    /// explicit `AdapterDeclaredSyncVisible` declaration claims `queryable ==
    /// indexed`.
    pub logs_sink_visibility: VisibilityContract,
    pub spans_sink_visibility: VisibilityContract,
    /// Tokio async worker threads for the service runtime.
    pub worker_threads: usize,
    /// Global admission: concurrent requests and in-flight bytes.
    pub admission_global_requests: usize,
    pub admission_global_bytes: usize,
    /// Per-tenant admission: concurrent requests and in-flight bytes.
    pub admission_tenant_requests: usize,
    pub admission_tenant_bytes: usize,
    /// Absolute body-read deadline.
    pub body_timeout: Duration,
    /// Span acceptance window in nanoseconds: accepted spans must start within
    /// `[now - span_window_ns, now + 600s]`. `None` accepts any positive,
    /// monotonic span timestamp — the opt-in used by the synthetic P1
    /// benchmark fixtures, which use seed-derived timestamps rather than wall
    /// clock. Production default keeps the realtime window.
    pub span_window_ns: Option<u64>,
    /// Unix socket of the private backend for the draft reads of log metadata, in a
    /// directory that only the operator can enter. `None`, the default: there are no such
    /// routes.
    pub log_read_socket: Option<PathBuf>,
    /// How long a reference from such a query can be fetched.
    pub log_reference_ttl: Duration,
}

impl Config {
    /// Blocking-pool size for the service runtime.
    ///
    /// A request uses the blocking pool one stage at a time — authorize, decode,
    /// durable append — never more than one slot at once, and the connection
    /// semaphore caps in-flight requests at [`Config::max_connections`]. That
    /// base is enough on its own; the extra per-signal commit permits and
    /// decoder slots are explicit headroom so a stalled writer can never pin
    /// the pool and starve the other signal or authorization.
    pub fn max_blocking_threads(&self) -> usize {
        self.max_connections
            .saturating_add(2 * self.commit_concurrency)
            .saturating_add(self.max_decoders)
    }
}

/// Build the Tokio runtime used by `serve`, sized from [`Config`] so the
/// blocking pool can never be exhausted by committed-but-blocked appends.
/// Shared with tests so they exercise the exact same runtime shape as the
/// binary.
pub fn build_runtime(cfg: &Config) -> Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(cfg.worker_threads)
        .max_blocking_threads(cfg.max_blocking_threads())
        .enable_all()
        .build()
        .map_err(|_| Error::Internal)
}

impl Default for Config {
    fn default() -> Self {
        Self {
            limits: otlp::Limits::default(),
            redaction: capture::RedactionConfig::default(),
            tenant_byte_quota: Some(64 * 1024 * 1024),
            global_byte_quota: Some(256 * 1024 * 1024),
            max_connections: 32,
            max_decoders: 4,
            commit_concurrency: 8,
            revoke_concurrency: 1,
            status_concurrency: 4,
            logs_sink_visibility: VisibilityContract::Unknown,
            spans_sink_visibility: VisibilityContract::Unknown,
            worker_threads: 4,
            admission_global_requests: 64,
            admission_global_bytes: 128 * 1024 * 1024,
            admission_tenant_requests: 16,
            admission_tenant_bytes: 32 * 1024 * 1024,
            body_timeout: Duration::from_secs(2),
            span_window_ns: Some(48 * 3_600 * 1_000_000_000),
            log_read_socket: None,
            log_reference_ttl: Duration::from_secs(300),
        }
    }
}
