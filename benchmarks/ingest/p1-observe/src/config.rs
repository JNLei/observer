//! The driver's JSON config: strict, bounded and loopback-only.
//!
//! Parsing is pure. Every field starts from `Config::default()` or
//! `ConsumerConfig::default()`, and anything this module does not understand is
//! an error: unknown or duplicate keys, arrays, `null` in place of a value, a
//! setting that would be ignored, or a fault the build cannot perform.
//!
//! Errors name the field, never its value.

use observer_ingest_log::failpoint::{Failpoint, FailpointConfig};
use observer_observe::{
    capture::RedactionConfig,
    consumer::{AttemptAccounting, ConsumerConfig, Signal},
    Config, VisibilityContract,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use std::{io::Read, net::SocketAddr, path::Path, path::PathBuf, time::Duration};

pub const MAX_CONFIG_BYTES: u64 = 16 * 1024;
const MAX_QUOTA_BYTES: u64 = 1 << 30;
const MAX_TIMEOUT_MS: u64 = 60_000;
const MAX_SAMPLER_MS: u64 = 1_000;
const DEFAULT_SAMPLER_MS: u64 = 5;
const MAX_TRIGGER: u64 = 1_000_000;

/// What this binary was built with.
#[derive(Debug, Clone, Copy)]
pub struct Features {
    pub failpoints: bool,
    pub test_mutants: bool,
}

impl Features {
    pub const BUILT: Features = Features {
        failpoints: cfg!(feature = "failpoints"),
        test_mutants: cfg!(feature = "test-mutants"),
    };
}

/// The validated, effective settings of one run.
pub struct Settings {
    pub intake: Config,
    /// In `[logs, traces]` order, configured signals only.
    pub consumers: Vec<Consumer>,
    pub sampler: Duration,
    pub failpoint: Option<FailpointPlan>,
    pub mutant: Option<&'static str>,
}

pub struct Consumer {
    pub signal: Signal,
    pub url: String,
    pub cfg: ConsumerConfig,
}

#[derive(Debug, Clone)]
pub struct FailpointPlan {
    pub signal: Signal,
    point: Failpoint,
    at: Option<u64>,
    first_n: Option<u64>,
    pub barrier_dir: Option<PathBuf>,
}

impl FailpointPlan {
    pub fn config(&self) -> FailpointConfig {
        let cfg = match self.first_n {
            Some(n) => FailpointConfig::first_n(self.point, n),
            None => FailpointConfig::at(self.point, self.at.unwrap_or(1)),
        };
        match &self.barrier_dir {
            Some(dir) => cfg.with_barrier(dir.clone()),
            None => cfg,
        }
    }
}

/// The wire and config name of a signal. The library calls traces `spans`.
pub fn signal_name(signal: Signal) -> &'static str {
    match signal {
        Signal::Logs => "logs",
        Signal::Spans => "traces",
    }
}

// ---------------------------------------------------------------------------
// Addresses
// ---------------------------------------------------------------------------

/// `127.0.0.1:<port>` in its canonical spelling and nothing else: no names, no
/// other loopback address, no IPv6.
fn loopback_v4(text: &str, what: &str) -> Result<SocketAddr, String> {
    match text.parse::<SocketAddr>() {
        Ok(addr) if addr.ip() == std::net::Ipv4Addr::LOCALHOST && addr.to_string() == text => {
            Ok(addr)
        }
        _ => Err(format!("{what} must be 127.0.0.1:<port>")),
    }
}

/// The intake address. Port 0 asks for a free port, printed on `LISTENING`.
pub fn listen_addr(text: &str) -> Result<SocketAddr, String> {
    loopback_v4(text, "--listen")
}

fn probe_addr(text: &str, what: &str) -> Result<SocketAddr, String> {
    let addr = loopback_v4(text, what)?;
    if addr.port() == 0 {
        return Err(format!("{what} needs a port"));
    }
    Ok(addr)
}

/// A sink URL is exactly `http://127.0.0.1:<port><signal path>`.
///
/// The consumer's own parser is more lenient: it accepts `localhost`, takes any
/// path or query, and falls back to port 4318 when the port does not fit in
/// `u16`. So the URL is compared with its one canonical spelling instead of
/// being parsed, which leaves no room for userinfo, another host or a redirect
/// target.
fn sink_url(text: &str, signal: Signal) -> Result<(), String> {
    let port = text
        .strip_prefix("http://127.0.0.1:")
        .and_then(|rest| rest.strip_suffix(signal.path()))
        .and_then(|port| port.parse::<u16>().ok())
        .filter(|port| *port != 0);
    match port {
        Some(port) if text == format!("http://127.0.0.1:{port}{}", signal.path()) => Ok(()),
        _ => Err(format!(
            "consumers.{}.url must be http://127.0.0.1:<port>{}",
            signal_name(signal),
            signal.path()
        )),
    }
}

// ---------------------------------------------------------------------------
// Document shape
// ---------------------------------------------------------------------------

/// An absent key keeps the default. `null` is refused, so it can never be read
/// as "unbounded" or "off".
fn given<'de, D: Deserializer<'de>, T: Deserialize<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    #[serde(default, deserialize_with = "given")]
    intake: Option<IntakeDoc>,
    #[serde(default, deserialize_with = "given")]
    consumers: Option<ConsumersDoc>,
    #[serde(default, deserialize_with = "given")]
    attempt_sampler_ms: Option<u64>,
    #[serde(default)]
    failpoint: Option<FailpointDoc>,
    #[serde(default)]
    mutant: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct IntakeDoc {
    #[serde(default, deserialize_with = "given")]
    tenant_byte_quota: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    global_byte_quota: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    synthetic_spans: Option<bool>,
    #[serde(default, deserialize_with = "given")]
    no_redact: Option<bool>,
    #[serde(default, deserialize_with = "given")]
    visibility: Option<VisibilityDoc>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct VisibilityDoc {
    #[serde(default, deserialize_with = "given")]
    logs: Option<String>,
    #[serde(default, deserialize_with = "given")]
    traces: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct ConsumersDoc {
    #[serde(default, deserialize_with = "given")]
    logs: Option<ConsumerDoc>,
    #[serde(default, deserialize_with = "given")]
    traces: Option<ConsumerDoc>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ConsumerDoc {
    url: String,
    #[serde(default, deserialize_with = "given")]
    probe: Option<String>,
    #[serde(default, deserialize_with = "given")]
    stamp_identity: Option<bool>,
    #[serde(default, deserialize_with = "given")]
    request_timeout_ms: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    backoff_min_ms: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    backoff_max_ms: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    probe_timeout_ms: Option<u64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FailpointDoc {
    signal: String,
    name: String,
    #[serde(default, deserialize_with = "given")]
    at: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    first_n: Option<u64>,
    #[serde(default, deserialize_with = "given")]
    barrier_dir: Option<PathBuf>,
}

// ---------------------------------------------------------------------------
// Reading and validation
// ---------------------------------------------------------------------------

/// Read at most [`MAX_CONFIG_BYTES`] of a regular file.
pub fn read_bounded(path: &Path) -> Result<Vec<u8>, String> {
    let unreadable = |_| "cannot read the config file".to_string();
    if !std::fs::metadata(path).map_err(unreadable)?.is_file() {
        return Err("the config is not a regular file".into());
    }
    let mut bytes = Vec::new();
    std::fs::File::open(path)
        .map_err(unreadable)?
        .take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() as u64 > MAX_CONFIG_BYTES {
        return Err(format!("the config is over {MAX_CONFIG_BYTES} bytes"));
    }
    Ok(bytes)
}

fn has_array(value: &Value) -> bool {
    match value {
        Value::Array(_) => true,
        Value::Object(map) => map.values().any(has_array),
        _ => false,
    }
}

fn document(bytes: &[u8]) -> Result<Document, String> {
    // A parser message can quote the input, so only the position is reported.
    let at = |e: serde_json::Error| {
        format!(
            "invalid config at line {} column {}: bad JSON, or an unknown, duplicate, missing or mistyped key",
            e.line(),
            e.column()
        )
    };
    // Serde also reads a struct from an array in field order, so `[]` would
    // pass as an all-default config.
    let shape: Value = serde_json::from_slice(bytes).map_err(at)?;
    if !shape.is_object() || has_array(&shape) {
        return Err("the config is a JSON object and holds no arrays".into());
    }
    // Typed from the bytes, not from `shape`, which has already dropped
    // duplicate keys.
    serde_json::from_slice(bytes).map_err(at)
}

fn within(value: u64, max: u64, what: &str) -> Result<u64, String> {
    if (1..=max).contains(&value) {
        Ok(value)
    } else {
        Err(format!("{what} must be 1..={max}"))
    }
}

fn millis(value: Option<u64>, default: Duration, what: &str) -> Result<Duration, String> {
    match value {
        Some(ms) => within(ms, MAX_TIMEOUT_MS, what).map(Duration::from_millis),
        None => Ok(default),
    }
}

fn visibility(value: Option<&str>, consumer: bool, what: &str) -> Result<bool, String> {
    match value {
        None => Ok(false),
        Some(_) if !consumer => Err(format!("{what} needs that signal's consumer")),
        Some("sync") => Ok(true),
        Some(_) => Err(format!("{what} must be \"sync\"")),
    }
}

fn consumer(signal: Signal, doc: ConsumerDoc) -> Result<Consumer, String> {
    let name = signal_name(signal);
    let what = |field: &str| format!("consumers.{name}.{field}");
    sink_url(&doc.url, signal)?;
    let mut cfg = ConsumerConfig::default();
    if let Some(stamp) = doc.stamp_identity {
        cfg.stamp_identity = stamp;
    }
    cfg.request_timeout = millis(
        doc.request_timeout_ms,
        cfg.request_timeout,
        &what("request_timeout_ms"),
    )?;
    cfg.backoff_min = millis(doc.backoff_min_ms, cfg.backoff_min, &what("backoff_min_ms"))?;
    cfg.backoff_max = millis(doc.backoff_max_ms, cfg.backoff_max, &what("backoff_max_ms"))?;
    if cfg.backoff_min > cfg.backoff_max {
        return Err(format!("consumers.{name}: backoff_min is over backoff_max"));
    }
    match doc.probe {
        Some(probe) => {
            cfg.attempt_accounting = AttemptAccounting::Probe {
                probe_addr: probe_addr(&probe, &what("probe"))?,
            };
        }
        None if doc.probe_timeout_ms.is_some() => {
            return Err(format!("{} needs probe", what("probe_timeout_ms")));
        }
        None => {}
    }
    cfg.probe_timeout = millis(
        doc.probe_timeout_ms,
        cfg.probe_timeout,
        &what("probe_timeout_ms"),
    )?;
    Ok(Consumer {
        signal,
        url: doc.url,
        cfg,
    })
}

fn failpoint(doc: FailpointDoc, features: Features) -> Result<FailpointPlan, String> {
    if !features.failpoints {
        return Err("failpoint needs a build with the failpoints feature".into());
    }
    let signal = match doc.signal.as_str() {
        "logs" => Signal::Logs,
        "traces" => Signal::Spans,
        _ => return Err("failpoint.signal must be logs or traces".into()),
    };
    let point = Failpoint::from_name(&doc.name).ok_or("failpoint.name is not a failpoint")?;
    let at = match (doc.at, doc.first_n) {
        (Some(at), None) => Some(within(at, MAX_TRIGGER, "failpoint.at")?),
        (None, Some(n)) => {
            within(n, MAX_TRIGGER, "failpoint.first_n")?;
            None
        }
        _ => return Err("failpoint needs exactly one of at and first_n".into()),
    };
    // A pause without a barrier blocks a writer and tells nobody; an injected
    // error never reads one.
    if point.is_pause() {
        if doc.first_n.is_some() {
            return Err("failpoint.first_n is for injected errors, not pauses".into());
        }
        if !doc.barrier_dir.as_ref().is_some_and(|d| d.is_absolute()) {
            return Err("failpoint.barrier_dir must be an absolute path for a pause".into());
        }
    } else if doc.barrier_dir.is_some() {
        return Err("failpoint.barrier_dir is for pauses only".into());
    }
    Ok(FailpointPlan {
        signal,
        point,
        at,
        first_n: doc.first_n,
        barrier_dir: doc.barrier_dir,
    })
}

#[cfg(feature = "test-mutants")]
fn set_mutant(consumers: &mut [Consumer], name: &str) -> Result<&'static str, String> {
    use observer_observe::consumer::Mutant;
    let (mutant, name) = match name {
        "never_release" => (Mutant::NeverRelease, "never_release"),
        "release_on_timeout" => (Mutant::ReleaseOnTimeout, "release_on_timeout"),
        "unknown_as_terminal" => (Mutant::UnknownAsTerminal, "unknown_as_terminal"),
        "ignore_prior_intents" => (Mutant::IgnorePriorIntents, "ignore_prior_intents"),
        _ => return Err("mutant is not a mutant".into()),
    };
    for consumer in consumers {
        consumer.cfg.mutant = mutant;
    }
    Ok(name)
}

#[cfg(not(feature = "test-mutants"))]
fn set_mutant(_: &mut [Consumer], _: &str) -> Result<&'static str, String> {
    Err("mutant needs a build with the test-mutants feature".into())
}

/// Validate a config document against what this build can do. No I/O.
pub fn parse(bytes: &[u8], features: Features) -> Result<Settings, String> {
    let doc = document(bytes)?;
    let consumer_docs = doc.consumers.unwrap_or_default();
    let has_logs = consumer_docs.logs.is_some();
    let has_traces = consumer_docs.traces.is_some();

    let intake_doc = doc.intake.unwrap_or_default();
    let mut intake = Config::default();
    if let Some(q) = intake_doc.tenant_byte_quota {
        intake.tenant_byte_quota = Some(within(q, MAX_QUOTA_BYTES, "intake.tenant_byte_quota")?);
    }
    if let Some(q) = intake_doc.global_byte_quota {
        intake.global_byte_quota = Some(within(q, MAX_QUOTA_BYTES, "intake.global_byte_quota")?);
    }
    if intake_doc.synthetic_spans == Some(true) {
        intake.span_window_ns = None;
    }
    if intake_doc.no_redact == Some(true) {
        intake.redaction = RedactionConfig {
            blocked_substrings: Vec::new(),
        };
    }
    let visible = intake_doc.visibility.unwrap_or_default();
    if visibility(visible.logs.as_deref(), has_logs, "intake.visibility.logs")? {
        intake.logs_sink_visibility = VisibilityContract::AdapterDeclaredSyncVisible;
    }
    if visibility(
        visible.traces.as_deref(),
        has_traces,
        "intake.visibility.traces",
    )? {
        intake.spans_sink_visibility = VisibilityContract::AdapterDeclaredSyncVisible;
    }

    let mut consumers = Vec::new();
    for (signal, doc) in [
        (Signal::Logs, consumer_docs.logs),
        (Signal::Spans, consumer_docs.traces),
    ] {
        if let Some(doc) = doc {
            consumers.push(consumer(signal, doc)?);
        }
    }

    let sampler = match doc.attempt_sampler_ms {
        Some(ms) => within(ms, MAX_SAMPLER_MS, "attempt_sampler_ms")?,
        None => DEFAULT_SAMPLER_MS,
    };
    let failpoint = doc.failpoint.map(|f| failpoint(f, features)).transpose()?;
    let mutant = match doc.mutant {
        None => None,
        Some(_) if !features.test_mutants => {
            return Err("mutant needs a build with the test-mutants feature".into());
        }
        // Mutants act on probe accounting only; elsewhere one does nothing.
        Some(_)
            if consumers.is_empty()
                || consumers
                    .iter()
                    .any(|c| c.cfg.attempt_accounting == AttemptAccounting::Legacy) =>
        {
            return Err("mutant needs probe on every configured consumer".into());
        }
        Some(name) => Some(set_mutant(&mut consumers, &name)?),
    };

    Ok(Settings {
        intake,
        consumers,
        sampler: Duration::from_millis(sampler),
        failpoint,
        mutant,
    })
}

// ---------------------------------------------------------------------------
// Effective config, as recorded in the evidence
// ---------------------------------------------------------------------------

fn ms(d: Duration) -> u64 {
    d.as_millis() as u64
}

fn intake_json(cfg: &Config) -> Value {
    // Exhaustive, so a new library field cannot go unrecorded.
    let Config {
        limits,
        redaction,
        tenant_byte_quota,
        global_byte_quota,
        max_connections,
        max_decoders,
        commit_concurrency,
        revoke_concurrency,
        status_concurrency,
        logs_sink_visibility,
        spans_sink_visibility,
        worker_threads,
        admission_global_requests,
        admission_global_bytes,
        admission_tenant_requests,
        admission_tenant_bytes,
        body_timeout,
        span_window_ns,
        log_read_socket,
        log_reference_ttl,
    } = cfg;
    json!({
        "limits": {
            "compressed_bytes": limits.compressed_bytes,
            "decompressed_bytes": limits.decompressed_bytes,
            "max_records": limits.max_records,
            "max_fields": limits.max_fields,
            "max_depth": limits.max_depth,
        },
        "redaction_substrings": redaction.blocked_substrings.len(),
        "tenant_byte_quota": tenant_byte_quota,
        "global_byte_quota": global_byte_quota,
        "max_connections": max_connections,
        "max_decoders": max_decoders,
        "commit_concurrency": commit_concurrency,
        "revoke_concurrency": revoke_concurrency,
        "status_concurrency": status_concurrency,
        "logs_sink_visibility": format!("{logs_sink_visibility:?}"),
        "spans_sink_visibility": format!("{spans_sink_visibility:?}"),
        "worker_threads": worker_threads,
        "admission_global_requests": admission_global_requests,
        "admission_global_bytes": admission_global_bytes,
        "admission_tenant_requests": admission_tenant_requests,
        "admission_tenant_bytes": admission_tenant_bytes,
        "body_timeout_ms": ms(*body_timeout),
        "span_window_ns": span_window_ns,
        "log_read_socket": log_read_socket,
        "log_reference_ttl_ms": ms(*log_reference_ttl),
    })
}

/// `mutant` is compiled in only with `test-mutants`, so this cannot
/// destructure; a test holds the keys to the library's `Debug` fields.
fn consumer_json(consumer: &Consumer) -> Value {
    let cfg = &consumer.cfg;
    let (accounting, probe) = match cfg.attempt_accounting {
        AttemptAccounting::Legacy => ("legacy", None),
        AttemptAccounting::Probe { probe_addr } => ("probe", Some(probe_addr.to_string())),
    };
    json!({
        "url": consumer.url,
        "attempt_accounting": accounting,
        "probe": probe,
        "read_page_bytes": cfg.read_page_bytes,
        "poll_interval_ms": ms(cfg.poll_interval),
        "backoff_min_ms": ms(cfg.backoff_min),
        "backoff_max_ms": ms(cfg.backoff_max),
        "request_timeout_ms": ms(cfg.request_timeout),
        "stamp_identity": cfg.stamp_identity,
        "max_response_bytes": cfg.max_response_bytes,
        "pending_settle_max": cfg.pending_settle_max,
        "max_poison_attempts": cfg.max_poison_attempts,
        "max_in_flight": cfg.max_in_flight,
        "live_share_den": cfg.live_share_den,
        "loop_latency_ms": ms(cfg.loop_latency),
        "orphan_max": cfg.orphan_max,
        "orphan_per_tenant_max": cfg.orphan_per_tenant_max,
        "probe_timeout_ms": ms(cfg.probe_timeout),
    })
}

impl Settings {
    pub fn to_json(&self) -> Value {
        let consumers: serde_json::Map<String, Value> = self
            .consumers
            .iter()
            .map(|c| (signal_name(c.signal).to_string(), consumer_json(c)))
            .collect();
        let failpoint = self.failpoint.as_ref().map(|f| {
            json!({
                "signal": signal_name(f.signal),
                "name": f.point.name(),
                "at": f.at,
                "first_n": f.first_n,
                "barrier_dir": f.barrier_dir,
            })
        });
        json!({
            "intake": intake_json(&self.intake),
            "consumers": consumers,
            "attempt_sampler_ms": ms(self.sampler),
            "failpoint": failpoint,
            "mutant": self.mutant,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PLAIN: Features = Features {
        failpoints: false,
        test_mutants: false,
    };
    const FAULT: Features = Features {
        failpoints: true,
        test_mutants: true,
    };
    const LOGS: &str = "http://127.0.0.1:4320/v1/logs";

    fn refused(text: &str, features: Features) -> String {
        match parse(text.as_bytes(), features) {
            Ok(_) => panic!("accepted {text}"),
            Err(e) => e,
        }
    }

    fn with_logs(extra: &str) -> String {
        format!(r#"{{"consumers":{{"logs":{{"url":"{LOGS}"{extra}}}}}}}"#)
    }

    #[test]
    fn an_empty_config_is_the_library_default() {
        for text in [
            "{}",
            r#"{"intake":{},"consumers":{},"mutant":null,"failpoint":null}"#,
        ] {
            let s = parse(text.as_bytes(), PLAIN).unwrap();
            assert_eq!(
                format!("{:?}", s.intake),
                format!("{:?}", Config::default())
            );
            assert!(s.consumers.is_empty() && s.failpoint.is_none() && s.mutant.is_none());
            assert_eq!(s.sampler, Duration::from_millis(5));
        }
        let off = r#"{"intake":{"synthetic_spans":false,"no_redact":false}}"#;
        let s = parse(off.as_bytes(), PLAIN).unwrap();
        assert_eq!(
            format!("{:?}", s.intake),
            format!("{:?}", Config::default())
        );
    }

    #[test]
    fn a_url_alone_is_the_default_legacy_consumer() {
        let s = parse(with_logs("").as_bytes(), PLAIN).unwrap();
        assert_eq!(
            format!("{:?}", s.consumers[0].cfg),
            format!("{:?}", ConsumerConfig::default())
        );
        assert_eq!(
            format!("{:?}", s.intake),
            format!("{:?}", Config::default()),
            "a consumer declares no visibility by itself"
        );
    }

    #[test]
    fn explicit_settings_change_only_what_they_name() {
        let text = r#"{
            "intake": {"tenant_byte_quota": 262144, "global_byte_quota": 524288,
                       "synthetic_spans": true, "no_redact": true,
                       "visibility": {"logs": "sync", "traces": "sync"}},
            "consumers": {
              "logs": {"url": "http://127.0.0.1:4320/v1/logs", "probe": "127.0.0.1:4321",
                       "stamp_identity": true, "request_timeout_ms": 250,
                       "backoff_min_ms": 10, "backoff_max_ms": 200, "probe_timeout_ms": 300},
              "traces": {"url": "http://127.0.0.1:4322/v1/traces"}},
            "attempt_sampler_ms": 7}"#;
        let s = parse(text.as_bytes(), PLAIN).unwrap();
        let mut intake = Config {
            tenant_byte_quota: Some(262_144),
            global_byte_quota: Some(524_288),
            span_window_ns: None,
            redaction: RedactionConfig {
                blocked_substrings: Vec::new(),
            },
            logs_sink_visibility: VisibilityContract::AdapterDeclaredSyncVisible,
            ..Config::default()
        };
        intake.spans_sink_visibility = VisibilityContract::AdapterDeclaredSyncVisible;
        assert_eq!(format!("{:?}", s.intake), format!("{intake:?}"));
        let logs = ConsumerConfig {
            attempt_accounting: AttemptAccounting::Probe {
                probe_addr: "127.0.0.1:4321".parse().unwrap(),
            },
            stamp_identity: true,
            request_timeout: Duration::from_millis(250),
            backoff_min: Duration::from_millis(10),
            backoff_max: Duration::from_millis(200),
            probe_timeout: Duration::from_millis(300),
            ..ConsumerConfig::default()
        };
        assert_eq!(format!("{:?}", s.consumers[0].cfg), format!("{logs:?}"));
        assert_eq!(s.consumers[1].signal, Signal::Spans);
        assert_eq!(
            format!("{:?}", s.consumers[1].cfg),
            format!("{:?}", ConsumerConfig::default())
        );
        assert_eq!(s.sampler, Duration::from_millis(7));
        let echo = s.to_json();
        assert_eq!(echo["consumers"]["logs"]["attempt_accounting"], "probe");
        assert_eq!(echo["consumers"]["traces"]["attempt_accounting"], "legacy");
        assert_eq!(echo["intake"]["tenant_byte_quota"], 262_144);
    }

    #[test]
    fn the_recorded_consumer_config_names_every_library_field() {
        let s = parse(with_logs("").as_bytes(), PLAIN).unwrap();
        let echo = consumer_json(&s.consumers[0]);
        let debug = format!("{:#?}", ConsumerConfig::default());
        let fields: Vec<&str> = debug
            .lines()
            .filter_map(|l| l.strip_prefix("    "))
            .filter(|l| !l.starts_with(' '))
            .filter_map(|l| l.split_once(':'))
            .map(|(name, _)| name)
            .collect();
        assert!(fields.len() >= 15, "parsed too few fields: {fields:?}");
        for name in fields {
            if name == "mutant" {
                continue; // recorded once, at the top level
            }
            let key = [name.to_string(), format!("{name}_ms")];
            assert!(key.iter().any(|k| echo.get(k).is_some()), "{name} missing");
        }
    }

    #[test]
    fn only_the_canonical_loopback_sink_url_is_accepted() {
        for url in [
            "http://127.0.0.1/v1/logs",
            "http://127.0.0.1:0/v1/logs",
            "http://127.0.0.1:080/v1/logs",
            "http://127.0.0.1:+80/v1/logs",
            "http://127.0.0.1:65536/v1/logs",
            "http://127.0.0.1:99999/v1/logs",
            "http://127.0.0.1:4320/v1/traces",
            "http://127.0.0.1:4320/v1/logs/",
            "http://127.0.0.1:4320/v1/logs?to=http://example.com",
            "http://127.0.0.1:4320/v1/logs#x",
            "http://127.0.0.1:4320/x/../v1/logs",
            "http://127.0.0.1:4320",
            "http://localhost:4320/v1/logs",
            "http://127.0.0.2:4320/v1/logs",
            "http://127.1:4320/v1/logs",
            "http://[::1]:4320/v1/logs",
            "http://0.0.0.0:4320/v1/logs",
            "http://example.com:4320/v1/logs",
            "http://127.0.0.1:4320@example.com/v1/logs",
            "http://user:pw@127.0.0.1:4320/v1/logs",
            "http://127.0.0.1.example.com:4320/v1/logs",
            "https://127.0.0.1:4320/v1/logs",
            "HTTP://127.0.0.1:4320/v1/logs",
            "127.0.0.1:4320/v1/logs",
            " http://127.0.0.1:4320/v1/logs",
            "",
        ] {
            let text = format!(r#"{{"consumers":{{"logs":{{"url":"{url}"}}}}}}"#);
            let error = refused(&text, PLAIN);
            assert!(error.starts_with("consumers.logs.url"), "{url}: {error}");
        }
    }

    /// The consumer re-parses the URL with `hyper::Uri`; it must read an
    /// accepted one the same way.
    #[test]
    fn the_consumer_parser_reads_accepted_urls_the_same_way() {
        for port in [1u16, 80, 4318, 65535] {
            let url = format!("http://127.0.0.1:{port}/v1/logs");
            sink_url(&url, Signal::Logs).unwrap();
            let uri: hyper::Uri = url.parse().unwrap();
            assert_eq!(uri.host(), Some("127.0.0.1"));
            assert_eq!(uri.port_u16(), Some(port));
            assert_eq!(uri.path_and_query().unwrap().as_str(), "/v1/logs");
        }
        // The hazard the exact comparison closes: a port the consumer's parser
        // cannot hold reads as "no port", and it then dials 4318.
        let uri: Result<hyper::Uri, _> = "http://127.0.0.1:99999/v1/logs".parse();
        let uri = uri.expect("parsed");
        assert_eq!((uri.host(), uri.port_u16()), (Some("127.0.0.1"), None));
    }

    #[test]
    fn only_loopback_listen_and_probe_addresses_are_accepted() {
        assert!(listen_addr("127.0.0.1:0").is_ok());
        for bad in [
            "0.0.0.0:80",
            "127.0.0.2:80",
            "[::1]:80",
            "[::ffff:127.0.0.1]:80",
            "localhost:80",
            "10.0.0.1:80",
            "127.0.0.1",
            "127.0.0.1:080",
            "127.0.0.1:99999",
        ] {
            assert!(listen_addr(bad).is_err(), "{bad}");
            let text = with_logs(&format!(r#","probe":"{bad}""#));
            refused(&text, PLAIN);
        }
        refused(&with_logs(r#","probe":"127.0.0.1:0""#), PLAIN);
    }

    #[test]
    fn unknown_duplicate_mistyped_and_ignored_settings_are_refused() {
        let logs = format!(r#"{{"url":"{LOGS}"}}"#);
        let cases = [
            String::new(),
            "[]".to_string(),
            "null".to_string(),
            "{} {}".to_string(),
            r#"{"intak":{}}"#.to_string(),
            r#"{"intake":[]}"#.to_string(),
            r#"{"intake":null}"#.to_string(),
            r#"{"intake":{"quota":1}}"#.to_string(),
            r#"{"intake":{"tenant_byte_quota":null}}"#.to_string(),
            r#"{"intake":{"tenant_byte_quota":0}}"#.to_string(),
            r#"{"intake":{"global_byte_quota":1073741825}}"#.to_string(),
            r#"{"intake":{"tenant_byte_quota":"1"}}"#.to_string(),
            r#"{"intake":{"tenant_byte_quota":1,"tenant_byte_quota":2}}"#.to_string(),
            r#"{"intake":{},"intake":{}}"#.to_string(),
            r#"{"intake":{"no_redact":"yes"}}"#.to_string(),
            r#"{"intake":{"visibility":{"logs":"sync"}}}"#.to_string(),
            format!(
                r#"{{"intake":{{"visibility":{{"logs":"async"}}}},"consumers":{{"logs":{logs}}}}}"#
            ),
            format!(
                r#"{{"intake":{{"visibility":{{"traces":"sync"}}}},"consumers":{{"logs":{logs}}}}}"#
            ),
            format!(r#"{{"consumers":{{"spans":{logs}}}}}"#),
            format!(r#"{{"consumers":{{"logs":{logs},"logs":{logs}}}}}"#),
            r#"{"consumers":{"logs":{}}}"#.to_string(),
            r#"{"consumers":{"logs":null}}"#.to_string(),
            with_logs(r#","max_in_flight":1"#),
            with_logs(r#","probe":null"#),
            with_logs(r#","probe_timeout_ms":1"#),
            with_logs(r#","request_timeout_ms":0"#),
            with_logs(r#","request_timeout_ms":60001"#),
            with_logs(r#","request_timeout_ms":-1"#),
            with_logs(r#","request_timeout_ms":1.5"#),
            with_logs(r#","backoff_max_ms":10"#),
            r#"{"attempt_sampler_ms":0}"#.to_string(),
            r#"{"attempt_sampler_ms":1001}"#.to_string(),
        ];
        for text in cases {
            refused(&text, FAULT);
        }
    }

    #[test]
    fn a_refusal_never_quotes_the_value() {
        for text in [
            r#"{"intake":{"tenant_byte_quota":"hunter2"}}"#.to_string(),
            r#"{"hunter2":1}"#.to_string(),
            r#"{"consumers":{"logs":{"url":"http://u:hunter2@127.0.0.1:1/v1/logs"}}}"#.to_string(),
            with_logs(r#","probe":"hunter2""#),
        ] {
            let error = refused(&text, PLAIN);
            assert!(!error.contains("hunter2"), "{error}");
        }
    }

    #[test]
    fn faults_are_refused_without_their_feature() {
        let fail = r#"{"failpoint":{"signal":"logs","name":"commit_error","at":1}}"#;
        assert!(refused(fail, PLAIN).contains("failpoints feature"));
        let probe = with_logs(r#","probe":"127.0.0.1:1""#);
        let mutant = probe.replacen('{', r#"{"mutant":"never_release","#, 1);
        assert!(refused(&mutant, PLAIN).contains("test-mutants feature"));
        // Each feature enables its own fault only.
        assert!(refused(
            fail,
            Features {
                failpoints: false,
                test_mutants: true
            }
        )
        .contains("failpoints feature"));
        assert!(refused(
            &mutant,
            Features {
                failpoints: true,
                test_mutants: false
            }
        )
        .contains("test-mutants feature"));
    }

    /// What this binary claims to be must match what it was built with.
    #[test]
    fn built_features_gate_this_binary() {
        let fail = r#"{"failpoint":{"signal":"logs","name":"commit_error","at":1}}"#;
        assert_eq!(
            parse(fail.as_bytes(), Features::BUILT).is_ok(),
            cfg!(feature = "failpoints")
        );
        let probe = with_logs(r#","probe":"127.0.0.1:1""#);
        let mutant = probe.replacen('{', r#"{"mutant":"never_release","#, 1);
        assert_eq!(
            parse(mutant.as_bytes(), Features::BUILT).is_ok(),
            cfg!(feature = "test-mutants")
        );
    }

    #[test]
    fn failpoint_shape_is_checked() {
        let at = |body: &str| format!(r#"{{"failpoint":{{{body}}}}}"#);
        for good in [
            r#""signal":"logs","name":"progress_commit_error","at":4"#,
            r#""signal":"traces","name":"settle_reject_once","first_n":3"#,
            r#""signal":"logs","name":"after_commit","at":1,"barrier_dir":"/tmp/b""#,
        ] {
            parse(at(good).as_bytes(), FAULT).unwrap();
        }
        for bad in [
            r#""signal":"spans","name":"commit_error","at":1"#,
            r#""signal":"logs","name":"nope","at":1"#,
            r#""signal":"logs","name":"commit_error""#,
            r#""signal":"logs","name":"commit_error","at":1,"first_n":1"#,
            r#""signal":"logs","name":"commit_error","at":0"#,
            r#""signal":"logs","name":"commit_error","first_n":0"#,
            r#""signal":"logs","name":"commit_error","at":1,"barrier_dir":"/tmp/b""#,
            r#""signal":"logs","name":"after_commit","at":1"#,
            r#""signal":"logs","name":"after_commit","at":1,"barrier_dir":"rel""#,
            r#""signal":"logs","name":"after_commit","first_n":1,"barrier_dir":"/tmp/b""#,
            r#""name":"commit_error","at":1"#,
        ] {
            refused(&at(bad), FAULT);
        }
    }

    #[test]
    fn a_mutant_needs_probe_accounting_everywhere() {
        refused(r#"{"mutant":"never_release"}"#, FAULT);
        refused(
            &with_logs("").replacen('{', r#"{"mutant":"never_release","#, 1),
            FAULT,
        );
    }

    #[cfg(feature = "test-mutants")]
    #[test]
    fn a_mutant_reaches_the_consumer_config() {
        use observer_observe::consumer::Mutant;
        let probe = with_logs(r#","probe":"127.0.0.1:1""#);
        for (name, mutant) in [
            ("never_release", Mutant::NeverRelease),
            ("release_on_timeout", Mutant::ReleaseOnTimeout),
            ("unknown_as_terminal", Mutant::UnknownAsTerminal),
            ("ignore_prior_intents", Mutant::IgnorePriorIntents),
        ] {
            let text = probe.replacen('{', &format!(r#"{{"mutant":"{name}","#), 1);
            let s = parse(text.as_bytes(), FAULT).unwrap();
            assert_eq!(s.consumers[0].cfg.mutant, mutant);
            assert_eq!(s.mutant, Some(name));
        }
        refused(&probe.replacen('{', r#"{"mutant":"none","#, 1), FAULT);
    }

    #[test]
    fn the_config_file_is_bounded() {
        let dir = std::env::temp_dir().join(format!("p1-observe-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("c.json");
        std::fs::write(&path, vec![b' '; MAX_CONFIG_BYTES as usize + 1]).unwrap();
        assert!(read_bounded(&path).unwrap_err().contains("over"));
        std::fs::write(&path, b"{}").unwrap();
        assert_eq!(read_bounded(&path).unwrap(), b"{}");
        assert!(read_bounded(&dir).is_err());
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
