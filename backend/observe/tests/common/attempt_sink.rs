//! In-process synthetic sink + attempt registry (S6b/S6c test double; design
//! §4 items 2–6). Loopback-only, synthetic data.
//!
//! The registry is in-memory (the SQLite registry and per-tenant modes belong
//! to S6e), but the properties the consumer relies on are preserved: the
//! registration and the fence check are one atomic step on arrival; commit and
//! abort are terminal states (exactly one wins); the `--max-handle-ms` abort
//! and the `hang` / `commit_then_drop_reply` lost-reply shapes are available;
//! the probe verbs are `hello`, `resolve <id>…` (which fences unknown ids) and
//! `resolve legacy`. A delayed-registration knob covers the late-arrival case.

#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Instant;

use observer_ingest_log::AttemptId;
use observer_observe::consumer::{attempt_wire, parse_attempt_wire, ATTEMPT_HEADER};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::common::v1::any_value::Value as AnyValueKind;
use prost::Message;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, Notify};

static REGISTRY_COUNTER: AtomicU64 = AtomicU64::new(1);

/// Per-tenant sink behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SinkMode {
    /// Register open, commit immediately, reply 200.
    Ok,
    /// Register open, commit, then drop the reply (lost reply after commit).
    CommitThenDropReply,
    /// Register open, hold until `--max-handle-ms`, then abort (no commit, no
    /// 200).
    Hang,
    /// Register open, refuse immediately (terminal without commit), reply 503.
    Serve503,
    /// Register open, hold with no max-handle abort until the test releases it
    /// (deterministic overlap for the C-open control), then commit + 200.
    HoldOpen,
}

/// Terminal state of one attempt at the sink.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AttemptPhase {
    Open,
    Committed { rejected: u64 },
    Aborted,
    Refused,
}

impl AttemptPhase {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            AttemptPhase::Committed { .. } | AttemptPhase::Aborted | AttemptPhase::Refused
        )
    }

    fn wire(self) -> String {
        match self {
            AttemptPhase::Open => "open".to_string(),
            AttemptPhase::Committed { rejected } => format!("committed:{rejected}"),
            AttemptPhase::Aborted => "aborted".to_string(),
            AttemptPhase::Refused => "refused".to_string(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct AttemptRecord {
    phase: AttemptPhase,
    started: Instant,
    terminal: Option<Instant>,
}

#[derive(Default)]
struct State {
    max_handle_ms: u64,
    registry: [u8; 16],
    modes: HashMap<String, SinkMode>,
    attempts: HashMap<AttemptId, AttemptRecord>,
    /// record_id -> delivery instants (one per physical commit).
    delivered: HashMap<String, Vec<Instant>>,
    /// record_id -> [(start, end)] attempt intervals.
    intervals: HashMap<String, Vec<(Instant, Instant)>>,
    per_tenant_attempts: HashMap<String, usize>,
    per_tenant_deliveries: HashMap<String, usize>,
    current: usize,
    max_concurrency: usize,
    per_tenant_current: HashMap<String, usize>,
    per_tenant_max: HashMap<String, usize>,
    /// Tenants whose next request registration is held (late-arrival knob).
    delayed: HashSet<String>,
    held_count: usize,
    /// When false, `resolve` reports `unknown` for unseen ids instead of
    /// fencing them (negative-control knob).
    fence_unknown: bool,
    fenced: usize,
    /// Attempts that aborted via `--max-handle-ms` (`Hang` mode): the
    /// hang lost-reply shape.
    hang_aborts: usize,
    /// Attempts that committed with the reply dropped
    /// (`CommitThenDropReply` mode): the committed lost-reply shape.
    committed_lost: usize,
    /// Number of header-less (legacy) handlers currently open (S6c fence).
    legacy_open: usize,
    /// Set by `resolve legacy`: any later header-less arrival is refused (S6c).
    legacy_fenced: bool,
    /// Sink generation: incremented by `restart`, so a handler registered
    /// before the restart can never commit after it (S6c).
    generation: u64,
    /// When true the probe (control) socket accepts and closes immediately.
    probe_down: bool,
}

pub struct AttemptSink {
    http_port: u16,
    probe_port: u16,
    state: Arc<Mutex<State>>,
    release: Arc<Notify>,
    held: Arc<Notify>,
    hold_release: Arc<Notify>,
}

fn hex16(bytes: &[u8; 16]) -> String {
    let mut s = String::with_capacity(32);
    for b in bytes {
        s.push_str(&format!("{b:02x}"));
    }
    s
}

fn registry_id() -> [u8; 16] {
    let n = REGISTRY_COUNTER.fetch_add(1, Ordering::SeqCst);
    let mut id = [0u8; 16];
    id[..8].copy_from_slice(&n.to_le_bytes());
    id[8..].copy_from_slice(&(std::process::id() as u64).to_le_bytes());
    id
}

/// Read one HTTP request (headers + body). Returns `(headers, body)`.
async fn read_request(stream: &mut TcpStream) -> Option<(String, Vec<u8>)> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > 1 << 20 {
            return None;
        }
    };
    let headers = std::str::from_utf8(&buf[..header_end]).ok()?.to_string();
    let content_len = headers
        .lines()
        .find_map(|l| {
            let mut parts = l.splitn(2, ':');
            let name = parts.next()?.trim();
            if name.eq_ignore_ascii_case("content-length") {
                parts.next()?.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    let body_start = header_end + 4;
    while buf.len() < body_start + content_len {
        let n = stream.read(&mut tmp).await.ok()?;
        if n == 0 {
            return None;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Some((headers, buf[body_start..body_start + content_len].to_vec()))
}

fn attempt_of_headers(headers: &str) -> Option<AttemptId> {
    headers.lines().find_map(|l| {
        let mut parts = l.splitn(2, ':');
        let name = parts.next()?.trim();
        if name.eq_ignore_ascii_case(ATTEMPT_HEADER) {
            parse_attempt_wire(parts.next()?.trim())
        } else {
            None
        }
    })
}

fn str_attr(req: &ExportLogsServiceRequest, key: &str) -> Option<String> {
    let rec = req
        .resource_logs
        .first()?
        .scope_logs
        .first()?
        .log_records
        .first()?;
    rec.attributes
        .iter()
        .find(|kv| kv.key == key)
        .and_then(|kv| match kv.value.as_ref()?.value.as_ref()? {
            AnyValueKind::StringValue(s) => Some(s.clone()),
            _ => None,
        })
}

async fn write_response(stream: &mut TcpStream, status: u16, body: &[u8]) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        409 => "Conflict",
        503 => "Service Unavailable",
        _ => "OK",
    };
    let head = format!(
        "HTTP/1.1 {status} {reason}\r\nContent-Type: application/x-protobuf\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await
}

impl AttemptSink {
    pub async fn spawn() -> AttemptSink {
        let state = Arc::new(Mutex::new(State {
            max_handle_ms: 300,
            registry: registry_id(),
            fence_unknown: true,
            ..Default::default()
        }));
        let release = Arc::new(Notify::new());
        let held = Arc::new(Notify::new());
        let hold_release = Arc::new(Notify::new());

        let http_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let http_port = http_listener.local_addr().unwrap().port();
        let probe_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let probe_port = probe_listener.local_addr().unwrap().port();

        // HTTP sink server.
        {
            let state = state.clone();
            let release = release.clone();
            let held = held.clone();
            let hold_release = hold_release.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = http_listener.accept().await else {
                        break;
                    };
                    let state = state.clone();
                    let release = release.clone();
                    let held = held.clone();
                    let hold_release = hold_release.clone();
                    tokio::spawn(async move {
                        let Some((headers, body)) = read_request(&mut stream).await else {
                            return;
                        };
                        let id = attempt_of_headers(&headers);
                        let tenant = ExportLogsServiceRequest::decode(body.as_slice())
                            .ok()
                            .and_then(|r| str_attr(&r, "observer.tenant"))
                            .unwrap_or_else(|| "?".to_string());
                        let record_id = ExportLogsServiceRequest::decode(body.as_slice())
                            .ok()
                            .and_then(|r| str_attr(&r, "bench.record_id"));
                        let mode = state
                            .lock()
                            .await
                            .modes
                            .get(&tenant)
                            .copied()
                            .unwrap_or(SinkMode::Ok);

                        // Header-less (legacy) work: tracked for the S6c fence.
                        // A fenced sink refuses any later header-less arrival
                        // without a commit and without a 200.
                        if id.is_none() {
                            let fenced = {
                                let mut st = state.lock().await;
                                if st.legacy_fenced {
                                    true
                                } else {
                                    st.legacy_open += 1;
                                    false
                                }
                            };
                            if fenced {
                                let _ = write_response(&mut stream, 409, &[]).await;
                                return;
                            }
                            match mode {
                                SinkMode::HoldOpen => {
                                    hold_release.notified().await;
                                }
                                SinkMode::Hang => {
                                    let ms = state.lock().await.max_handle_ms;
                                    tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                                }
                                _ => {}
                            }
                            let committed = matches!(
                                mode,
                                SinkMode::Ok | SinkMode::CommitThenDropReply | SinkMode::HoldOpen
                            );
                            if committed {
                                if let Some(rid) = &record_id {
                                    let mut st = state.lock().await;
                                    st.delivered
                                        .entry(rid.clone())
                                        .or_default()
                                        .push(Instant::now());
                                }
                            }
                            {
                                let mut st = state.lock().await;
                                st.legacy_open = st.legacy_open.saturating_sub(1);
                            }
                            match mode {
                                SinkMode::Ok | SinkMode::HoldOpen => {
                                    let _ = write_response(&mut stream, 200, &[]).await;
                                }
                                SinkMode::CommitThenDropReply | SinkMode::Hang => {}
                                SinkMode::Serve503 => {
                                    let _ = write_response(&mut stream, 503, &[]).await;
                                }
                            }
                            return;
                        }

                        // Delayed registration (one-shot per tenant).
                        let delayed = {
                            let mut st = state.lock().await;
                            if st.delayed.remove(&tenant) {
                                st.held_count += 1;
                                drop(st);
                                held.notify_one();
                                release.notified().await;
                                true
                            } else {
                                false
                            }
                        };
                        let _ = delayed;

                        // Atomic registration + fence check.
                        let started = Instant::now();
                        // Capture the sink generation so a restart (which
                        // bumps it) makes this handler unable to commit.
                        let gen = state.lock().await.generation;
                        let (disposition, _existing) = {
                            let mut st = state.lock().await;
                            let terminal = id
                                .and_then(|i| st.attempts.get(&i).copied())
                                .map(|r| r.phase.is_terminal())
                                .unwrap_or(false);
                            if terminal {
                                (false, id)
                            } else {
                                if let Some(i) = id {
                                    st.attempts.entry(i).or_insert(AttemptRecord {
                                        phase: AttemptPhase::Open,
                                        started,
                                        terminal: None,
                                    });
                                }
                                (true, id)
                            }
                        };

                        if !disposition {
                            // Fenced / already-terminal id: refuse, never process.
                            let _ = write_response(&mut stream, 409, &[]).await;
                            return;
                        }

                        // Concurrency accounting.
                        {
                            let mut st = state.lock().await;
                            st.current += 1;
                            st.max_concurrency = st.max_concurrency.max(st.current);
                            let cur = {
                                let pc = st.per_tenant_current.entry(tenant.clone()).or_insert(0);
                                *pc += 1;
                                *pc
                            };
                            let pm = st.per_tenant_max.entry(tenant.clone()).or_insert(0);
                            *pm = (*pm).max(cur);
                            st.per_tenant_attempts
                                .entry(tenant.clone())
                                .and_modify(|n| *n += 1)
                                .or_insert(1);
                        }

                        // The attempt id is always present in Probe mode (the
                        // consumer sets the header itself).
                        let attempt = id.expect("attempt header required in Probe mode");
                        match mode {
                            SinkMode::Ok => {
                                let now = Instant::now();
                                let replied = {
                                    let mut st = state.lock().await;
                                    let stale = st.generation != gen;
                                    let rec = st.attempts.get_mut(&attempt).expect("registered");
                                    if !stale {
                                        rec.phase = AttemptPhase::Committed { rejected: 0 };
                                        rec.terminal = Some(now);
                                        if let Some(rid) = &record_id {
                                            st.delivered.entry(rid.clone()).or_default().push(now);
                                            st.per_tenant_deliveries
                                                .entry(tenant.clone())
                                                .and_modify(|n| *n += 1)
                                                .or_insert(1);
                                        }
                                        true
                                    } else {
                                        rec.phase = AttemptPhase::Aborted;
                                        rec.terminal = Some(now);
                                        false
                                    }
                                };
                                if replied {
                                    let _ = write_response(&mut stream, 200, &[]).await;
                                }
                            }
                            SinkMode::CommitThenDropReply => {
                                let now = Instant::now();
                                let mut st = state.lock().await;
                                let stale = st.generation != gen;
                                let rec = st.attempts.get_mut(&attempt).expect("registered");
                                if !stale {
                                    rec.phase = AttemptPhase::Committed { rejected: 0 };
                                    rec.terminal = Some(now);
                                    st.committed_lost += 1;
                                    if let Some(rid) = &record_id {
                                        st.delivered.entry(rid.clone()).or_default().push(now);
                                        st.per_tenant_deliveries
                                            .entry(tenant.clone())
                                            .and_modify(|n| *n += 1)
                                            .or_insert(1);
                                    }
                                } else {
                                    rec.phase = AttemptPhase::Aborted;
                                    rec.terminal = Some(now);
                                }
                                // Drop the reply.
                            }
                            SinkMode::Hang => {
                                let ms = state.lock().await.max_handle_ms;
                                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                                let now = Instant::now();
                                let mut st = state.lock().await;
                                let rec = st.attempts.get_mut(&attempt).expect("registered");
                                rec.phase = AttemptPhase::Aborted;
                                rec.terminal = Some(now);
                                st.hang_aborts += 1;
                                // No commit, no 200.
                            }
                            SinkMode::Serve503 => {
                                let now = Instant::now();
                                {
                                    let mut st = state.lock().await;
                                    let rec = st.attempts.get_mut(&attempt).expect("registered");
                                    rec.phase = AttemptPhase::Refused;
                                    rec.terminal = Some(now);
                                }
                                let _ = write_response(&mut stream, 503, &[]).await;
                            }
                            SinkMode::HoldOpen => {
                                hold_release.notified().await;
                                let now = Instant::now();
                                let replied = {
                                    let mut st = state.lock().await;
                                    let stale = st.generation != gen;
                                    let rec = st.attempts.get_mut(&attempt).expect("registered");
                                    if !stale {
                                        rec.phase = AttemptPhase::Committed { rejected: 0 };
                                        rec.terminal = Some(now);
                                        if let Some(rid) = &record_id {
                                            st.delivered.entry(rid.clone()).or_default().push(now);
                                            st.per_tenant_deliveries
                                                .entry(tenant.clone())
                                                .and_modify(|n| *n += 1)
                                                .or_insert(1);
                                        }
                                        true
                                    } else {
                                        rec.phase = AttemptPhase::Aborted;
                                        rec.terminal = Some(now);
                                        false
                                    }
                                };
                                if replied {
                                    let _ = write_response(&mut stream, 200, &[]).await;
                                }
                            }
                        }
                        // Record the attempt interval.
                        let end = Instant::now();
                        if let Some(rid) = &record_id {
                            state
                                .lock()
                                .await
                                .intervals
                                .entry(rid.clone())
                                .or_default()
                                .push((started, end));
                        }
                        // Concurrency decrement.
                        {
                            let mut st = state.lock().await;
                            st.current = st.current.saturating_sub(1);
                            if let Some(c) = st.per_tenant_current.get_mut(&tenant) {
                                *c = c.saturating_sub(1);
                            }
                        }
                    });
                }
            });
        }

        // Probe (control-socket) server.
        {
            let state = state.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((mut stream, _)) = probe_listener.accept().await else {
                        break;
                    };
                    let state = state.clone();
                    tokio::spawn(async move {
                        // `set_probe_down(true)`: accept on the control socket,
                        // then close immediately (the consumer sees the socket
                        // reachable-but-closed and treats the call as
                        // unreachable, exactly the "probe down" shape).
                        if state.lock().await.probe_down {
                            return;
                        }
                        // Serve multiple commands per connection (the consumer
                        // sends `hello` then `resolve <ids>` on one socket — B1).
                        let mut tmp = [0u8; 1024];
                        let mut pending = Vec::new();
                        loop {
                            // Read one `\n`-terminated line.
                            let nl = pending.iter().position(|&b| b == b'\n');
                            if nl.is_none() {
                                match stream.read(&mut tmp).await {
                                    Ok(0) => return,
                                    Ok(n) => {
                                        pending.extend_from_slice(&tmp[..n]);
                                        continue;
                                    }
                                    Err(_) => return,
                                }
                            }
                            let nl = nl.expect("checked");
                            let line = String::from_utf8_lossy(&pending[..nl]).into_owned();
                            pending.drain(..=nl);
                            let line = line.trim().to_string();
                            let resp = if line == "hello" {
                                let rid = state.lock().await.registry;
                                format!("{{\"registry\":\"{}\"}}", hex16(&rid))
                            } else if let Some(rest) = line.strip_prefix("resolve ") {
                                if rest == "legacy" {
                                    // Atomically fence header-less work and
                                    // report the count still open (S6c §3.2).
                                    let mut st = state.lock().await;
                                    st.legacy_fenced = true;
                                    let open = st.legacy_open;
                                    format!("{{\"open\":{open}}}")
                                } else {
                                    let mut out = String::from("{");
                                    let mut st = state.lock().await;
                                    for tok in rest.split_whitespace() {
                                        let Some(id) = parse_attempt_wire(tok) else {
                                            continue;
                                        };
                                        let phase_str = match st.attempts.get(&id) {
                                            Some(r) => r.phase.wire(),
                                            None if st.fence_unknown => {
                                                // Fence the unknown id atomically.
                                                let now = Instant::now();
                                                st.attempts.insert(
                                                    id,
                                                    AttemptRecord {
                                                        phase: AttemptPhase::Refused,
                                                        started: now,
                                                        terminal: Some(now),
                                                    },
                                                );
                                                st.fenced += 1;
                                                "refused".to_string()
                                            }
                                            None => {
                                                // Report unknown without fencing
                                                // (negative-control knob).
                                                "unknown".to_string()
                                            }
                                        };
                                        if out.len() > 1 {
                                            out.push(',');
                                        }
                                        out.push_str(&format!(
                                            "\"{}\":\"{}\"",
                                            attempt_wire(id),
                                            phase_str
                                        ));
                                    }
                                    out.push('}');
                                    out
                                }
                            } else {
                                "{}".to_string()
                            };
                            let _ = stream.write_all(format!("{resp}\n").as_bytes()).await;
                            let _ = stream.flush().await;
                        }
                    });
                }
            });
        }

        AttemptSink {
            http_port,
            probe_port,
            state,
            release,
            held,
            hold_release,
        }
    }

    pub fn http_port(&self) -> u16 {
        self.http_port
    }

    pub fn probe_port(&self) -> u16 {
        self.probe_port
    }

    pub async fn set_mode(&self, tenant: &str, mode: SinkMode) {
        self.state
            .lock()
            .await
            .modes
            .insert(tenant.to_string(), mode);
    }

    pub async fn set_max_handle_ms(&self, ms: u64) {
        self.state.lock().await.max_handle_ms = ms;
    }

    /// One-shot delayed registration for `tenant`: the next request is held
    /// (recorded, but not registered and not replied) until
    /// [`AttemptSink::release_registration`].
    pub async fn set_delayed(&self, tenant: &str) {
        self.state.lock().await.delayed.insert(tenant.to_string());
    }

    pub async fn set_fence_unknown(&self, v: bool) {
        self.state.lock().await.fence_unknown = v;
    }

    /// Simulate a wiped/replaced sink database mid-epoch (B1/R3): a fresh
    /// registry id and an empty attempt registry. The consumer must detect the
    /// registry change on its next resolve and never release/redispatch a batch
    /// that the old registry had already committed.
    pub async fn wipe_registry(&self) {
        let mut st = self.state.lock().await;
        st.registry = registry_id();
        st.attempts.clear();
        st.delivered.clear();
        st.intervals.clear();
    }

    /// Simulate a sink restart with the registry kept (S6c): the registry id and
    /// terminal states are kept, every `Open` becomes `Aborted` with
    /// `terminal = now`, header-less work is gone, and a generation bump makes
    /// pre-restart handlers unable to commit.
    pub async fn restart(&self) {
        let mut st = self.state.lock().await;
        let now = Instant::now();
        for rec in st.attempts.values_mut() {
            if rec.phase == AttemptPhase::Open {
                rec.phase = AttemptPhase::Aborted;
                rec.terminal = Some(now);
            }
        }
        st.legacy_open = 0;
        st.generation += 1;
    }

    /// Bring the control socket down (accept then close immediately) or back up.
    pub async fn set_probe_down(&self, down: bool) {
        self.state.lock().await.probe_down = down;
    }

    /// Hold the next (and subsequent) requests for `tenant` open with no
    /// max-handle abort until [`AttemptSink::release_hold_open`].
    pub async fn hold_open_until_released(&self, tenant: &str) {
        self.state
            .lock()
            .await
            .modes
            .insert(tenant.to_string(), SinkMode::HoldOpen);
    }

    /// Release every held-open handler.
    pub fn release_hold_open(&self) {
        self.hold_release.notify_waiters();
    }

    /// Number of header-less (legacy) handlers currently open (S6c fence).
    pub async fn legacy_open(&self) -> usize {
        self.state.lock().await.legacy_open
    }

    /// Whether `resolve legacy` has fenced header-less work (S6c).
    pub async fn legacy_fenced(&self) -> bool {
        self.state.lock().await.legacy_fenced
    }

    pub fn release_registration(&self) {
        self.release.notify_waiters();
    }

    /// Notified once when a delayed request is held.
    pub fn held_notifier(&self) -> Arc<Notify> {
        self.held.clone()
    }

    pub async fn phase(&self, id: AttemptId) -> Option<AttemptPhase> {
        self.state.lock().await.attempts.get(&id).map(|r| r.phase)
    }

    pub async fn terminal(&self, id: AttemptId) -> Option<Instant> {
        self.state
            .lock()
            .await
            .attempts
            .get(&id)
            .and_then(|r| r.terminal)
    }

    pub async fn attempts_for(&self, tenant: &str) -> usize {
        self.state
            .lock()
            .await
            .per_tenant_attempts
            .get(tenant)
            .copied()
            .unwrap_or(0)
    }

    pub async fn deliveries_for(&self, tenant: &str) -> usize {
        self.state
            .lock()
            .await
            .per_tenant_deliveries
            .get(tenant)
            .copied()
            .unwrap_or(0)
    }

    /// Snapshot of the sink's observability for the oracle.
    pub async fn snapshot(&self) -> SinkSnapshot {
        let st = self.state.lock().await;
        SinkSnapshot {
            max_concurrency: st.max_concurrency,
            per_tenant_max: st.per_tenant_max.clone(),
            delivered: st.delivered.clone(),
            intervals: st.intervals.clone(),
            terminals: st
                .attempts
                .iter()
                .filter_map(|(id, r)| r.terminal.map(|t| (*id, t)))
                .collect(),
            phases: st.attempts.iter().map(|(id, r)| (*id, r.phase)).collect(),
            fenced: st.fenced,
            hang_aborts: st.hang_aborts,
            committed_lost: st.committed_lost,
            per_tenant_deliveries: st.per_tenant_deliveries.clone(),
        }
    }
}

/// A point-in-time snapshot of the double's observability (for the oracle).
#[derive(Debug, Clone, Default)]
pub struct SinkSnapshot {
    pub max_concurrency: usize,
    pub per_tenant_max: HashMap<String, usize>,
    pub delivered: HashMap<String, Vec<Instant>>,
    pub intervals: HashMap<String, Vec<(Instant, Instant)>>,
    pub terminals: HashMap<AttemptId, Instant>,
    pub phases: HashMap<AttemptId, AttemptPhase>,
    pub fenced: usize,
    pub hang_aborts: usize,
    pub committed_lost: usize,
    pub per_tenant_deliveries: HashMap<String, usize>,
}
