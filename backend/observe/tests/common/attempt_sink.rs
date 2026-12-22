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
use tokio::sync::{watch, Mutex, Notify};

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
    /// When true `hello` is answered but any `resolve` closes the connection
    /// (registry verified, evidence unavailable).
    resolve_down: bool,
    /// When true `resolve legacy` answers a malformed line.
    malformed_legacy: bool,
    /// When true `resolve <ids>` answers a malformed line.
    malformed_resolve: bool,
    /// When true `resolve <ids>` answers `{}` (every id missing: unverified).
    omit_answers: bool,
    /// Header-less arrivals refused by the fence.
    legacy_refused: usize,
    /// Probe connections accepted (including while down).
    probe_connects: usize,
    /// `hello` commands answered.
    hellos: usize,
    /// `resolve <ids>` commands answered (well-formed replies only).
    resolves: usize,
    /// attempt id -> record id of the request that registered it.
    attempt_rids: HashMap<AttemptId, String>,
    /// Attempts whose interval was already closed by `restart` (the stale
    /// handler must not record a second, later-ending interval).
    interval_closed: HashSet<AttemptId>,
}

pub struct AttemptSink {
    http_port: u16,
    probe_port: u16,
    state: Arc<Mutex<State>>,
    release: Arc<Notify>,
    held: Arc<Notify>,
    /// Release counter for `HoldOpen` handlers: a handler records the value on
    /// arrival and waits until it grows, so a release issued after the handler
    /// arrived is never missed (no lost wakeup, unlike `notify_waiters`).
    hold_release: Arc<watch::Sender<u64>>,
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
        let hold_release = Arc::new(watch::channel(0u64).0);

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
                            // Capture the release counter and the generation
                            // atomically with the arrival.
                            let mut hold_rx = hold_release.subscribe();
                            let hold_seen = *hold_rx.borrow_and_update();
                            let (fenced, gen) = {
                                let mut st = state.lock().await;
                                if st.legacy_fenced {
                                    st.legacy_refused += 1;
                                    (true, st.generation)
                                } else {
                                    st.legacy_open += 1;
                                    (false, st.generation)
                                }
                            };
                            if fenced {
                                // Refused without a commit and without a 200.
                                // The refusal is retryable (503), so a legacy
                                // consumer against a fenced sink stalls and
                                // retries; it never settles the row as a
                                // permanent rejection (S6c fence contract for
                                // the double; the real sink is S6e).
                                let _ = write_response(&mut stream, 503, &[]).await;
                                return;
                            }
                            match mode {
                                SinkMode::HoldOpen => {
                                    let _ = hold_rx.wait_for(|v| *v > hold_seen).await;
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
                            {
                                let mut st = state.lock().await;
                                if st.generation != gen {
                                    // A sink restart since arrival: this
                                    // handler died with the old process. It
                                    // never commits or replies, and `restart`
                                    // already dropped it from `legacy_open`.
                                    return;
                                }
                                if committed {
                                    if let Some(rid) = &record_id {
                                        st.delivered
                                            .entry(rid.clone())
                                            .or_default()
                                            .push(Instant::now());
                                    }
                                }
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
                        let mut hold_rx = hold_release.subscribe();
                        let hold_seen = *hold_rx.borrow_and_update();
                        let (disposition, _existing, gen) = {
                            let mut st = state.lock().await;
                            // Capture the sink generation so a restart (which
                            // bumps it) makes this handler unable to commit.
                            let gen = st.generation;
                            let terminal = id
                                .and_then(|i| st.attempts.get(&i).copied())
                                .map(|r| r.phase.is_terminal())
                                .unwrap_or(false);
                            if terminal {
                                (false, id, gen)
                            } else {
                                if let Some(i) = id {
                                    st.attempts.entry(i).or_insert(AttemptRecord {
                                        phase: AttemptPhase::Open,
                                        started,
                                        terminal: None,
                                    });
                                    if let Some(rid) = &record_id {
                                        st.attempt_rids.insert(i, rid.clone());
                                    }
                                }
                                (true, id, gen)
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
                                        // `restart` already aborted it (and
                                        // stamped the terminal): keep that.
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
                                }
                                // A stale handler was already aborted by
                                // `restart`. Drop the reply either way.
                            }
                            SinkMode::Hang => {
                                let ms = state.lock().await.max_handle_ms;
                                tokio::time::sleep(std::time::Duration::from_millis(ms)).await;
                                let now = Instant::now();
                                let mut st = state.lock().await;
                                let rec = st.attempts.get_mut(&attempt).expect("registered");
                                // Only a still-open attempt aborts here; a
                                // restart already aborted a stale handler.
                                if rec.phase == AttemptPhase::Open {
                                    rec.phase = AttemptPhase::Aborted;
                                    rec.terminal = Some(now);
                                    st.hang_aborts += 1;
                                }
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
                                let _ = hold_rx.wait_for(|v| *v > hold_seen).await;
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
                                        // `restart` already aborted it (and
                                        // stamped the terminal): keep that.
                                        false
                                    }
                                };
                                if replied {
                                    let _ = write_response(&mut stream, 200, &[]).await;
                                }
                            }
                        }
                        // Record the attempt interval (unless a restart already
                        // closed it at the restart instant).
                        let end = Instant::now();
                        if let Some(rid) = &record_id {
                            let mut st = state.lock().await;
                            if !st.interval_closed.contains(&attempt) {
                                st.intervals
                                    .entry(rid.clone())
                                    .or_default()
                                    .push((started, end));
                            }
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
                        {
                            let mut st = state.lock().await;
                            st.probe_connects += 1;
                            if st.probe_down {
                                return;
                            }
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
                                let mut st = state.lock().await;
                                st.hellos += 1;
                                format!("{{\"registry\":\"{}\"}}", hex16(&st.registry))
                            } else if let Some(rest) = line.strip_prefix("resolve ") {
                                if state.lock().await.resolve_down {
                                    // Evidence unavailable after a verified
                                    // hello: close the connection.
                                    return;
                                }
                                if rest == "legacy" {
                                    // Atomically fence header-less work and
                                    // report the count still open (S6c §3.2).
                                    let mut st = state.lock().await;
                                    st.legacy_fenced = true;
                                    let open = st.legacy_open;
                                    if st.malformed_legacy {
                                        "{\"open\":\"zero\"}".to_string()
                                    } else {
                                        format!("{{\"open\":{open}}}")
                                    }
                                } else if state.lock().await.malformed_resolve {
                                    "{\"not json".to_string()
                                } else if state.lock().await.omit_answers {
                                    // Every id missing: unverified, not evidence.
                                    state.lock().await.resolves += 1;
                                    "{}".to_string()
                                } else {
                                    let mut out = String::from("{");
                                    let mut st = state.lock().await;
                                    st.resolves += 1;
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
        let mut closed = Vec::new();
        for (id, rec) in st.attempts.iter_mut() {
            if rec.phase == AttemptPhase::Open {
                rec.phase = AttemptPhase::Aborted;
                rec.terminal = Some(now);
                closed.push((*id, rec.started));
            }
        }
        // The aborted attempts' intervals end at the restart instant (their
        // handlers died with the old process).
        for (id, started) in closed {
            if let Some(rid) = st.attempt_rids.get(&id).cloned() {
                st.intervals.entry(rid).or_default().push((started, now));
            }
            st.interval_closed.insert(id);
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

    /// Release every held-open handler that arrived before this call (a
    /// handler that has arrived but not yet started waiting is not missed).
    pub fn release_hold_open(&self) {
        self.hold_release.send_modify(|v| *v += 1);
    }

    /// The sink's current registry id (for tests that seed a bound log).
    pub async fn registry(&self) -> [u8; 16] {
        self.state.lock().await.registry
    }

    /// Seed one attempt's sink-side state without a request (synthetic
    /// prior-epoch fixtures): `Open` stays open with no handler until
    /// [`AttemptSink::set_phase`] or [`AttemptSink::restart`].
    pub async fn seed_attempt(&self, id: AttemptId, phase: AttemptPhase) {
        let now = Instant::now();
        self.state.lock().await.attempts.insert(
            id,
            AttemptRecord {
                phase,
                started: now,
                terminal: phase.is_terminal().then_some(now),
            },
        );
    }

    /// Move a seeded open attempt to a terminal phase (terminal = now).
    pub async fn set_phase(&self, id: AttemptId, phase: AttemptPhase) {
        let mut st = self.state.lock().await;
        let rec = st.attempts.get_mut(&id).expect("seeded attempt");
        rec.phase = phase;
        rec.terminal = phase.is_terminal().then(Instant::now);
    }

    /// Answer `hello` but close the connection on any `resolve`.
    pub async fn set_resolve_down(&self, down: bool) {
        self.state.lock().await.resolve_down = down;
    }

    /// Answer `resolve legacy` with a malformed line.
    pub async fn set_malformed_legacy(&self, v: bool) {
        self.state.lock().await.malformed_legacy = v;
    }

    /// Answer `resolve <ids>` with a malformed line.
    pub async fn set_malformed_resolve(&self, v: bool) {
        self.state.lock().await.malformed_resolve = v;
    }

    /// Answer `resolve <ids>` with `{}` (every id missing).
    pub async fn set_omit_answers(&self, v: bool) {
        self.state.lock().await.omit_answers = v;
    }

    /// Header-less arrivals refused by the legacy fence so far.
    pub async fn legacy_refused(&self) -> usize {
        self.state.lock().await.legacy_refused
    }

    /// Probe connections accepted so far (including while down).
    pub async fn probe_connects(&self) -> usize {
        self.state.lock().await.probe_connects
    }

    /// `hello` commands answered so far.
    pub async fn hellos(&self) -> usize {
        self.state.lock().await.hellos
    }

    /// Well-formed `resolve <ids>` replies served so far.
    pub async fn resolves(&self) -> usize {
        self.state.lock().await.resolves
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
            starts: st.attempts.iter().map(|(id, r)| (*id, r.started)).collect(),
            attempt_rids: st.attempt_rids.clone(),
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
    /// Registration instant per attempt id.
    pub starts: HashMap<AttemptId, Instant>,
    /// Record id per attempt id (requests that carried one).
    pub attempt_rids: HashMap<AttemptId, String>,
    pub fenced: usize,
    pub hang_aborts: usize,
    pub committed_lost: usize,
    pub per_tenant_deliveries: HashMap<String, usize>,
}
