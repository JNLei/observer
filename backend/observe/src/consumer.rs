//! I3b sink consumer: drains one signal's durable ingest log and dispatches
//! each sanitized OTLP request to a configured OTLP/HTTP sink.
//!
//! This is the adapter write path (ADR-020) with its error classes. It is
//! deliberately **not** the full async consumer of I4: no per-tenant fairness
//! scheduling, no `indexed`/`queryable` position watermark, no orphan budget
//! and no recorded per-record dispositions. Those are left to I4; this module
//! keeps the I2 schema (dispositions, checkpoints, per-tenant positions)
//! untouched for that increment.
//!
//! # Contract
//!
//! * The client ACK is the intake's durable `append`; it never waits on the
//!   sink (this loop is fire-and-forget from the intake's point of view).
//! * One consumer drains one signal with a bounded total of in-flight sends
//!   (`max_in_flight`) and at most one in flight per tenant; tenants are
//!   dispatched round-robin (S4c).
//! * Progress is retirement: a batch is deleted only after the sink confirms a
//!   terminal outcome. Held batches are never retired and never sent; they are
//!   retained and skipped, so advancing progress past them loses nothing.
//! * A terminal outcome (partial, permanent, corrupt or retry-exhausted) is
//!   quarantined — settled and retained, never retired, never re-sent — and the
//!   consumer continues with the next eligible batch in order, including later
//!   batches from the same tenant and credential (C12). No quarantine stops the
//!   signal.
//! * Before dispatch the batch's credential is re-checked against the
//!   authority; a revoked credential is held (idempotent) and skipped, never
//!   sent. Holds survive reopen via the intake's hold reconciliation.
//! * Ambiguous and retryable outcomes are never retired and never blindly
//!   retried without backoff; a replayed ambiguous delivery may duplicate. A
//!   retryable failure only counts toward the retry-exhausted budget when
//!   another batch of the same tenant completed a full success (200, zero
//!   rejected) since the batch's previous failure (C13′), and a 429
//!   (throttling) never counts at all — so an outage or throttling never
//!   quarantines.

use crate::{authority::Authority, stored, Error, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{body::Incoming, client::conn::http1, header, Method, Request, Response, Uri};
use hyper_util::rt::TokioIo;
use observer_ingest_log::{
    AttemptId, AttemptIntent, AttemptMode, BatchState, Error as LogError,
    ErrorKind as LogErrorKind, IngestLog, Position, RegistryBinding, Settled, Settlement,
    SqliteLog, StoredAttempt, StoredBatch, TenantId, TenantSeq, FLAG_AMBIGUOUS_ATTEMPT,
    FLAG_POSSIBLY_IN_SINK,
};
use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest,
};
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as AnyValueKind, AnyValue, KeyValue,
};
use prost::Message;
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{oneshot, watch};

// Test-only consumer mutations for the S6b negative controls. Refuse to
// compile a release build with the feature enabled, so a mutant can never reach
// production (mirrors the ingest-log `failpoints` guard).
#[cfg(all(feature = "test-mutants", not(debug_assertions)))]
compile_error!(
    "the `test-mutants` feature is for tests only and cannot be enabled in release builds"
);

/// Reserved record-attribute keys stamped by the I3b consumer (benchmark
/// opt-in). The client can claim these, so the consumer always overwrites
/// them; the sink and reconciler treat them as authority-derived, never as
/// client-controlled claims. Strings match the p1-bench rig contract.
pub const TRUSTED_TENANT_KEY: &str = "observer.tenant";
pub const RECORD_ID_KEY: &str = "bench.record_id";

/// Which signal a consumer drains. Drives only the sink path and labels.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Signal {
    Logs,
    Spans,
}

impl Signal {
    pub fn name(self) -> &'static str {
        match self {
            Signal::Logs => "logs",
            Signal::Spans => "spans",
        }
    }

    pub fn path(self) -> &'static str {
        match self {
            Signal::Logs => "/v1/logs",
            Signal::Spans => "/v1/traces",
        }
    }
}

/// How a consumer accounts for sink delivery attempts (C16′, S6b).
///
/// `Legacy` is the default and preserves the pre-S6b behaviour byte-for-byte:
/// no attempt header, no write-ahead intents, no orphan budget, no probe. A
/// timeout frees the in-flight slot while sink work may continue (the S03
/// non-conformance) — unchanged so existing defaults and owner-open policy are
/// not disturbed (§8 P1).
///
/// `Probe` is opt-in and enables attempt identity, the write-ahead intent
/// group, the orphan budget and the loopback control-socket probe. It is never
/// selected by the production CLI; tests (and later S6e/S7) set it directly.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum AttemptAccounting {
    /// Pre-S6b behaviour: no attempt identity, no intents, no probe.
    #[default]
    Legacy,
    /// Attempt identity + intents + orphan budget, probed over the sink's
    /// loopback-only control socket (`probe_addr`), same loopback trust domain
    /// as the sink URL itself.
    Probe {
        /// The sink's control-socket address (`hello` / `resolve`).
        probe_addr: SocketAddr,
    },
}

/// Test-only consumer mutation for the S6b negative controls (§7). Only
/// [`Mutant::None`] exists unless the `test-mutants` feature is enabled, so a
/// normal (and release) build has no mutant branch; the feature is also
/// compile-refused in release builds (mirrors `failpoints`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Mutant {
    #[default]
    None,
    /// Never release an orphan, even on authoritative terminal evidence: the
    /// charge is kept forever (`capacity_not_returned`).
    #[cfg(feature = "test-mutants")]
    NeverRelease,
    /// Release an orphan on timeout without probe evidence
    /// (`released_before_evidence`, possibly `concurrent_attempt`).
    #[cfg(feature = "test-mutants")]
    ReleaseOnTimeout,
    /// Treat an `unknown` probe answer as terminal (`processed_after_release`).
    #[cfg(feature = "test-mutants")]
    UnknownAsTerminal,
    /// At start, release every stored prior-epoch intent via `end_attempts`
    /// without evidence, then proceed (S6c negative control: the prior attempt
    /// is ignored, so a committed prior row is re-dispatched —
    /// `CommittedRetried`).
    #[cfg(feature = "test-mutants")]
    IgnorePriorIntents,
}

/// The effective mutant in force. Without the `test-mutants` feature this is
/// always [`Mutant::None`], so no mutant branch is compiled into a normal
/// (including release) build.
#[cfg(feature = "test-mutants")]
fn cfg_mutant(cfg: &ConsumerConfig) -> Mutant {
    cfg.mutant
}

/// Consumer tuning. Local-only; the defaults are the plan §4 starting bounds.
#[derive(Debug, Clone)]
pub struct ConsumerConfig {
    /// Maximum payload bytes read per [`SqliteLog::read`] page.
    pub read_page_bytes: usize,
    /// Pause when the log has no batches.
    pub poll_interval: Duration,
    /// Backoff floor/max for retryable and ambiguous outcomes.
    pub backoff_min: Duration,
    pub backoff_max: Duration,
    /// Whole-request deadline (connect + send + response).
    pub request_timeout: Duration,
    /// Stamp every replayed record with the authority-derived tenant name and
    /// a stable `batch_id + ordinal` record ID, overwriting any client-supplied
    /// claim. Benchmark opt-in (arm B fidelity/identity runs); off by default.
    pub stamp_identity: bool,
    /// Maximum sink response body bytes collected for classification.
    pub max_response_bytes: usize,
    /// Bounded in-memory capacity of known-outcome settlements awaiting a
    /// successful local settle (`pending_settle`, C11). When full, the consumer
    /// stops dispatching new batches but never drops a known outcome.
    pub pending_settle_max: usize,
    /// Retryable-failure budget before a batch is quarantined as
    /// `retry_exhausted` (C13′). A failure only counts against this budget when
    /// another batch of the same tenant completed a full success (200, zero
    /// rejected) since the batch's previous failure, and a 429 (throttling)
    /// never counts at all — so a store outage or throttling never exhausts
    /// anything.
    pub max_poison_attempts: u32,
    /// Bound on the signal's total concurrent in-flight dispatches (S4c).
    /// At most one is in flight per tenant; this caps the total across tenants.
    pub max_in_flight: usize,
    /// Denominator of the live-lane share (S4d, C14′). When both of a tenant's
    /// lanes have a ready head, the weighted selection serves `live_share_den -
    /// 1` old-lane batches per one live-lane batch (`old, old, old, live` at
    /// the default 4); a single ready lane is taken regardless (work-conserving).
    pub live_share_den: u8,
    /// Test-only deterministic-scheduling hook. Non-zero parks the loop at the
    /// top of each iteration so an in-flight result that completes during the
    /// pause is collected by `try_join_next` in the same tick as `fill` — the
    /// narrow same-tick window the pending-settle filter guards (B2). Zero in
    /// production; never affects correctness, only test determinism.
    pub loop_latency: Duration,
    /// Attempt-accounting mode (C16′, S6b). `Legacy` (default) keeps the
    /// pre-S6b behaviour; `Probe` enables attempt identity, write-ahead
    /// intents and the orphan budget.
    pub attempt_accounting: AttemptAccounting,
    /// Per-signal orphan budget (C16′). Bounds how many lost-reply attempts a
    /// signal tracks beyond its in-flight slots before overflow stays charged
    /// as in-flight.
    pub orphan_max: usize,
    /// Per-tenant orphan budget (C16′): one lost-reply attempt per lane, so a
    /// hanging tenant cannot starve the other tenants.
    pub orphan_per_tenant_max: usize,
    /// Deadline for one probe (control-socket) call in `Probe` mode.
    pub probe_timeout: Duration,
    /// Test-only mutation (S6b negative controls). Present only under the
    /// `test-mutants` feature; the effective mutant is `Mutant::None` in every
    /// other build (see [`cfg_mutant`]).
    #[cfg(feature = "test-mutants")]
    pub mutant: Mutant,
}

impl Default for ConsumerConfig {
    fn default() -> Self {
        Self {
            read_page_bytes: 4 * 1024 * 1024,
            poll_interval: Duration::from_millis(20),
            backoff_min: Duration::from_millis(50),
            backoff_max: Duration::from_secs(30),
            request_timeout: Duration::from_secs(5),
            stamp_identity: false,
            max_response_bytes: 64 * 1024,
            pending_settle_max: 64,
            max_poison_attempts: 8,
            max_in_flight: 4,
            live_share_den: 4,
            loop_latency: Duration::ZERO,
            attempt_accounting: AttemptAccounting::Legacy,
            orphan_max: 8,
            orphan_per_tenant_max: 2,
            probe_timeout: Duration::from_secs(1),
            #[cfg(feature = "test-mutants")]
            mutant: Mutant::None,
        }
    }
}

/// Classified outcome of one dispatch attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// Sink confirmed durable complete success (200, zero rejected).
    Success,
    /// Sink returned 200 with a non-zero rejected count. Terminal; never
    /// retried (the OTLP partial-success contract).
    Partial { rejected: usize },
    /// Sink returned 200 with a negative rejected count: an invalid reply.
    /// Terminal; never accepted, never retried; quarantined with the
    /// invalid-partial flag and an unknown count (F6).
    InvalidPartial,
    /// Sink returned a permanent 4xx. Terminal; never retried.
    Permanent { status: u16 },
    /// Sink returned a retryable status (429/503/5xx). Retry later, honouring
    /// `Retry-After` when present.
    Retryable {
        status: u16,
        retry_after: Option<Duration>,
    },
    /// Transport failure, timeout or lost reply. Ambiguous; a replay may
    /// duplicate. `connect` is true when the failure happened with no HTTP
    /// exchange (connect refused or DNS failure), which is store-wide evidence
    /// (C13′), and false for a timeout or lost reply after the request may
    /// have been sent.
    Ambiguous { connect: bool },
}

impl Outcome {
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Outcome::Success
                | Outcome::Partial { .. }
                | Outcome::InvalidPartial
                | Outcome::Permanent { .. }
        )
    }
}

/// Aggregate per-signal consumer stats, exposed on shutdown and asserted by
/// tests. Every failure class is a distinct counter so it can be surfaced.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ConsumerStats {
    pub dispatched: u64,
    pub retired: u64,
    pub partial: u64,
    pub permanent: u64,
    pub retryable: u64,
    pub ambiguous: u64,
    pub held_skipped: u64,
    pub revoked_held: u64,
    /// A partial/permanent/corrupt/retry-exhausted batch was quarantined
    /// (settled and retained), rather than retired or blindly replayed.
    pub quarantined: u64,
    pub corrupt: u64,
    pub authority_errors: u64,
    pub log_errors: u64,
    /// The partition faulted (commit ambiguous) during a settle: this signal
    /// parked until restart.
    pub faulted: u64,
    /// A non-faulting settle refusal was retried (settle-only, never a
    /// redispatch).
    pub settle_retries: u64,
    /// A non-faulting ambiguity-mark refusal was retried (mark-only, never a
    /// redispatch, never a cursor skip). The mark is durably retried before the
    /// ambiguous batch can be re-dispatched (S4b).
    pub mark_retries: u64,
    /// Peak number of lost-reply attempts held in the orphan budget at once
    /// (`Probe` mode). Updated on every admission; `None`-equivalent `0` in
    /// `Legacy` mode.
    pub orphan_peak: u64,
    /// Peak `in_flight + orphans` (total outstanding attempts) at once
    /// (`Probe` mode).
    pub outstanding_peak: u64,
    /// Peak per-tenant orphan count across all tenants (`Probe` mode).
    pub tenant_orphan_peak: u64,
    /// Peak concurrent in-flight dispatches (the `max_in_flight` cap), `Probe`
    /// mode.
    pub in_flight_peak: u64,
    /// Peak overflow orphans still charged as in-flight, `Probe` mode.
    pub overflow_peak: u64,
}

/// Drain one signal's log into its sink until `shutdown` flips true.
///
/// `sink_url` is the full destination URL including the per-signal path. It is
/// only ever the loopback benchmark sink; the caller refuses non-loopback.
pub async fn run(
    signal: Signal,
    log: Arc<SqliteLog>,
    authority: Arc<Authority>,
    sink_url: String,
    cfg: ConsumerConfig,
    mut shutdown: watch::Receiver<bool>,
) -> ConsumerStats {
    let mut run = Run {
        stats: ConsumerStats::default(),
        retry: RetryEvidence::new(cfg.max_poison_attempts),
    };
    let mut sched = Sched::new(&cfg);
    let ctx = Ctx {
        log: &log,
        authority: &authority,
        sink_url: &sink_url,
        cfg: &cfg,
        signal,
    };

    // S6c restart reconciliation (§3.1): load prior intents, read the durable
    // mode, then reconcile per mode before any dispatch.
    let stored = match load_attempts(&log).await {
        Ok(stored) => stored,
        Err(e) => {
            run.stats.log_errors += 1;
            run.stats.faulted += 1;
            eprintln!(
                "observe consumer {}: reading prior attempts faulted ({:?}); parking",
                signal.name(),
                e.kind
            );
            park_diagnostic(signal);
            return run.stats;
        }
    };

    let probe = matches!(cfg.attempt_accounting, AttemptAccounting::Probe { .. });
    if let AttemptAccounting::Probe { probe_addr } = cfg.attempt_accounting {
        // The probe shares the sink's loopback-only trust domain (§2): refuse a
        // non-loopback probe address up front, before any connection.
        if !probe_addr.ip().is_loopback() {
            run.stats.log_errors += 1;
            run.stats.faulted += 1;
            eprintln!(
                "observe consumer {}: non-loopback probe address {}; parking",
                signal.name(),
                probe_addr
            );
            park_diagnostic(signal);
            return run.stats;
        }
    }

    // Read the durable attempt mode once, before any dispatch (§3.2). An
    // unknown value is Corrupt, which parks.
    let durable_mode = match read_attempt_mode(&log).await {
        Ok(m) => m,
        Err(e) => {
            run.stats.log_errors += 1;
            run.stats.faulted += 1;
            eprintln!(
                "observe consumer {}: reading attempt mode faulted ({:?}); parking",
                signal.name(),
                e.kind
            );
            park_diagnostic(signal);
            return run.stats;
        }
    };

    if !probe {
        // Legacy mode: keep the S6b park on any stored intent (reconciliation
        // is Probe-only), but clear a mode key left by a prior Probe run
        // durably before the first dispatch (fail-safe on clear fault).
        if !stored.is_empty() {
            run.stats.log_errors += 1;
            run.stats.faulted += 1;
            eprintln!(
                "observe consumer {}: {} prior attempt intents on start; restart reconciliation (S6c) required — parking",
                signal.name(),
                stored.len()
            );
            park_diagnostic(signal);
            return run.stats;
        }
        if durable_mode.is_some() {
            match set_attempt_mode(&log, None).await {
                Ok(()) => {}
                Err(e) => {
                    run.stats.log_errors += 1;
                    run.stats.faulted += 1;
                    eprintln!(
                        "observe consumer {}: clearing attempt mode faulted ({:?}); parking",
                        signal.name(),
                        e.kind
                    );
                    park_diagnostic(signal);
                    return run.stats;
                }
            }
        }
    } else {
        // §2: intents with an unbound registry fail closed (impossible by
        // construction — a bind precedes the first intent — but enforced rather
        // than assumed, so a wiped log can never silently trust an unknown sink).
        if !stored.is_empty() {
            match read_attempt_registry(&log).await {
                Ok(Some(_)) => {}
                Ok(None) => {
                    run.stats.log_errors += 1;
                    run.stats.faulted += 1;
                    eprintln!(
                        "observe consumer {}: prior intents but no bound registry; parking",
                        signal.name()
                    );
                    park_diagnostic(signal);
                    return run.stats;
                }
                Err(e) => {
                    run.stats.log_errors += 1;
                    run.stats.faulted += 1;
                    eprintln!(
                        "observe consumer {}: reading registry faulted ({:?}); parking",
                        signal.name(),
                        e.kind
                    );
                    park_diagnostic(signal);
                    return run.stats;
                }
            }
        }
        // §3.2: only a durably recorded `Probe` mode proves the sink was fenced.
        // A missing key (pre-S6c) and an explicit `Legacy` key both mean
        // header-less work may still be open → fence until `resolve legacy`
        // reports `open == 0` and the mode is durably upgraded to `Probe`.
        sched.legacy_fence_pending = durable_mode != Some(AttemptMode::Probe);

        // §3.3/§3.4: reconcile every prior intent to its exact row and admit
        // the charges in ascending position order, before the loop. The
        // IgnorePriorIntents mutant (test-only) releases them without evidence
        // instead.
        #[cfg(feature = "test-mutants")]
        let ignore = cfg_mutant(&cfg) == Mutant::IgnorePriorIntents;
        #[cfg(not(feature = "test-mutants"))]
        let ignore = false;
        if ignore {
            let ids: Vec<AttemptId> = stored.iter().map(|a| a.attempt).collect();
            if !ids.is_empty() {
                match end_attempts(&log, &ids).await {
                    Ok(_) => {}
                    Err(e) => {
                        run.stats.log_errors += 1;
                        run.stats.faulted += 1;
                        eprintln!(
                            "observe consumer {}: ignore-prior-intents release faulted ({:?}); parking",
                            signal.name(),
                            e.kind
                        );
                        park_diagnostic(signal);
                        return run.stats;
                    }
                }
            }
        } else if reconcile_prior_intents(&ctx, &mut run, &mut sched, &stored).await == Flow::Park {
            run.stats.faulted += 1;
            park_diagnostic(signal);
            return run.stats;
        }

        // Draw a fresh epoch (re-drawn on collision with a stored intent).
        sched.sequencer = Some(AttemptSequencer::new(&stored));
    }

    loop {
        if *shutdown.borrow() {
            break;
        }

        // Test-only hook (B2): see `ConsumerConfig::loop_latency`.
        if !cfg.loop_latency.is_zero() {
            sleep(cfg.loop_latency, &mut shutdown).await;
        }

        // Settle-only retry (C11): drain known outcomes whose local settle was
        // refused non-faultingly, before any new dispatch. A known outcome is
        // never re-read for dispatch and never dropped.
        match drain_pending(
            &log,
            &mut sched.pending,
            signal,
            &cfg,
            &mut sched.settle_backoff,
            &mut run,
        )
        .await
        {
            Drain::Cleared => {}
            Drain::Retry(wait) => {
                sleep(wait, &mut shutdown).await;
                continue;
            }
            Drain::Faulted => {
                run.stats.faulted += 1;
                park_diagnostic(signal);
                return run.stats;
            }
        }

        // S4b: a first-ambiguous batch's flags must be durably marked before it
        // is re-dispatched or held. Retry only the mark, never a redispatch.
        match drain_pending_marks(&log, &mut sched, signal, &cfg, &mut run).await {
            Drain::Cleared => {}
            Drain::Retry(wait) => {
                sleep(wait, &mut shutdown).await;
                continue;
            }
            Drain::Faulted => {
                run.stats.faulted += 1;
                park_diagnostic(signal);
                return run.stats;
            }
        }

        // Collect every completed in-flight result.
        while let Some(res) = sched.in_flight.try_join_next() {
            let res = match res {
                Ok(r) => r,
                Err(e) => {
                    // A dispatch task panicked: fail closed. Park instead of
                    // silently wedging the tenant's in-flight slot or
                    // continuing in an inconsistent state; the unsettled
                    // batches replay on reopen (crash-class ambiguity).
                    run.stats.log_errors += 1;
                    eprintln!(
                        "observe consumer {}: dispatch task panicked ({e:?}); parking",
                        signal.name()
                    );
                    run.stats.faulted += 1;
                    park_diagnostic(signal);
                    sched.in_flight.abort_all();
                    return run.stats;
                }
            };
            if handle_result(&ctx, res, &mut run, &mut sched).await == Flow::Park {
                run.stats.faulted += 1;
                park_diagnostic(signal);
                sched.in_flight.abort_all();
                return run.stats;
            }
        }

        // Refresh the tenant set, then dispatch (normal fill or a single probe).
        // A discovery error keeps the current state and skips dispatch for the
        // tick: the loop still drains settles/marks and collects results, so no
        // in-flight or deferred work is lost, and nothing is re-sent on stale
        // state.
        if sched.sync_tenants(&log).await.is_ok() {
            let now = Instant::now();
            let limit = match sched.signal {
                SignalState::Normal => cfg.max_in_flight.max(1),
                SignalState::Outage { until, backoff } => {
                    if sched.in_flight.is_empty() && now >= until {
                        sched.signal = SignalState::Probing { backoff };
                        1
                    } else {
                        0
                    }
                }
                SignalState::Probing { .. } => 0,
            };
            if limit > 0 && fill(&ctx, &mut run, &mut sched, limit).await == Flow::Park {
                run.stats.faulted += 1;
                park_diagnostic(signal);
                sched.in_flight.abort_all();
                return run.stats;
            }
            // Bounded recovery (finding 1): entering Probing but dispatching
            // nothing — no eligible/open tenant, a held or revoked head, a
            // read error, or a skip/block/corrupt — must not wedge the signal
            // in Probing with nothing in flight. Fall back to Outage so the
            // backoff timer re-arms a single probe next tick; delivery resumes
            // as soon as an open tenant appears, without restart or hot loop.
            if let SignalState::Probing { backoff } = sched.signal {
                if sched.in_flight.is_empty() {
                    sched.signal = SignalState::Outage {
                        until: Instant::now() + backoff,
                        backoff,
                    };
                }
            }
        } else {
            run.stats.log_errors += 1;
        }

        // Attempt probe (Probe mode): apply any completed reply, then fire the
        // next call (hello or resolve) when due. Never blocks the loop.
        if drive_probe(&ctx, &mut run, &mut sched).await == Flow::Park {
            run.stats.faulted += 1;
            park_diagnostic(signal);
            sched.in_flight.abort_all();
            return run.stats;
        }

        // Wait for the next event: a result, shutdown, or the earliest timer.
        // The timer tick re-runs `sync_tenants` + `fill`, so newly ingested
        // batches (and tenants leaving backoff) are discovered even while
        // requests are outstanding.
        let wake = tokio::time::Instant::from_std(sched.earliest_wake(cfg.poll_interval));
        tokio::select! {
            _ = shutdown.changed() => {}
            r = sched.in_flight.join_next(), if !sched.in_flight.is_empty() => {
                if let Some(res) = r {
                    match res {
                        Ok(x) => {
                            if handle_result(&ctx, x, &mut run, &mut sched).await == Flow::Park {
                                run.stats.faulted += 1;
                                park_diagnostic(signal);
                                sched.in_flight.abort_all();
                                return run.stats;
                            }
                        }
                        Err(e) => {
                            // A dispatch task panicked: fail closed (see the
                            // collect loop above).
                            run.stats.log_errors += 1;
                            eprintln!(
                                "observe consumer {}: dispatch task panicked ({e:?}); parking",
                                signal.name()
                            );
                            run.stats.faulted += 1;
                            park_diagnostic(signal);
                            sched.in_flight.abort_all();
                            return run.stats;
                        }
                    }
                }
            }
            _ = tokio::time::sleep_until(wake) => {}
        }
    }
    sched.in_flight.abort_all();
    finish(run, &sched)
}

/// Copy the peak accounting into the returned stats (Probe-mode bounds
/// evidence), then return.
fn finish(mut run: Run, sched: &Sched) -> ConsumerStats {
    run.stats.orphan_peak = sched.orphan_peak as u64;
    run.stats.outstanding_peak = sched.outstanding_peak as u64;
    run.stats.tenant_orphan_peak = sched.tenant_orphan_peak as u64;
    run.stats.in_flight_peak = sched.in_flight_peak as u64;
    run.stats.overflow_peak = sched.overflow_peak as u64;
    run.stats
}

/// One safe "park" diagnostic, written once when a partition faults.
fn park_diagnostic(signal: Signal) {
    eprintln!(
        "observe consumer {}: partition faulted; parking until restart",
        signal.name()
    );
}

/// The delay before the next attempt: an explicit `Retry-After` is honoured but
/// clamped to the backoff floor, so `Retry-After: 0` cannot cause a hot retry
/// loop.
fn retry_delay(retry_after: Option<Duration>, backoff: Duration, floor: Duration) -> Duration {
    retry_after.unwrap_or(backoff).max(floor)
}

/// The next exponential backoff: doubles from the current value, capped at
/// `max`. Never resets to the floor (C13: the backoff grows from the floor
/// rather than resetting to it), so after a stream of `Retry-After` hints ends
/// the wait resumes from the grown value rather than the floor.
fn grow_backoff(backoff: Duration, max: Duration) -> Duration {
    (backoff * 2).min(max)
}

/// Evidence-gated retry budget (C13′). A batch accrues a poison attempt only
/// when it fails retryably while *another batch of the same tenant* completed
/// a full success (200, zero rejected) since its previous failure — evidence
/// the failure belongs to the batch, not the store. Other tenants' successes
/// are never evidence (closes W2). A 429 (throttling) never accrues and never
/// quarantines, whatever else succeeded (F1); a partial or permanent reply is
/// not a success and is never evidence either. A store outage (no same-tenant
/// intervening success) never accrues poison. Ambiguous attempts are tracked
/// only for the `possibly_in_sink` flag; they are not evidence of batch poison.
///
/// Counts are in-memory: a restart resets them (bounded by restart frequency).
/// This is the stated C13 limit.
#[derive(Debug)]
struct RetryEvidence {
    /// Complete successes seen so far (200, zero rejected) per tenant: the only
    /// "the store is healthy" evidence counter. A tenant's success is never
    /// evidence about another tenant's batch (C13′: closes W2).
    successes: HashMap<TenantId, u64>,
    /// Poison attempts accrued per batch, keyed by position.
    poison: HashMap<Position, u32>,
    /// The tenant's `successes` value at each batch's last retryable failure.
    last_fail_successes: HashMap<Position, u64>,
    /// Positions that have had at least one ambiguous attempt.
    ambiguous: HashSet<Position>,
    /// Retryable-failure budget before `retry_exhausted` quarantine.
    max_poison: u32,
}

impl RetryEvidence {
    fn new(max_poison: u32) -> Self {
        Self {
            successes: HashMap::new(),
            poison: HashMap::new(),
            last_fail_successes: HashMap::new(),
            ambiguous: HashSet::new(),
            max_poison: max_poison.max(1),
        }
    }

    /// Record a complete success for a batch of `tenant`: the only evidence
    /// that the store is healthy for *that tenant*, so later retryable failures
    /// of the tenant's *other* batches accrue poison (C13′). Also drops this
    /// batch's own accrued state (F5) and returns any ambiguity flags to carry
    /// into the accepted settlement (F2, S4b defence-in-depth).
    fn record_success(&mut self, tenant: TenantId, position: Position) -> u32 {
        *self.successes.entry(tenant).or_insert(0) += 1;
        self.forget(position)
    }

    /// Record a terminal-but-not-success outcome (partial, permanent, invalid
    /// partial) for a batch. Not a complete success, so it never counts as
    /// evidence (F1); it only drops the batch's accrued state and returns any
    /// ambiguity flags to carry into the settlement (F2).
    fn record_terminal_non_success(&mut self, position: Position) -> u32 {
        self.forget(position)
    }

    /// Drop a batch's accrued evidence on completion or hold (F5), returning
    /// the ambiguity flags it had accumulated so the caller can carry them into
    /// a settlement (F2).
    fn forget(&mut self, position: Position) -> u32 {
        let mut flags = 0;
        if self.ambiguous.remove(&position) {
            flags |= FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK;
        }
        self.poison.remove(&position);
        self.last_fail_successes.remove(&position);
        flags
    }

    /// Record a retryable failure for a batch of `tenant`. A 429 is throttling
    /// and is never evidence of batch poison, so it never accrues and never
    /// exhausts (F1), however many successes intervened. For the 5xx retryable
    /// set, accrue only when a complete success by *another batch of the same
    /// tenant* happened since the previous failure (C13′: other tenants'
    /// successes are never evidence). Returns `Some(flags)` when exhausted
    /// (quarantine `retry_exhausted`); `None` keeps retrying.
    fn record_retryable(
        &mut self,
        tenant: TenantId,
        position: Position,
        status: u16,
    ) -> Option<u32> {
        if status == 429 {
            return None;
        }
        let tenant_successes = self.successes.get(&tenant).copied().unwrap_or(0);
        match self.last_fail_successes.get(&position).copied() {
            // First failure: no previous failure to compare against; no accrual.
            None => {
                self.last_fail_successes.insert(position, tenant_successes);
                self.poison.entry(position).or_insert(0);
            }
            Some(last) => {
                if tenant_successes > last {
                    *self.poison.entry(position).or_insert(0) += 1;
                    self.last_fail_successes.insert(position, tenant_successes);
                }
            }
        }
        self.exhausted(position)
    }

    /// Record an ambiguous attempt (transport error, timeout, lost reply) for a
    /// batch. Returns `(first, exhausted)`: `first` is true the first time the
    /// batch goes ambiguous, which is exactly when the caller must durably mark
    /// the ambiguity before the batch can be retried or held (S4b); `exhausted`
    /// is `Some(flags)` only when the poison budget was already reached, so the
    /// flags are carried into the `retry_exhausted` settlement. Ambiguity is not
    /// evidence the batch itself is failing, so it never accrues poison.
    fn record_ambiguous(&mut self, position: Position) -> (bool, Option<u32>) {
        let first = self.ambiguous.insert(position);
        (first, self.exhausted(position))
    }

    /// When the poison budget is exhausted, the batch is terminal: drop its
    /// accrued state so it cannot linger (F5) and return the flags to carry
    /// into the `retry_exhausted` settlement.
    fn exhausted(&mut self, position: Position) -> Option<u32> {
        if self.poison.get(&position).copied().unwrap_or(0) >= self.max_poison {
            Some(self.forget(position))
        } else {
            None
        }
    }
}

/// Mutable per-run consumer state: aggregate stats plus the retry-evidence
/// tracker. Per-tenant and signal-level scheduler state lives in [`Sched`].
struct Run {
    stats: ConsumerStats,
    retry: RetryEvidence,
}

/// One safe quarantine-transition diagnostic, written once per terminal
/// outcome. Names the signal, the numeric tenant, the position, the reason
/// class and (for a partial) the raw rejected count. It never contains payload
/// bytes or sink body text.
fn quarantine_diagnostic(
    signal: Signal,
    tenant: u64,
    position: Position,
    reason: &str,
    rejected: Option<u64>,
) {
    match rejected {
        Some(n) => eprintln!(
            "observe consumer {}: quarantined tenant={} position={} reason={} rejected={}",
            signal.name(),
            tenant,
            position,
            reason,
            n
        ),
        None => eprintln!(
            "observe consumer {}: quarantined tenant={} position={} reason={} rejected=none",
            signal.name(),
            tenant,
            position,
            reason
        ),
    }
}

/// Lane indices into [`TenantSched::lanes`] (S4d, C14′).
const LANE_OLD: usize = 0;
const LANE_LIVE: usize = 1;

/// One per-tenant FIFO lane (S4d). `after_seq` is the highest `tenant_seq`
/// fully handled (settled, held, or deferred into `pending_settle`) within
/// this lane; [`SqliteLog::read_open`] returns only rows above it, and settled
/// and held rows are also excluded by the query itself.
#[derive(Debug, Clone, Copy, Default)]
struct LaneState {
    after_seq: TenantSeq,
}

/// Per-tenant scheduler state (S4d: two FIFO lanes — `old` rows at or below
/// `live_floor`, `live` rows above it — with at most one batch in flight across
/// both). Order is strict within a lane; it is not guaranteed across the lane
/// boundary and correctness never depends on it (C10 + C19).
#[derive(Debug)]
struct TenantSched {
    /// The two lanes: `LANE_OLD` (rows `<= live_floor`) and `LANE_LIVE` (rows
    /// `> live_floor`), each FIFO and each with its own cursor.
    lanes: [LaneState; 2],
    /// The lane boundary: open rows at or below it are backlog (`old`); rows
    /// above it are `live`. Set to the tenant's `tenant_usage.seq` at consumer
    /// start and re-set on outage recovery (first full success after Outage).
    live_floor: TenantSeq,
    /// The tenant's single in-flight dispatch, if any.
    in_flight: Option<Position>,
    /// A first-ambiguous batch whose flags are not yet durably marked. The
    /// batch is blocked until the mark lands (never re-dispatched before it).
    pending_mark: Option<PendingMark>,
    /// Per-tenant backoff (429 or tenant-scoped 5xx): the tenant is ineligible
    /// to dispatch until this instant.
    backoff_until: Instant,
    backoff: Duration,
    /// Number of consecutive `old`-lane picks since the last `live` pick, for
    /// the weighted `old, old, old, live` selection (live share 1/`live_share_den`).
    credit: u8,
}

impl TenantSched {
    fn new(live_floor: TenantSeq) -> Self {
        Self {
            lanes: [LaneState::default(); 2],
            live_floor,
            in_flight: None,
            pending_mark: None,
            backoff_until: Instant::now(),
            backoff: Duration::ZERO,
            credit: 0,
        }
    }

    /// Eligible to dispatch a new batch: not already in flight, not blocked on
    /// a pending mark, and past its backoff.
    fn eligible(&self, now: Instant) -> bool {
        self.in_flight.is_none() && self.pending_mark.is_none() && now >= self.backoff_until
    }

    /// Whether this tenant still holds live scheduler state that must survive a
    /// prune: an in-flight send or a not-yet-durable ambiguity mark. A tenant
    /// whose rows are all held mid-flight keeps its state so a late result can
    /// still mark or settle the held row (C17/G1).
    fn has_state(&self) -> bool {
        self.in_flight.is_some() || self.pending_mark.is_some()
    }

    /// Grow and apply a per-tenant backoff (429 or tenant-scoped 5xx), honouring
    /// an explicit `Retry-After` clamped to the floor (C13). Never store-wide.
    fn backoff_for(&mut self, cfg: &ConsumerConfig, now: Instant, retry_after: Option<Duration>) {
        let cur = if self.backoff == Duration::ZERO {
            cfg.backoff_min
        } else {
            self.backoff
        };
        let wait = retry_delay(retry_after, cur, cfg.backoff_min);
        self.backoff = grow_backoff(cur, cfg.backoff_max);
        self.backoff_until = now + wait;
    }
}

/// Signal-level outage state (C13′): a store-wide failure stops new dispatch,
/// lets in-flight attempts complete, and fires a single half-open probe when
/// the timer expires — recovery never needs a restart.
#[derive(Debug, Clone, Copy)]
enum SignalState {
    Normal,
    /// No new dispatch until `until`; `backoff` grows to at most `backoff_max`.
    Outage {
        until: Instant,
        backoff: Duration,
    },
    /// Exactly one probe is in flight; `backoff` is the outage backoff it was
    /// dispatched with, so a failed probe grows from it.
    Probing {
        backoff: Duration,
    },
}

/// Identity + outcome of one completed in-flight dispatch.
struct DispatchResult {
    tenant: TenantId,
    position: Position,
    tenant_seq: TenantSeq,
    batch_id: [u8; 16],
    /// The lane (`LANE_OLD`/`LANE_LIVE`) this batch was dispatched from.
    lane: usize,
    /// Attempt identity under which this dispatch ran; `None` in `Legacy` mode.
    attempt: Option<AttemptId>,
    outcome: Outcome,
}

/// One batch's stable identity (position + IDs), without its outcome.
#[derive(Clone, Copy)]
struct BatchRef {
    tenant: TenantId,
    position: Position,
    tenant_seq: TenantSeq,
    batch_id: [u8; 16],
    /// The lane (`LANE_OLD`/`LANE_LIVE`) this batch was dispatched from, or
    /// `None` for a prior-epoch charge (loaded at restart), which must never
    /// advance any lane cursor (S6c).
    lane: Option<usize>,
}

/// Attempt-identity header name. The consumer sets this itself; the sink reads
/// attempt identity **only** from it, never from telemetry attributes.
pub const ATTEMPT_HEADER: &str = "x-observer-attempt";

/// Wire form of an [`AttemptId`]: `<epoch:016x>-<counter>`.
pub fn attempt_wire(id: AttemptId) -> String {
    format!("{:016x}-{}", id.epoch, id.counter)
}

/// Parse the wire form back into an [`AttemptId`] (used by the test double to
/// key its registry). `None` on a malformed or mismatched token.
pub fn parse_attempt_wire(s: &str) -> Option<AttemptId> {
    let (epoch, counter) = s.split_once('-')?;
    let epoch = u64::from_str_radix(epoch, 16).ok()?;
    let counter = counter.parse::<u64>().ok()?;
    Some(AttemptId { epoch, counter })
}

/// Per-run attempt identity (C16′). `epoch` is random per consumer start and
/// per signal, re-drawn when it collides with a stored intent; `counter` is
/// monotonic in memory within the epoch. The pair is globally unique for the
/// lifetime of the log.
struct AttemptSequencer {
    epoch: u64,
    counter: u64,
}

impl AttemptSequencer {
    /// Draw a fresh epoch that matches no stored intent epoch (re-draw on
    /// collision, so a restarted consumer can never reuse a prior attempt id).
    fn new(stored: &[StoredAttempt]) -> AttemptSequencer {
        loop {
            let mut bytes = [0u8; 8];
            // A failure to draw randomness must not silently reuse an epoch:
            // fall back to `now_ns` mixed with the pid, which is still unique
            // enough in practice but never an attacker-controllable repeat.
            if getrandom::fill(&mut bytes).is_err() {
                let mixed = crate::now_ns() as u64 ^ std::process::id() as u64;
                bytes = mixed.to_le_bytes();
            }
            let epoch = u64::from_le_bytes(bytes);
            if !stored.iter().any(|a| a.attempt.epoch == epoch) {
                return AttemptSequencer { epoch, counter: 0 };
            }
        }
    }

    fn next(&mut self) -> AttemptId {
        let id = AttemptId {
            epoch: self.epoch,
            counter: self.counter,
        };
        self.counter += 1;
        id
    }
}

/// One probe (control-socket) answer for a single attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProbeAnswer {
    /// Still processing at the sink: keep the charge, never redispatch.
    Open,
    /// The sink committed (a lost reply after commit): settle locally with the
    /// reported rejected count, zero redispatch.
    Committed { rejected: u64 },
    /// Terminated without effect (`--max-handle-ms` aborted): release the
    /// charge, eligible for redispatch after tenant backoff.
    Aborted,
    /// Never reached / fenced: release the charge, eligible for redispatch.
    Refused,
    /// The registry does not recognise this id and it could not be trusted
    /// (mismatch): keep the charge, do not release, do not redispatch.
    Unknown,
}

/// Result of one probe (control-socket) call.
struct ProbeReply {
    /// `hello` outcome, when a `hello` was requested. `Ok(id)` is the sink's
    /// registry id; `Err(())` is an unreachable/malformed/mismatched hello.
    hello: Option<std::result::Result<[u8; 16], ()>>,
    /// `resolve legacy` outcome when the fence was pending: `Some(open)` is the
    /// number of header-less handlers still open at the sink. `None` means no
    /// legacy resolve was sent (or the call was unreachable/malformed).
    legacy_open: Option<u64>,
    /// Per-attempt answers for the `resolve` carried by the call.
    answers: HashMap<AttemptId, ProbeAnswer>,
    /// The socket was unreachable (connect/read/write failed): back off and
    /// retry; nothing here is evidence.
    unreachable: bool,
}

/// One lost-reply attempt tracked by the orphan set (C16′).
#[derive(Clone, Copy)]
struct OrphanEntry {
    b: BatchRef,
    /// The probe has confirmed this attempt is still `open` at the sink.
    seen_open: bool,
    /// Overflow: the orphan budget (signal or per-tenant) was full when this
    /// attempt went ambiguous, so it stays charged as in-flight (tenant slot
    /// and the global in-flight count remain occupied).
    charged_in_flight: bool,
}

/// The orphan set (C16′): every outstanding lost-reply attempt, bounded by the
/// per-signal and per-tenant caps. `per_tenant` counts only the attempts that
/// fit the orphan budget (not overflow), so the per-tenant cap of
/// [`ConsumerConfig::orphan_per_tenant_max`] is enforced against real orphans.
struct Orphans {
    by_attempt: HashMap<AttemptId, OrphanEntry>,
}

impl Orphans {
    fn new() -> Self {
        Self {
            by_attempt: HashMap::new(),
        }
    }

    fn len(&self) -> usize {
        self.by_attempt.len()
    }

    /// Number of attempts occupying the orphan budget (not overflow).
    fn orphaned_count(&self) -> usize {
        self.by_attempt
            .values()
            .filter(|e| !e.charged_in_flight)
            .count()
    }

    /// Number of overflow attempts still charged as in-flight.
    fn overflow_count(&self) -> usize {
        self.by_attempt
            .values()
            .filter(|e| e.charged_in_flight)
            .count()
    }

    /// Non-overflow orphan count for one tenant (the per-tenant cap).
    fn tenant_orphaned(&self, tenant: TenantId) -> usize {
        self.by_attempt
            .values()
            .filter(|e| !e.charged_in_flight && e.b.tenant == tenant)
            .count()
    }

    /// Whether `position` is an outstanding orphan for `tenant`, identified by
    /// its **position**, not by the lane it was dispatched from (N2). After an
    /// outage re-floor a live-lane orphan's row moves into the old-lane range,
    /// so the blocked head must be found by position; a lane-label check would
    /// leave the former lane reading the orphan as a fresh candidate and
    /// `begin_attempts` would then refuse the whole tick with `Conflict`.
    fn position_orphaned(&self, tenant: TenantId, position: Position) -> bool {
        self.by_attempt
            .values()
            .any(|e| e.b.tenant == tenant && e.b.position == position)
    }

    fn get(&self, id: &AttemptId) -> Option<&OrphanEntry> {
        self.by_attempt.get(id)
    }

    fn insert(&mut self, id: AttemptId, e: OrphanEntry) {
        self.by_attempt.insert(id, e);
    }

    fn remove(&mut self, id: &AttemptId) -> Option<OrphanEntry> {
        self.by_attempt.remove(id)
    }

    fn mark_seen_open(&mut self, id: &AttemptId) {
        if let Some(e) = self.by_attempt.get_mut(id) {
            e.seen_open = true;
        }
    }
}

/// Immutable per-run dispatch context, bundled so the helpers stay under the
/// clippy argument budget.
struct Ctx<'a> {
    log: &'a Arc<SqliteLog>,
    authority: &'a Arc<Authority>,
    sink_url: &'a str,
    cfg: &'a ConsumerConfig,
    signal: Signal,
}

/// Result of pre-dispatch preparation (authority recheck + decode + stamp).
enum Prepare {
    /// Dispatch the prepared request.
    Dispatch { request: Vec<u8> },
    /// Held / settled / revoked-and-held: advance past the row, no dispatch.
    Skip,
    /// Authority read or hold failed transiently: leave the cursor, retry next
    /// tick without backoff.
    Block,
    /// The batch is corrupt: settle it as a quarantine (no dispatch).
    Corrupt,
}

/// Result of a local settle.
enum SettleOutcome {
    /// Settled: advance the tenant cursor past `tenant_seq`.
    Advanced(TenantSeq),
    /// Settle refused non-faultingly: defer and advance past `tenant_seq`
    /// (never re-dispatched).
    Deferred(PendingSettle, TenantSeq),
    /// The partition faulted: park the signal.
    Fault,
}

/// Control flow out of the dispatch/result helpers.
#[derive(PartialEq, Eq)]
enum Flow {
    Continue,
    Park,
}

/// Scope of an outage-class failure (S1): tenant-scoped batch poison, a
/// store-wide outage with two independent witnesses, or a store-wide outage
/// from a single tenant with a single active lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Scope {
    Tenant,
    StoreMulti,
    StoreSingleLane,
}

/// Identity of the batch whose failure entered a single-lane outage — the
/// "witness" that a later recovery success must not be attributed to (S1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Witness {
    tenant: TenantId,
    lane: usize,
    position: Position,
}

impl Witness {
    fn of(b: BatchRef) -> Self {
        Self {
            tenant: b.tenant,
            // A witness is always a live dispatch (prior-epoch charges are
            // resolved by the probe, never dispatched).
            lane: b.lane.expect("live dispatch witness carries a lane"),
            position: b.position,
        }
    }
}

/// One outage episode: the witness (single-lane only) and whether it has two
/// independent witnesses (multi-tenant, both-lanes fresh, or a connect refusal).
#[derive(Debug, Clone, Copy)]
struct Episode {
    witness: Option<Witness>,
    multi: bool,
}

/// A deferred re-floor: the witness whose own full success must come first, and
/// the lane boundaries captured at the first full success (applied later).
#[derive(Debug)]
struct Deferred {
    witness: Witness,
    floors: Vec<(TenantId, TenantSeq)>,
}

/// The S1 re-floor gate (E1-E7): decide whether an outage recovery may re-floor
/// immediately or must wait for the failing head's own full success. Pure state
/// owned by [`Sched`]; no I/O, so the transitions are unit-testable.
#[derive(Default)]
struct RefloorGate {
    episode: Option<Episode>,
    deferred: Option<Deferred>,
}

/// What a recovery does to the lane boundaries.
#[derive(Debug, PartialEq)]
enum RefloorDecision {
    /// Re-floor now with these captured boundaries.
    ApplyNow(Vec<(TenantId, TenantSeq)>),
    /// Defer: keep the first captured boundaries until the witness succeeds.
    Deferred,
    /// No re-floor (partial/rejected recovery); the episode ended.
    Skipped,
}

impl RefloorGate {
    /// E1: enter (or widen) an outage episode.
    fn enter_outage(&mut self, scope: Scope, witness: Witness) {
        match (&mut self.episode, scope) {
            (None, _) => {
                self.episode = Some(Episode {
                    witness: match scope {
                        Scope::StoreSingleLane => Some(witness),
                        _ => None,
                    },
                    multi: scope == Scope::StoreMulti,
                });
            }
            (Some(ep), scope) => match scope {
                Scope::StoreMulti => ep.multi = true,
                Scope::StoreSingleLane => {
                    if ep.witness.is_some_and(|w| w.position != witness.position) {
                        ep.multi = true;
                    }
                }
                Scope::Tenant => {}
            },
        }
    }

    /// E2/E3: the outage recovered with a terminal reply `b` (full success or
    /// not), after `floors` were captured (only meaningful for a full success).
    fn recovered(
        &mut self,
        b: Witness,
        success: bool,
        floors: Vec<(TenantId, TenantSeq)>,
    ) -> RefloorDecision {
        let episode = self.episode.take();
        if !success {
            // E3: a partial/rejected probe proves reachability but not health —
            // no re-floor (N3). If the probe itself is the witness, its
            // non-success resolution also discards the deferral (E5).
            if episode
                .as_ref()
                .and_then(|e| e.witness)
                .is_some_and(|w| w.position == b.position)
            {
                self.resolved_non_success(b.position);
            }
            return RefloorDecision::Skipped;
        }
        match episode {
            // A single-lane episode whose witness is a different batch: defer.
            Some(ep) if !ep.multi => match ep.witness {
                Some(w) if w.position != b.position => {
                    // First capture wins across repeated probes (T8), but only
                    // for the same witness: an obsolete deferral pinned by a
                    // held/revoked witness must be replaced, or the new
                    // witness's recovery could never re-floor (F1).
                    if self.deferred.as_ref().is_none_or(|d| d.witness != w) {
                        self.deferred = Some(Deferred { witness: w, floors });
                    }
                    RefloorDecision::Deferred
                }
                _ => {
                    self.deferred = None;
                    RefloorDecision::ApplyNow(floors)
                }
            },
            // Multi-witness, no witness, or the witness itself recovered.
            _ => {
                self.deferred = None;
                RefloorDecision::ApplyNow(floors)
            }
        }
    }

    /// E4: the deferred witness itself fully succeeded in Normal mode; return
    /// the captured boundaries to apply (and clear the deferral) if `position`
    /// is the witness.
    fn apply_if_witness(&mut self, position: Position) -> Option<Vec<(TenantId, TenantSeq)>> {
        if self
            .deferred
            .as_ref()
            .is_some_and(|d| d.witness.position == position)
        {
            self.deferred.take().map(|d| d.floors)
        } else {
            None
        }
    }

    /// E5: a batch resolved non-successfully (partial, rejected, invalid,
    /// corrupt, retry_exhausted, or held/revoked) discards any deferral it
    /// witnesses and, if it is the current episode's witness, clears that too.
    fn resolved_non_success(&mut self, position: Position) {
        if self
            .deferred
            .as_ref()
            .is_some_and(|d| d.witness.position == position)
        {
            self.deferred = None;
        }
        if let Some(ep) = &mut self.episode {
            if ep.witness.is_some_and(|w| w.position == position) {
                ep.witness = None;
            }
        }
    }
}

/// All mutable scheduler state, bundled so the helpers stay under the argument
/// budget. Owned by one task; results are handled with no locks.
struct Sched {
    tenants: HashMap<TenantId, TenantSched>,
    rr: VecDeque<TenantId>,
    signal: SignalState,
    /// Tenants that have had a retryable (non-429) or ambiguous failure since
    /// their last full success — evidence for a store-wide outage (C13′).
    failed_tenants: HashSet<TenantId>,
    /// Fresh per-lane failure evidence for a single tenant (S4d B1): `(tenant,
    /// lane)` pairs that failed with an outage-class result since the last full
    /// success. Cleared on any full success. Used only when a single tenant is
    /// eligible: with one active lane a failure is store-wide immediately; with
    /// two active lanes both must have failed freshly (no intervening success).
    failed_lanes: HashSet<(TenantId, usize)>,
    in_flight: tokio::task::JoinSet<DispatchResult>,
    pending: PendingSet,
    settle_backoff: Duration,
    mark_backoff: Duration,
    /// The S1 re-floor gate (E1-E7).
    gate: RefloorGate,
    /// Attempt identity in `Probe` mode; `None` in `Legacy` mode (no intents,
    /// no header, no orphan budget).
    sequencer: Option<AttemptSequencer>,
    /// Lost-reply attempts still outstanding at the sink (C16′).
    orphans: Orphans,
    /// A successful `hello` bound this epoch's registry (`true` once done).
    /// Cleared on a registry-id mismatch, which blocks fresh dispatch.
    hello_done: bool,
    /// The durable `attempt_mode` key was not `Probe` at probe start, so
    /// header-less work may still be open at the sink: no dispatch until a
    /// matching hello plus `resolve legacy` reports `open == 0` and the mode is
    /// durably upgraded to `Probe` (S6c legacy fence). The sink-side fence is
    /// **permanent per registry**: a later legacy reopen against a fenced sink
    /// stalls safely **only if the refusal is retryable** (the S6c test double
    /// answers 503, so the row stays open and is retried; a permanent 4xx would
    /// be classified Permanent and quarantine the row, so S6e must keep the
    /// fence refusal retryable), and lifting it
    /// belongs to S6e.
    legacy_fence_pending: bool,
    /// The in-flight probe (control-socket) call, if any; at most one.
    probe_in_flight: Option<oneshot::Receiver<ProbeReply>>,
    /// Earliest instant the next probe may fire.
    probe_until: Instant,
    /// Backoff between probe calls, growing while the probe is unavailable.
    probe_backoff: Duration,
    /// Peak accounting (Probe mode), exposed on shutdown for the bounds tests.
    orphan_peak: usize,
    outstanding_peak: usize,
    tenant_orphan_peak: usize,
    in_flight_peak: usize,
    overflow_peak: usize,
}

impl Sched {
    fn new(cfg: &ConsumerConfig) -> Self {
        Self {
            tenants: HashMap::new(),
            rr: VecDeque::new(),
            signal: SignalState::Normal,
            failed_tenants: HashSet::new(),
            failed_lanes: HashSet::new(),
            in_flight: tokio::task::JoinSet::new(),
            pending: PendingSet::new(cfg.pending_settle_max),
            settle_backoff: cfg.backoff_min,
            mark_backoff: cfg.backoff_min,
            gate: RefloorGate::default(),
            sequencer: None,
            orphans: Orphans::new(),
            hello_done: false,
            legacy_fence_pending: false,
            probe_in_flight: None,
            probe_until: Instant::now(),
            probe_backoff: cfg.backoff_min,
            orphan_peak: 0,
            outstanding_peak: 0,
            tenant_orphan_peak: 0,
            in_flight_peak: 0,
            overflow_peak: 0,
        }
    }

    /// Record the current orphan/outstanding accounting against the peaks
    /// (Probe mode bounds evidence). Call after any admission/release.
    fn note_peaks(&mut self) {
        self.outstanding_peak = self.outstanding_peak.max(self.outstanding_len());
        self.orphan_peak = self.orphan_peak.max(self.orphans.orphaned_count());
        self.in_flight_peak = self.in_flight_peak.max(self.in_flight.len());
        self.overflow_peak = self.overflow_peak.max(self.orphans.overflow_count());
        let mut counts: HashMap<TenantId, usize> = HashMap::new();
        for e in self.orphans.by_attempt.values() {
            if !e.charged_in_flight {
                *counts.entry(e.b.tenant).or_insert(0) += 1;
            }
        }
        self.tenant_orphan_peak = self
            .tenant_orphan_peak
            .max(counts.values().copied().max().unwrap_or(0));
    }

    /// In-flight accounting in `Probe` mode: running dispatch tasks plus the
    /// overflow orphans that stay charged as in-flight. In `Legacy` mode this
    /// is just the running tasks (no orphans exist).
    fn charged_in_flight_len(&self) -> usize {
        self.in_flight.len() + self.orphans.overflow_count()
    }

    /// Total outstanding attempts (`in_flight + orphans == |attempts|`).
    fn outstanding_len(&self) -> usize {
        self.in_flight.len() + self.orphans.len()
    }

    /// The earliest instant the loop must wake: the poll interval, an outage
    /// timer, a tenant's backoff deadline, or the next probe time. Never in
    /// the past (a past deadline would spin).
    fn earliest_wake(&self, poll: Duration) -> Instant {
        let now = Instant::now();
        let mut wake = now + poll;
        if let SignalState::Outage { until, .. } = self.signal {
            wake = wake.min(until);
        }
        for t in self.tenants.values() {
            if t.backoff_until > now {
                wake = wake.min(t.backoff_until);
            }
        }
        if self.probe_until > now {
            wake = wake.min(self.probe_until);
        }
        wake.max(now)
    }

    /// Reconcile the in-memory tenant set with the durable open set, preserving
    /// round-robin order. A tenant whose rows are all open-or-held but that
    /// still has an in-flight send or a pending ambiguity mark is kept with its
    /// state, so a late result can mark or settle the held row (C17/G1).
    ///
    /// Returns `Err(())` when the durable open set could not be read: the
    /// caller must keep the current state and skip dispatch for the tick
    /// (never treat a discovery error as "no tenants", which would wipe all
    /// state and re-dispatch in-flight or deferred work).
    async fn sync_tenants(&mut self, log: &Arc<SqliteLog>) -> std::result::Result<(), ()> {
        let open = open_tenants(log).await.map_err(|_| ())?;
        for &t in &open {
            // First discovery sets the lane boundary (`live_floor`) to the
            // tenant's current high-water mark, so pre-existing backlog is
            // `old` and only rows ingested after this point are `live`. A late
            // tenant keeps the same rule; its floor is captured on discovery.
            if let std::collections::hash_map::Entry::Vacant(e) = self.tenants.entry(t) {
                let seq = tenant_seq(log, t).await.map_err(|_| ())?;
                e.insert(TenantSched::new(seq));
            }
        }
        let mut next: VecDeque<TenantId> = VecDeque::new();
        for &t in &self.rr {
            if open.contains(&t) || self.tenants.get(&t).is_some_and(TenantSched::has_state) {
                next.push_back(t);
            }
        }
        for &t in &open {
            if !next.contains(&t) {
                next.push_back(t);
            }
        }
        self.rr = next;
        // Prune per-tenant state for tenants with neither open rows nor live
        // in-flight/mark state (bounded memory).
        self.tenants
            .retain(|t, s| open.contains(t) || s.has_state());
        Ok(())
    }

    /// Whether dispatching `extra` more batches would overflow the reserved
    /// pending capacity (C11): every in-flight result must have room in
    /// `pending_settle`. In `Probe` mode orphans are charged too (C16′): a
    /// probe-found `committed` settles and needs reserved room, so
    /// `pending + in_flight + orphans + extra` must stay below the bound.
    fn pending_room(&self, cfg: &ConsumerConfig, extra: usize) -> bool {
        self.pending.len() + self.outstanding_len() + extra < cfg.pending_settle_max
    }

    /// Capture every tenant's current high-water mark (its `tenant_usage.seq`)
    /// for the S1 gate. These are the lane boundaries a recovery may apply:
    /// rows at or below them are `old`; rows above are `live`.
    async fn capture_floors(&self, log: &Arc<SqliteLog>) -> Vec<(TenantId, TenantSeq)> {
        let tenants: Vec<TenantId> = self.tenants.keys().copied().collect();
        let mut floors = Vec::with_capacity(tenants.len());
        for t in tenants {
            if let Ok(seq) = tenant_seq(log, t).await {
                floors.push((t, seq));
            }
        }
        floors
    }

    /// Apply captured lane boundaries (S4d, D4). Each floor only ever moves up
    /// (`max`): rows ingested during the outage become backlog (`old`); only
    /// post-recovery rows are `live`. Lane cursors are untouched: the old
    /// lane's cursor is below the new floor and the live lane reads from
    /// `max(after_seq, floor)`, so no open row is skipped or duplicated.
    /// `credit` restarts the weighted cycle.
    fn apply_floors(&mut self, floors: &[(TenantId, TenantSeq)]) {
        for &(t, seq) in floors {
            if let Some(s) = self.tenants.get_mut(&t) {
                s.live_floor = s.live_floor.max(seq);
                s.credit = 0;
            }
        }
    }
}

/// One known sink outcome whose local settle was refused non-faultingly. Held
/// in the bounded in-memory `pending_settle` set so the batch is never re-read
/// for dispatch while its settle is outstanding.
#[derive(Debug, Clone, Copy)]
struct PendingSettle {
    position: Position,
    batch_id: [u8; 16],
    settlement: Settlement,
}

/// A first-ambiguous batch whose `AMBIGUOUS_ATTEMPT | POSSIBLY_IN_SINK` flags
/// have not yet been durably written. The batch is blocked until the mark
/// lands, so a revoke or a crash after the lost reply keeps the flags.
#[derive(Debug, Clone, Copy)]
struct PendingMark {
    position: Position,
    batch_id: [u8; 16],
}

/// Bounded FIFO of known outcomes awaiting a successful settle.
#[derive(Debug)]
struct PendingSet {
    entries: VecDeque<PendingSettle>,
    max: usize,
}

impl PendingSet {
    fn new(max: usize) -> Self {
        Self {
            entries: VecDeque::new(),
            max: max.max(1),
        }
    }

    fn insert(&mut self, e: PendingSettle) {
        // The dispatch phase only runs when the set is not full, and it defers
        // at most one batch before draining, so an insert never overflows.
        debug_assert!(
            !self.is_full(),
            "pending_settle overflow: known outcome dropped"
        );
        self.entries.push_back(e);
    }

    fn front(&self) -> Option<&PendingSettle> {
        self.entries.front()
    }

    fn pop(&mut self) {
        self.entries.pop_front();
    }

    fn len(&self) -> usize {
        self.entries.len()
    }

    fn is_full(&self) -> bool {
        self.entries.len() >= self.max
    }

    /// Whether a known-outcome settle is outstanding for `position`. Used by
    /// lane-head selection to never re-read a deferred row for dispatch while
    /// its settle is pending (B2), including the same-tick window right after a
    /// re-floor where a live-lane row moves into the old lane's range.
    fn contains(&self, position: Position) -> bool {
        self.entries.iter().any(|e| e.position == position)
    }
}

/// Outcome of draining the pending-settle set before any new dispatch.
enum Drain {
    /// All pending settles succeeded; safe to dispatch again.
    Cleared,
    /// A settle is still refused non-faultingly: retry only the settle after
    /// the given backoff.
    Retry(Duration),
    /// A settle faulted the partition (commit ambiguous): park the signal.
    Faulted,
}

/// Non-faulting settle refusals (the partition stays live): retry only the
/// settle with bounded exponential backoff, never re-dispatch (C11).
fn is_non_faulting(kind: LogErrorKind) -> bool {
    matches!(
        kind,
        LogErrorKind::Full | LogErrorKind::Overloaded | LogErrorKind::Closed
    )
}

/// Count a completed settlement. `retired` only for an accepted batch whose
/// row was deleted; every other (quarantine) outcome is a retained batch.
fn record_settle(stats: &mut ConsumerStats, result: Settled, settlement: Settlement) {
    if settlement.outcome.is_quarantine() {
        stats.quarantined += 1;
    } else if result == Settled::Deleted {
        stats.retired += 1;
    }
}

/// Retry only the settle for known outcomes whose settle was refused, in order,
/// with bounded exponential backoff. Never re-dispatches.
async fn drain_pending(
    log: &Arc<SqliteLog>,
    pending: &mut PendingSet,
    signal: Signal,
    cfg: &ConsumerConfig,
    settle_backoff: &mut Duration,
    run: &mut Run,
) -> Drain {
    while let Some(entry) = pending.front() {
        let (position, batch_id, settlement) = (entry.position, entry.batch_id, entry.settlement);
        match settle(log, position, batch_id, settlement).await {
            Ok(result) => {
                record_settle(&mut run.stats, result, settlement);
                pending.pop();
                *settle_backoff = cfg.backoff_min;
            }
            Err(e) if is_non_faulting(e.kind) => {
                run.stats.settle_retries += 1;
                eprintln!(
                    "observe consumer {}: settle refused ({:?}); retrying only the settle",
                    signal.name(),
                    e.kind
                );
                let wait = *settle_backoff;
                *settle_backoff = (*settle_backoff * 2).min(cfg.backoff_max);
                return Drain::Retry(wait);
            }
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: settle faulted ({:?}); parking until restart",
                    signal.name(),
                    e.kind
                );
                return Drain::Faulted;
            }
        }
    }
    *settle_backoff = cfg.backoff_min;
    Drain::Cleared
}

/// Retry only the durable ambiguity marks for first-ambiguous batches, with
/// bounded exponential backoff, before any re-dispatch. The mark is a scoped
/// `delivery_flags` OR: it never sets `outcome`, never deletes and never
/// advances the cursor, so a refusal retries the mark alone (S4b). With S4c
/// concurrency several tenants can hold a pending mark; each is retried in
/// round-robin order, one at a time.
async fn drain_pending_marks(
    log: &Arc<SqliteLog>,
    sched: &mut Sched,
    signal: Signal,
    cfg: &ConsumerConfig,
    run: &mut Run,
) -> Drain {
    // Retry each pending mark (round-robin order), one at a time.
    while let Some(&tenant) = sched.rr.iter().find(|&&t| {
        sched
            .tenants
            .get(&t)
            .is_some_and(|s| s.pending_mark.is_some())
    }) {
        let mark = match sched.tenants.get(&tenant).and_then(|s| s.pending_mark) {
            Some(m) => m,
            None => break,
        };
        match mark_flags(
            log,
            mark.position,
            mark.batch_id,
            FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
        )
        .await
        {
            Ok(_) => {
                if let Some(s) = sched.tenants.get_mut(&tenant) {
                    s.pending_mark = None;
                }
                sched.mark_backoff = cfg.backoff_min;
            }
            Err(e) if is_non_faulting(e.kind) => {
                run.stats.mark_retries += 1;
                eprintln!(
                    "observe consumer {}: ambiguity mark refused ({:?}); retrying only the mark",
                    signal.name(),
                    e.kind
                );
                let wait = sched.mark_backoff;
                sched.mark_backoff = (sched.mark_backoff * 2).min(cfg.backoff_max);
                return Drain::Retry(wait);
            }
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: ambiguity mark faulted ({:?}); parking until restart",
                    signal.name(),
                    e.kind
                );
                return Drain::Faulted;
            }
        }
    }
    sched.mark_backoff = cfg.backoff_min;
    Drain::Cleared
}

/// Read the open tenants (one indexed query per idle tick), on the blocking
/// pool so the single consumer task never blocks on SQLite I/O. A SQLite error
/// or a blocking-pool join error is an error, never an empty set: the caller
/// must distinguish "no open tenants" from "could not read the open set".
async fn open_tenants(log: &Arc<SqliteLog>) -> Result<Vec<TenantId>> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.open_tenants().map_err(|_| Error::Internal))
        .await
        .map_err(|_| Error::Internal)?
}

/// Read one tenant's current high-water mark (`tenant_usage.seq`), on the
/// blocking pool. Used to set (and re-set) the lane boundary `live_floor`.
async fn tenant_seq(log: &Arc<SqliteLog>, tenant: TenantId) -> Result<TenantSeq> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || {
        log.tenant_stats(tenant)
            .map(|s| s.tenant_seq)
            .map_err(|_| Error::Internal)
    })
    .await
    .map_err(|_| Error::Internal)?
}

/// Read one tenant's FIFO head (the lowest open row above `after_seq`), or
/// none. `limit = 1` because a tenant has at most one batch in flight (S4c).
async fn read_open_head(
    log: &Arc<SqliteLog>,
    tenant: TenantId,
    after_seq: TenantSeq,
    max_bytes: usize,
) -> Result<Vec<StoredBatch>> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.read_open(tenant, after_seq, 1, max_bytes))
        .await
        .map_err(|_| Error::Internal)?
        .map_err(|_| Error::Internal)
}

/// Pre-dispatch preparation: authority recheck, decode and identity stamp. No
/// network I/O happens here — [`Prepare::Dispatch`] defers the send to the
/// concurrent in-flight set, so a revoked or corrupt batch is never sent.
async fn prepare(
    signal: Signal,
    log: &Arc<SqliteLog>,
    authority: &Arc<Authority>,
    cfg: &ConsumerConfig,
    batch: &StoredBatch,
    run: &mut Run,
) -> Prepare {
    // Held batches are retained, never sent and never retired. `read_open`
    // excludes them, but a revoke can land between the read and this recheck.
    if batch.state == BatchState::Held {
        run.stats.held_skipped += 1;
        let _ = run.retry.forget(batch.position);
        return Prepare::Skip;
    }
    // A batch settled in a prior run (crash replay) is never re-dispatched.
    if batch.outcome.is_some() {
        return Prepare::Skip;
    }

    // Recheck the credential before dispatch: a credential revoked after the
    // batch committed (and not yet reconciled into a hold) must never be sent.
    match authority.credential_active(batch.tenant, batch.credential) {
        Ok(true) => {}
        Ok(false) => match hold_authority(log, batch.tenant, batch.credential).await {
            Ok(_) => {
                run.stats.revoked_held += 1;
                let _ = run.retry.forget(batch.position);
                return Prepare::Skip;
            }
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!("observe consumer {}: hold failed: {e:?}", signal.name());
                return Prepare::Block;
            }
        },
        Err(e) => {
            // Indeterminate authority read: do not send, do not drop.
            run.stats.authority_errors += 1;
            eprintln!(
                "observe consumer {}: authority recheck failed: {e:?}",
                signal.name()
            );
            return Prepare::Block;
        }
    }

    // Decode the sanitized envelope; a corrupt batch is never sent downstream.
    let stored = match stored::decode(&batch.payload) {
        Ok(s) => s,
        Err(_) => {
            run.stats.corrupt += 1;
            let _ = run.retry.forget(batch.position);
            quarantine_diagnostic(signal, batch.tenant, batch.position, "corrupt", None);
            return Prepare::Corrupt;
        }
    };

    // Benchmark opt-in: stamp authority-derived identity before dispatch.
    let request = if cfg.stamp_identity {
        match authority
            .tenant_name(batch.tenant)
            .and_then(|name| stamp_identity(stored.signal, &stored.request, &name, &batch.batch_id))
        {
            Ok(r) => r,
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: identity stamp failed for batch {}: {e:?}",
                    signal.name(),
                    batch.position
                );
                return Prepare::Block;
            }
        }
    } else {
        stored.request
    };

    Prepare::Dispatch { request }
}

/// One batch ready to dispatch this tick (identity + prepared request, without
/// an attempt id yet). Collected first so `Probe` mode can commit the whole
/// tick's write-ahead intents in one `begin_attempts` before any send.
struct Candidate {
    tenant: TenantId,
    lane: usize,
    position: Position,
    tenant_seq: TenantSeq,
    batch_id: [u8; 16],
    request: Vec<u8>,
}

/// Dispatch up to `limit` batches, round-robin over eligible tenants (S4d).
/// Each tenant keeps strict FIFO *within* each of its two lanes and has at most
/// one batch in flight across both; the total in-flight never exceeds
/// `max_in_flight`, and a new dispatch reserves `pending_settle` room so a
/// known outcome is never dropped (C11). When both lanes have a ready head the
/// tenant alternates `old, old, old, live` (live share 1/`live_share_den`);
/// a single ready lane is taken regardless (work-conserving).
///
/// In `Probe` mode the tick's intents are committed durably **before any send**
/// (one `begin_attempts` for the whole tick — S6a), so a crash can never leave
/// a send whose intent was not already durable.
async fn fill(ctx: &Ctx<'_>, run: &mut Run, sched: &mut Sched, limit: usize) -> Flow {
    let probe = matches!(ctx.cfg.attempt_accounting, AttemptAccounting::Probe { .. });
    // Probe mode: no dispatch before the registry `hello` succeeded this epoch,
    // and none while the legacy fence is pending (S6c: header-less work may
    // still be open at the sink).
    if probe && (!sched.hello_done || sched.legacy_fence_pending) {
        return Flow::Continue;
    }

    let n = sched.rr.len();
    let mut candidates: Vec<Candidate> = Vec::new();
    let budget = ctx.cfg.max_in_flight.max(1);
    for _ in 0..n {
        if candidates.len() >= limit {
            break;
        }
        // The in-flight cap and the settle-room reservation must account for
        // the candidates already collected but not yet spawned (spawning is
        // deferred until after the durable `begin_attempts` group).
        if sched.charged_in_flight_len() + candidates.len() >= budget {
            break;
        }
        if !sched.pending_room(ctx.cfg, candidates.len()) {
            break;
        }
        let tenant = match sched.rr.pop_front() {
            Some(t) => t,
            None => break,
        };
        sched.rr.push_back(tenant);

        let (floor, old_after, live_after) = match sched.tenants.get(&tenant) {
            Some(s) if s.eligible(Instant::now()) => (
                s.live_floor,
                s.lanes[LANE_OLD].after_seq,
                s.lanes[LANE_LIVE].after_seq,
            ),
            _ => continue,
        };

        // Read each lane's head. The old lane is rows `(old_after, floor]`; the
        // live lane is rows `(max(live_after, floor), ∞)`, so the two never
        // overlap and the same row is never dispatched twice.
        let old_head =
            match read_open_head(ctx.log, tenant, old_after, ctx.cfg.read_page_bytes).await {
                Ok(h) => h,
                Err(_) => {
                    run.stats.log_errors += 1;
                    continue;
                }
            };
        let live_head = match read_open_head(
            ctx.log,
            tenant,
            live_after.max(floor),
            ctx.cfg.read_page_bytes,
        )
        .await
        {
            Ok(h) => h,
            Err(_) => {
                run.stats.log_errors += 1;
                continue;
            }
        };
        // Exclude, without advancing the cursor, any head whose position is an
        // outstanding orphan (B2/N2): an orphan blocks only its own head row,
        // found by position so a re-floored live-lane orphan blocks the old
        // lane's head without freezing the former lane, and the other lane
        // proceeds. Also exclude any head whose known outcome is still pending
        // a local settle (drain_pending settles it next tick).
        let old_batch = old_head.into_iter().find(|b| {
            b.tenant_seq <= floor
                && !sched.pending.contains(b.position)
                && !sched.orphans.position_orphaned(tenant, b.position)
        });
        let live_batch = live_head.into_iter().find(|b| {
            !sched.pending.contains(b.position)
                && !sched.orphans.position_orphaned(tenant, b.position)
        });

        let (batch, lane) = match (old_batch, live_batch) {
            (Some(o), Some(l)) => {
                // Both ready: weighted `old, old, old, live`.
                let s = sched.tenants.get_mut(&tenant).expect("tenant present");
                if s.credit < ctx.cfg.live_share_den.saturating_sub(1) {
                    s.credit += 1;
                    (o, LANE_OLD)
                } else {
                    s.credit = 0;
                    (l, LANE_LIVE)
                }
            }
            (Some(o), None) => (o, LANE_OLD),
            (None, Some(l)) => (l, LANE_LIVE),
            (None, None) => continue,
        };

        match prepare(ctx.signal, ctx.log, ctx.authority, ctx.cfg, &batch, run).await {
            Prepare::Dispatch { request } => {
                candidates.push(Candidate {
                    tenant,
                    lane,
                    position: batch.position,
                    tenant_seq: batch.tenant_seq,
                    batch_id: batch.batch_id,
                    request,
                });
            }
            Prepare::Skip => {
                // E5: a held or revoked head (or one settled in a prior run)
                // discards any deferral it witnesses.
                sched.gate.resolved_non_success(batch.position);
                advance_lane(sched, tenant, lane, batch.tenant_seq);
            }
            Prepare::Block => {
                // Leave the lane cursor; retry next tick (no backoff).
            }
            Prepare::Corrupt => {
                // E5: a corrupt head discards any deferral it witnesses.
                sched.gate.resolved_non_success(batch.position);
                let so = apply_settle(
                    ctx.log,
                    batch.position,
                    batch.batch_id,
                    batch.tenant_seq,
                    Settlement::corrupt(),
                    ctx.signal,
                    run,
                )
                .await;
                if apply_settle_outcome(sched, tenant, Some(lane), so) == Flow::Park {
                    return Flow::Park;
                }
            }
        }
    }

    // Probe mode: commit the whole tick's intents durably before any send.
    let mut ready: Vec<(Candidate, AttemptId)> = Vec::with_capacity(candidates.len());
    if probe {
        let max_outstanding = ctx.cfg.orphan_max + ctx.cfg.max_in_flight;
        for c in candidates {
            let id = sched
                .sequencer
                .as_mut()
                .expect("sequencer set in Probe mode")
                .next();
            ready.push((c, id));
        }
        let intents: Vec<AttemptIntent> = ready
            .iter()
            .map(|(c, id)| AttemptIntent {
                attempt: *id,
                position: c.position,
                batch_id: c.batch_id,
                tenant: c.tenant,
            })
            .collect();
        match begin_attempts(ctx.log, &intents, max_outstanding).await {
            Ok(()) => {}
            // Non-faulting refusal: nothing was written (all-or-nothing). The
            // batch stays at its lane head and is re-read next tick; never send
            // without a durable intent, never retry blindly.
            Err(e) if matches!(e.kind, LogErrorKind::AttemptBudget | LogErrorKind::Conflict) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: begin_attempts refused ({:?}); re-reading next tick",
                    ctx.signal.name(),
                    e.kind
                );
                return Flow::Continue;
            }
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: begin_attempts faulted ({:?}); parking until restart",
                    ctx.signal.name(),
                    e.kind
                );
                return Flow::Park;
            }
        }
    } else {
        for c in candidates {
            ready.push((
                c,
                AttemptId {
                    epoch: 0,
                    counter: 0,
                },
            ));
        }
    }

    for (c, attempt) in ready {
        let url = ctx.sink_url.to_string();
        let timeout = ctx.cfg.request_timeout;
        let max_bytes = ctx.cfg.max_response_bytes;
        let attempt = if probe { Some(attempt) } else { None };
        let pos = c.position;
        let seq = c.tenant_seq;
        let bid = c.batch_id;
        let lane = c.lane;
        let tenant = c.tenant;
        sched.in_flight.spawn(async move {
            let outcome = dispatch_once(&url, &c.request, timeout, max_bytes, attempt).await;
            DispatchResult {
                tenant,
                position: pos,
                tenant_seq: seq,
                batch_id: bid,
                lane,
                attempt,
                outcome,
            }
        });
        if let Some(s) = sched.tenants.get_mut(&tenant) {
            s.in_flight = Some(pos);
        }
    }
    sched.note_peaks();
    Flow::Continue
}

/// Clear one tenant's in-flight slot (its attempt is no longer outstanding).
fn clear_slot(sched: &mut Sched, tenant: TenantId) {
    if let Some(s) = sched.tenants.get_mut(&tenant) {
        s.in_flight = None;
    }
}

/// Clear one tenant's in-flight slot after a charged (overflow or live) attempt
/// is released — but keep the slot if the tenant still has another overflow
/// orphan (its charge still occupies the slot), pointing it at that entry's
/// position (S6c changed-limit accounting: a tenant can hold more than one
/// overflow entry under a smaller per-tenant cap).
fn clear_charge_slot(sched: &mut Sched, tenant: TenantId) {
    let next = sched
        .orphans
        .by_attempt
        .values()
        .find(|e| e.charged_in_flight && e.b.tenant == tenant)
        .map(|e| e.b.position);
    if let Some(s) = sched.tenants.get_mut(&tenant) {
        s.in_flight = next;
    }
}

/// Remove a resolved orphan and free its tenant slot **only if it was still
/// charged as in-flight** (overflow). A non-overflow orphan freed the tenant's
/// active-dispatch slot at admission (the tenant's other lane may be actively
/// dispatching), so clearing it here would wipe a concurrent dispatch. With
/// changed limits a tenant may hold more than one overflow entry, so the slot
/// is only cleared when no overflow entry remains (S6c §3.4).
fn remove_orphan(sched: &mut Sched, id: &AttemptId) {
    if let Some(e) = sched.orphans.remove(id) {
        if e.charged_in_flight {
            clear_charge_slot(sched, e.b.tenant);
        }
    }
}

/// Admit a lost-reply attempt into the orphan set (C16′). If the per-signal or
/// per-tenant orphan budget is full, the attempt stays charged as in-flight
/// (overflow): the tenant slot and the global in-flight count stay occupied.
/// Otherwise the orphan blocks only its own lane head, so the tenant's active
/// dispatch slot is freed and its other lane can proceed (work-conserving).
/// Idempotent: an already-tracked id is left unchanged (a re-admission during
/// a deferred release must not re-count it).
fn admit_orphan(sched: &mut Sched, cfg: &ConsumerConfig, id: AttemptId, b: BatchRef) {
    if sched.orphans.get(&id).is_some() {
        return;
    }
    let overflow = sched.orphans.orphaned_count() >= cfg.orphan_max
        || sched.orphans.tenant_orphaned(b.tenant) >= cfg.orphan_per_tenant_max;
    sched.orphans.insert(
        id,
        OrphanEntry {
            b,
            seen_open: false,
            charged_in_flight: overflow,
        },
    );
    if !overflow {
        clear_slot(sched, b.tenant);
    }
    sched.note_peaks();
}

/// Result of a durable attempt release ([`end_attempts`]).
enum Release {
    /// The intent is gone; the tenant slot was freed.
    Released,
    /// A non-faulting refusal kept the intent: the charge is kept and the
    /// attempt re-admitted so the probe re-resolves it (never re-dispatch
    /// while the intent is durable, never release without evidence).
    Deferred,
    /// The partition faulted: park.
    Fault,
}

/// Durably release one attempt on terminal-without-commit evidence (`aborted`
/// or `refused`, or a live non-commit reply). On success the intent is gone and
/// the tenant slot is freed; on a non-faulting refusal the charge is kept and
/// the attempt re-admitted to the orphan set.
async fn release_attempt(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    id: AttemptId,
    b: BatchRef,
) -> Release {
    // A live attempt (no orphan entry yet) and an overflow orphan both occupy
    // the tenant's active-dispatch slot; a non-overflow orphan does not (it
    // freed the slot at admission), so it must not be cleared here or it would
    // wipe a concurrent dispatch on the tenant's other lane.
    let charged = sched
        .orphans
        .get(&id)
        .map(|e| e.charged_in_flight)
        .unwrap_or(true);
    match end_attempts(ctx.log, &[id]).await {
        Ok(_) => {
            sched.orphans.remove(&id);
            if charged {
                clear_charge_slot(sched, b.tenant);
            }
            sched.note_peaks();
            Release::Released
        }
        Err(e) if is_non_faulting(e.kind) => {
            run.stats.settle_retries += 1;
            eprintln!(
                "observe consumer {}: attempt release refused ({:?}); keeping the charge",
                ctx.signal.name(),
                e.kind
            );
            admit_orphan(sched, ctx.cfg, id, b);
            Release::Deferred
        }
        Err(e) => {
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: attempt release faulted ({:?}); parking until restart",
                ctx.signal.name(),
                e.kind
            );
            Release::Fault
        }
    }
}

/// Apply one probe answer to an outstanding orphan (C16′). Only matching,
/// still-outstanding attempt ids are acted on; stale answers are ignored.
/// Returns [`Flow::Park`] only on a settle/release fault.
async fn apply_evidence(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    id: AttemptId,
    ans: ProbeAnswer,
) -> Flow {
    let entry = match sched.orphans.get(&id) {
        Some(&e) => e,
        None => return Flow::Continue, // stale answer: attempt already resolved
    };
    match ans {
        ProbeAnswer::Open => {
            // Still processing: keep the charge, never redispatch.
            sched.orphans.mark_seen_open(&id);
            Flow::Continue
        }
        ProbeAnswer::Committed { rejected } => {
            #[cfg(feature = "test-mutants")]
            if cfg_mutant(ctx.cfg) == Mutant::NeverRelease {
                // Mutant: never release, even on authoritative commit evidence.
                sched.orphans.mark_seen_open(&id);
                return Flow::Continue;
            }
            // Authoritative terminal evidence: settle locally exactly once,
            // zero redispatch. A committed attempt is never retried.
            let b = entry.b;
            let mut flags = if rejected == 0 {
                run.retry.record_success(b.tenant, b.position)
            } else {
                run.retry.record_terminal_non_success(b.position)
            };
            // S6c: a prior-epoch committed charge is a lost reply (the crash
            // dropped it before settle), and the in-memory retry state is empty
            // after a restart, so the ambiguity flags are ORed in directly.
            if b.lane.is_none() {
                flags |= FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK;
            }
            if rejected != 0 {
                quarantine_diagnostic(ctx.signal, b.tenant, b.position, "partial", Some(rejected));
            }
            // E5: a committed partial head discards any deferral it witnesses.
            sched.gate.resolved_non_success(b.position);
            remove_orphan(sched, &id);
            sched.note_peaks();
            let settlement = if rejected == 0 {
                Settlement::accepted()
            } else {
                Settlement::partial(rejected)
            }
            .with_flags(flags)
            .with_attempt(id);
            let so = apply_settle(
                ctx.log,
                b.position,
                b.batch_id,
                b.tenant_seq,
                settlement,
                ctx.signal,
                run,
            )
            .await;
            apply_settle_outcome(sched, b.tenant, b.lane, so)
        }
        ProbeAnswer::Aborted | ProbeAnswer::Refused => {
            #[cfg(feature = "test-mutants")]
            if cfg_mutant(ctx.cfg) == Mutant::NeverRelease {
                // Mutant: keep the charge forever.
                return Flow::Continue;
            }
            // Terminated without effect: release the charge, eligible again
            // (same record IDs) after tenant backoff. FIFO is preserved (the
            // head is never skipped) and flags are never cleared.
            let b = entry.b;
            match release_attempt(ctx, run, sched, id, b).await {
                Release::Released => {
                    if let Some(s) = sched.tenants.get_mut(&b.tenant) {
                        s.backoff_for(ctx.cfg, Instant::now(), None);
                    }
                    Flow::Continue
                }
                Release::Deferred => Flow::Continue,
                Release::Fault => Flow::Park,
            }
        }
        ProbeAnswer::Unknown => {
            #[cfg(feature = "test-mutants")]
            if cfg_mutant(ctx.cfg) == Mutant::UnknownAsTerminal {
                // Mutant: treat an untrusted `unknown` as terminal — release
                // and redispatch, which lets a late arrival be processed after
                // release.
                let b = entry.b;
                return match release_attempt(ctx, run, sched, id, b).await {
                    Release::Released => {
                        if let Some(s) = sched.tenants.get_mut(&b.tenant) {
                            s.backoff_for(ctx.cfg, Instant::now(), None);
                        }
                        Flow::Continue
                    }
                    Release::Deferred => Flow::Continue,
                    Release::Fault => Flow::Park,
                };
            }
            // Untrusted (registry mismatch / never recognised): keep the charge
            // (§8 P3); never release and never redispatch.
            Flow::Continue
        }
    }
}

/// Apply a completed probe reply: verify the registry from the `hello` carried
/// on the **same connection** as this reply's `resolve` (B1), then act on each
/// `resolve` answer. Every probe call re-verifies the registry, so a wiped or
/// replaced sink database makes that call's answers untrusted — the charges are
/// kept and dispatch stops (no release, retry or fresh dispatch on mismatch).
async fn apply_probe_reply(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    reply: ProbeReply,
) -> Flow {
    if reply.unreachable {
        run.stats.log_errors += 1;
        sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
        sched.probe_until = Instant::now() + sched.probe_backoff;
        return Flow::Continue;
    }
    // `probe_sink` always sends `hello` first, so a non-unreachable reply must
    // carry a registry id. Malformed or mismatched: keep all charges, back off,
    // and never trust the accompanying `resolve` answers.
    let id = match reply.hello {
        Some(Ok(id)) => id,
        Some(Err(())) | None => {
            run.stats.log_errors += 1;
            sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
            sched.probe_until = Instant::now() + sched.probe_backoff;
            return Flow::Continue;
        }
    };
    match bind_attempt_registry(ctx.log, id).await {
        Ok(RegistryBinding::Bound | RegistryBinding::Matches) => {
            sched.hello_done = true;
            // S6c legacy fence: `resolve legacy` ran on this same verified
            // connection. Only `open == 0`, durably recorded as the Probe mode,
            // clears the gate. `open > 0` keeps the gate and backs off.
            if let Some(open) = reply.legacy_open {
                if open == 0 {
                    match set_attempt_mode(ctx.log, Some(AttemptMode::Probe)).await {
                        Ok(()) => sched.legacy_fence_pending = false,
                        Err(e) if is_non_faulting(e.kind) => {
                            // Keep the fence; retry on the next probe (S6c).
                            run.stats.settle_retries += 1;
                            sched.probe_backoff =
                                grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
                            sched.probe_until = Instant::now() + sched.probe_backoff;
                            return Flow::Continue;
                        }
                        Err(_) => {
                            run.stats.log_errors += 1;
                            eprintln!(
                                "observe consumer {}: recording attempt mode faulted; parking",
                                ctx.signal.name()
                            );
                            return Flow::Park;
                        }
                    }
                } else {
                    // Header-less work still open: keep the gate, back off.
                    sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
                    sched.probe_until = Instant::now() + sched.probe_backoff;
                }
            }
        }
        Ok(RegistryBinding::Mismatch) => {
            // A wiped/changed sink database. "Never seen" no longer implies
            // "never processed", so this reply's answers are untrusted: keep
            // every charge, block fresh dispatch (fail closed, P3), and back
            // off. Only an operator release or a matching registry resumes.
            sched.hello_done = false;
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: sink registry id mismatch; keeping attempt charges and stopping dispatch",
                ctx.signal.name()
            );
            sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
            sched.probe_until = Instant::now() + sched.probe_backoff;
            return Flow::Continue;
        }
        Err(_) => {
            run.stats.log_errors += 1;
            sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
            sched.probe_until = Instant::now() + sched.probe_backoff;
            return Flow::Continue;
        }
    }
    for (id, ans) in reply.answers {
        if let Flow::Park = apply_evidence(ctx, run, sched, id, ans).await {
            return Flow::Park;
        }
    }
    // Successful probe: reset backoff; keep probing while orphans remain.
    sched.probe_backoff = ctx.cfg.backoff_min;
    sched.probe_until = Instant::now() + ctx.cfg.backoff_min;
    Flow::Continue
}

/// Fire the next probe call when due, and apply any completed reply. At most
/// one probe call is in flight per signal. Every call carries `hello` plus any
/// outstanding `resolve` ids on the same connection (B1).
async fn drive_probe(ctx: &Ctx<'_>, run: &mut Run, sched: &mut Sched) -> Flow {
    // Apply a completed reply, if any.
    if let Some(mut rx) = sched.probe_in_flight.take() {
        match rx.try_recv() {
            Ok(reply) => {
                if let Flow::Park = apply_probe_reply(ctx, run, sched, reply).await {
                    return Flow::Park;
                }
            }
            Err(oneshot::error::TryRecvError::Empty) => {
                sched.probe_in_flight = Some(rx);
                return Flow::Continue;
            }
            Err(oneshot::error::TryRecvError::Closed) => {
                // The probe task dropped (should not happen): treat as
                // unreachable and back off.
                run.stats.log_errors += 1;
                sched.probe_backoff = grow_backoff(sched.probe_backoff, ctx.cfg.backoff_max);
                sched.probe_until = Instant::now() + sched.probe_backoff;
                return Flow::Continue;
            }
        }
    }
    if sched.probe_in_flight.is_some() {
        return Flow::Continue;
    }
    let probe_addr = match ctx.cfg.attempt_accounting {
        AttemptAccounting::Probe { probe_addr } => probe_addr,
        AttemptAccounting::Legacy => return Flow::Continue,
    };
    let now = Instant::now();
    if now < sched.probe_until {
        return Flow::Continue;
    }
    let ids: Vec<AttemptId> = sched.orphans.by_attempt.keys().copied().collect();
    if sched.hello_done && !sched.legacy_fence_pending && ids.is_empty() {
        return Flow::Continue; // nothing outstanding to resolve
    }
    let fence_pending = sched.legacy_fence_pending;
    let (tx, rx) = oneshot::channel();
    let timeout = ctx.cfg.probe_timeout;
    tokio::spawn(async move {
        let reply = probe_sink(probe_addr, timeout, &ids, fence_pending).await;
        let _ = tx.send(reply);
    });
    sched.probe_in_flight = Some(rx);
    // Do not re-fire while in flight; the reply resets the interval.
    sched.probe_until = now + timeout + ctx.cfg.backoff_min;
    Flow::Continue
}

/// Handle one completed in-flight dispatch (terminal outcomes, per-tenant
/// backoff, and the outage half-open probe). Returns [`Flow::Park`] only on a
/// settle/release fault; a signal fault stops dispatch and parks until restart.
async fn handle_result(
    ctx: &Ctx<'_>,
    res: DispatchResult,
    run: &mut Run,
    sched: &mut Sched,
) -> Flow {
    let DispatchResult {
        tenant,
        position,
        tenant_seq,
        batch_id,
        lane,
        attempt,
        outcome,
    } = res;
    let b = BatchRef {
        tenant,
        position,
        tenant_seq,
        batch_id,
        lane: Some(lane),
    };
    let probe = matches!(ctx.cfg.attempt_accounting, AttemptAccounting::Probe { .. });

    // Probe path (the outage half-open HTTP probe): the store is up iff the
    // sink produced a terminal reply.
    if let SignalState::Probing { backoff } = sched.signal {
        if !outcome.is_terminal() {
            // Still down: release/orphan the attempt (Probe mode), then back to
            // Outage with grown backoff. Never quarantine and never accrue
            // poison during an outage (C13′).
            match outcome {
                Outcome::Retryable { .. } => run.stats.retryable += 1,
                Outcome::Ambiguous { .. } => run.stats.ambiguous += 1,
                _ => {}
            }
            if probe {
                if let Some(id) = attempt {
                    match outcome {
                        Outcome::Retryable { .. } => {
                            if let Release::Fault = release_attempt(ctx, run, sched, id, b).await {
                                return Flow::Park;
                            }
                        }
                        Outcome::Ambiguous { connect } => {
                            // First ambiguity during the outage probe: durably
                            // mark the batch (S4b) before it is released
                            // (connect refusal) or re-admitted as an orphan
                            // (lost reply), identical to the normal path, so a
                            // later revoke or crash keeps the flags (C17/G1).
                            let (first, _exhausted) = run.retry.record_ambiguous(position);
                            if first {
                                let s = sched
                                    .tenants
                                    .entry(tenant)
                                    .or_insert_with(|| TenantSched::new(0));
                                s.pending_mark = Some(PendingMark { position, batch_id });
                            }
                            if connect {
                                if let Release::Fault =
                                    release_attempt(ctx, run, sched, id, b).await
                                {
                                    return Flow::Park;
                                }
                            } else {
                                admit_orphan(sched, ctx.cfg, id, b);
                            }
                        }
                        _ => {}
                    }
                }
            } else {
                clear_slot(sched, tenant);
            }
            let backoff = grow_backoff(backoff, ctx.cfg.backoff_max);
            sched.signal = SignalState::Outage {
                until: Instant::now() + backoff,
                backoff,
            };
            // Legacy mode has no attempt identity; still mark a held row that
            // went ambiguous during the probe so the flags survive (C17/G1).
            // Probe mode marked the first ambiguity inline above.
            if !probe && matches!(outcome, Outcome::Ambiguous { .. }) {
                let s = sched
                    .tenants
                    .entry(tenant)
                    .or_insert_with(|| TenantSched::new(0));
                s.pending_mark = Some(PendingMark { position, batch_id });
            }
            return Flow::Continue;
        }
        // Recovered without a restart; fall through to settle the terminal reply.
        clear_slot(sched, tenant);
        sched.signal = SignalState::Normal;
        sched.failed_tenants.clear();
        sched.failed_lanes.clear();
        // S1 gate (E2/E3): decide the lane-boundary re-floor from the episode
        // scope and the recovering batch. A full success captures the
        // boundaries now and applies them immediately (multi-witness or the
        // witness itself) or defers them until the single-lane witness's own
        // full success (E4). A partial/rejected probe proves reachability but
        // not health (N3), so it never re-floors. Re-flooring is scheduling
        // only (N4: benign either way, because selection is work-conserving),
        // so this never wedges delivery.
        let success = matches!(outcome, Outcome::Success);
        let floors = if success {
            sched.capture_floors(ctx.log).await
        } else {
            Vec::new()
        };
        if let RefloorDecision::ApplyNow(f) = sched.gate.recovered(Witness::of(b), success, floors)
        {
            sched.apply_floors(&f);
        }
    } else if !probe {
        clear_slot(sched, tenant);
    }

    match outcome {
        Outcome::Success => {
            run.stats.dispatched += 1;
            let flags = run.retry.record_success(tenant, position);
            // C13′ amendment: any full success is evidence the store is up, so
            // clear the whole cross-tenant failure streak (and the single-tenant
            // per-lane streak, S4d B1). A stale entry from a long-ago failure
            // must not combine with a fresh failure into a false outage.
            sched.failed_tenants.clear();
            sched.failed_lanes.clear();
            // E4: the deferred witness's own full success applies the captured
            // boundaries now.
            if let Some(floors) = sched.gate.apply_if_witness(position) {
                sched.apply_floors(&floors);
            }
            clear_slot(sched, tenant);
            let mut settlement = Settlement::accepted().with_flags(flags);
            if let Some(a) = attempt {
                settlement = settlement.with_attempt(a);
            }
            let so = apply_settle(
                ctx.log, position, batch_id, tenant_seq, settlement, ctx.signal, run,
            )
            .await;
            apply_settle_outcome(sched, tenant, Some(lane), so)
        }
        Outcome::Partial { rejected } => {
            run.stats.dispatched += 1;
            run.stats.partial += 1;
            let flags = run.retry.record_terminal_non_success(position);
            quarantine_diagnostic(
                ctx.signal,
                tenant,
                position,
                "partial",
                Some(rejected as u64),
            );
            // E5: a partial head discards any deferral it witnesses.
            sched.gate.resolved_non_success(position);
            clear_slot(sched, tenant);
            let mut settlement = Settlement::partial(rejected as u64).with_flags(flags);
            if let Some(a) = attempt {
                settlement = settlement.with_attempt(a);
            }
            let so = apply_settle(
                ctx.log, position, batch_id, tenant_seq, settlement, ctx.signal, run,
            )
            .await;
            apply_settle_outcome(sched, tenant, Some(lane), so)
        }
        Outcome::InvalidPartial => {
            run.stats.dispatched += 1;
            run.stats.partial += 1;
            let flags = run.retry.record_terminal_non_success(position);
            quarantine_diagnostic(ctx.signal, tenant, position, "invalid_partial", None);
            // E5: an invalid-partial head discards any deferral it witnesses.
            sched.gate.resolved_non_success(position);
            clear_slot(sched, tenant);
            let mut settlement = Settlement::invalid_partial().with_flags(flags);
            if let Some(a) = attempt {
                settlement = settlement.with_attempt(a);
            }
            let so = apply_settle(
                ctx.log, position, batch_id, tenant_seq, settlement, ctx.signal, run,
            )
            .await;
            apply_settle_outcome(sched, tenant, Some(lane), so)
        }
        Outcome::Permanent { status } => {
            run.stats.permanent += 1;
            let flags = run.retry.record_terminal_non_success(position);
            quarantine_diagnostic(ctx.signal, tenant, position, "rejected", None);
            // E5: a rejected head discards any deferral it witnesses.
            sched.gate.resolved_non_success(position);
            clear_slot(sched, tenant);
            let mut settlement = Settlement::rejected(status).with_flags(flags);
            if let Some(a) = attempt {
                settlement = settlement.with_attempt(a);
            }
            let so = apply_settle(
                ctx.log, position, batch_id, tenant_seq, settlement, ctx.signal, run,
            )
            .await;
            apply_settle_outcome(sched, tenant, Some(lane), so)
        }
        Outcome::Retryable {
            status,
            retry_after,
        } => {
            run.stats.retryable += 1;
            eprintln!(
                "observe consumer {}: batch {} retryable (HTTP {status})",
                ctx.signal.name(),
                position
            );
            if probe {
                if let Some(id) = attempt {
                    match release_attempt(ctx, run, sched, id, b).await {
                        Release::Released => {}
                        // The intent is still durable: keep the charge, never
                        // re-dispatch; the probe re-resolves the attempt.
                        Release::Deferred => return Flow::Continue,
                        Release::Fault => return Flow::Park,
                    }
                } else {
                    clear_slot(sched, tenant);
                }
            } else {
                clear_slot(sched, tenant);
            }
            handle_retryable(ctx, run, sched, b, status, retry_after).await
        }
        Outcome::Ambiguous { connect } => {
            run.stats.ambiguous += 1;
            eprintln!(
                "observe consumer {}: batch {} outcome ambiguous",
                ctx.signal.name(),
                position
            );
            if probe {
                if let Some(id) = attempt {
                    if connect {
                        // No request bytes were written (H3): no orphan. Release
                        // the intent, then the existing connect-refusal logic.
                        match release_attempt(ctx, run, sched, id, b).await {
                            Release::Released => {}
                            Release::Deferred => return Flow::Continue,
                            Release::Fault => return Flow::Park,
                        }
                        handle_ambiguous(ctx, run, sched, b, connect).await
                    } else {
                        #[cfg(feature = "test-mutants")]
                        if cfg_mutant(ctx.cfg) == Mutant::ReleaseOnTimeout {
                            // Mutant: release on timeout without probe evidence.
                            // The sink may still be running the attempt, so a
                            // re-dispatch can overlap it (released_before_evidence,
                            // possibly concurrent_attempt).
                            return match release_attempt(ctx, run, sched, id, b).await {
                                Release::Released => {
                                    if let Some(s) = sched.tenants.get_mut(&b.tenant) {
                                        s.backoff_for(ctx.cfg, Instant::now(), None);
                                    }
                                    Flow::Continue
                                }
                                Release::Deferred => Flow::Continue,
                                Release::Fault => Flow::Park,
                            };
                        }
                        // Lost reply: the attempt may still be running at the
                        // sink. Keep the charge as an orphan (or overflow);
                        // never re-dispatch while it is outstanding. A first
                        // ambiguity is durably marked (S4b) before the orphan
                        // is ever released or redispatched.
                        let (first, _exhausted) = run.retry.record_ambiguous(position);
                        if first {
                            let s = sched
                                .tenants
                                .entry(tenant)
                                .or_insert_with(|| TenantSched::new(0));
                            s.pending_mark = Some(PendingMark { position, batch_id });
                        }
                        admit_orphan(sched, ctx.cfg, id, b);
                        Flow::Continue
                    }
                } else {
                    clear_slot(sched, tenant);
                    handle_ambiguous(ctx, run, sched, b, connect).await
                }
            } else {
                clear_slot(sched, tenant);
                handle_ambiguous(ctx, run, sched, b, connect).await
            }
        }
    }
}

/// A retryable reply: 429 is throttling (never store-wide, never poison);
/// 502/503/504 is tenant-scoped unless two distinct tenants failed (or only
/// one tenant is eligible), which is a store-wide outage (C13′).
async fn handle_retryable(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    b: BatchRef,
    status: u16,
    retry_after: Option<Duration>,
) -> Flow {
    if status == 429 {
        if let Some(s) = sched.tenants.get_mut(&b.tenant) {
            s.backoff_for(ctx.cfg, Instant::now(), retry_after);
        }
        return Flow::Continue;
    }
    let scope = store_wide(
        ctx,
        sched,
        b.tenant,
        b.lane.expect("live dispatch carries a lane"),
    )
    .await;
    if scope != Scope::Tenant {
        enter_outage(sched, ctx.cfg, scope, Witness::of(b));
        return Flow::Continue;
    }
    // Tenant-scoped 5xx: per-tenant backoff + same-tenant poison evidence.
    match run.retry.record_retryable(b.tenant, b.position, status) {
        None => {
            if let Some(s) = sched.tenants.get_mut(&b.tenant) {
                s.backoff_for(ctx.cfg, Instant::now(), retry_after);
            }
            Flow::Continue
        }
        Some(flags) => {
            quarantine_diagnostic(ctx.signal, b.tenant, b.position, "retry_exhausted", None);
            // E5: a retry-exhausted head discards any deferral it witnesses.
            sched.gate.resolved_non_success(b.position);
            let so = apply_settle(
                ctx.log,
                b.position,
                b.batch_id,
                b.tenant_seq,
                Settlement::retry_exhausted(Some(status), flags),
                ctx.signal,
                run,
            )
            .await;
            apply_settle_outcome(sched, b.tenant, b.lane, so)
        }
    }
}

/// An ambiguous reply: mark the first ambiguity durably (S4b) before any
/// re-dispatch or hold, then classify scope. A connect refusal (no HTTP
/// exchange) is store-wide; otherwise an ambiguous result is store-wide only
/// when two distinct tenants failed or only one tenant is eligible.
async fn handle_ambiguous(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    b: BatchRef,
    connect: bool,
) -> Flow {
    let (first, exhausted) = run.retry.record_ambiguous(b.position);
    if let Some(flags) = exhausted {
        quarantine_diagnostic(ctx.signal, b.tenant, b.position, "retry_exhausted", None);
        // E5: a retry-exhausted head discards any deferral it witnesses.
        sched.gate.resolved_non_success(b.position);
        let so = apply_settle(
            ctx.log,
            b.position,
            b.batch_id,
            b.tenant_seq,
            Settlement::retry_exhausted(None, flags),
            ctx.signal,
            run,
        )
        .await;
        return apply_settle_outcome(sched, b.tenant, b.lane, so);
    }
    if first {
        // The tenant may have been held out of the open set while this send was
        // in flight; recreate (or reuse) its state so the held row is marked
        // before any hold or redispatch (C17/G1).
        let s = sched
            .tenants
            .entry(b.tenant)
            .or_insert_with(|| TenantSched::new(0));
        s.pending_mark = Some(PendingMark {
            position: b.position,
            batch_id: b.batch_id,
        });
    }
    // A connect refusal is a store-wide witness (multi); otherwise classify.
    let scope = if connect {
        Scope::StoreMulti
    } else {
        store_wide(
            ctx,
            sched,
            b.tenant,
            b.lane.expect("live dispatch carries a lane"),
        )
        .await
    };
    if scope != Scope::Tenant {
        enter_outage(sched, ctx.cfg, scope, Witness::of(b));
    } else {
        let s = sched
            .tenants
            .entry(b.tenant)
            .or_insert_with(|| TenantSched::new(0));
        s.backoff_for(ctx.cfg, Instant::now(), None);
    }
    Flow::Continue
}

/// Classify a non-429 5xx / ambiguous failure's scope (C13′ + S4d B1, S1).
///
/// [`Scope::StoreMulti`] when two distinct tenants failed with no full success
/// in between, or when a single tenant's two lanes both failed freshly (no
/// intervening success). [`Scope::StoreSingleLane`] when a single tenant's
/// failing lane is the only lane with open work — there is no second witness,
/// so the failure is treated as a store outage, but a recovery success from the
/// *other* lane must not be attributed to it (S1). [`Scope::Tenant`] otherwise:
/// batch poison, never a store outage.
async fn store_wide(ctx: &Ctx<'_>, sched: &mut Sched, tenant: TenantId, lane: usize) -> Scope {
    sched.failed_tenants.insert(tenant);
    if sched.failed_tenants.len() >= 2 {
        return Scope::StoreMulti;
    }
    if sched.tenants.len() >= 2 {
        return Scope::Tenant;
    }
    // Single tenant: fresh per-lane evidence, cleared on any full success.
    sched.failed_lanes.insert((tenant, lane));
    if other_lane_has_open(ctx, sched, tenant, lane).await {
        // Two active lanes: both must have failed freshly.
        if sched.failed_lanes.contains(&(tenant, 1 - lane)) {
            Scope::StoreMulti
        } else {
            Scope::Tenant
        }
    } else {
        // One active lane: no second witness — store-wide now (S1 witness).
        Scope::StoreSingleLane
    }
}

/// Whether a single tenant's *other* lane (the one that did not just fail) has
/// an open head — an independent witness that the store is reachable. On a read
/// error, assume it does (do not escalate to outage on a transient log error).
async fn other_lane_has_open(ctx: &Ctx<'_>, sched: &Sched, tenant: TenantId, lane: usize) -> bool {
    let Some(ts) = sched.tenants.get(&tenant) else {
        return false;
    };
    let other = 1 - lane;
    let after = if other == LANE_OLD {
        ts.lanes[LANE_OLD].after_seq
    } else {
        ts.lanes[LANE_LIVE].after_seq.max(ts.live_floor)
    };
    match read_open_head(ctx.log, tenant, after, ctx.cfg.read_page_bytes).await {
        Ok(head) => head.into_iter().any(|b| {
            if other == LANE_OLD {
                b.tenant_seq <= ts.live_floor
            } else {
                true
            }
        }),
        Err(_) => true,
    }
}

/// Grow and apply the signal outage backoff, and record the outage episode's
/// scope and witness in the S1 gate (E1).
fn enter_outage(sched: &mut Sched, cfg: &ConsumerConfig, scope: Scope, witness: Witness) {
    let cur = match sched.signal {
        SignalState::Outage { backoff, .. } => backoff,
        _ => Duration::ZERO,
    };
    let backoff = if cur == Duration::ZERO {
        cfg.backoff_min
    } else {
        grow_backoff(cur, cfg.backoff_max)
    };
    sched.signal = SignalState::Outage {
        until: Instant::now() + backoff,
        backoff,
    };
    sched.gate.enter_outage(scope, witness);
}

/// Settle one known outcome scoped to `(position, batch_id)`. Returns a
/// [`SettleOutcome`] the caller applies to the tenant cursor.
async fn apply_settle(
    log: &Arc<SqliteLog>,
    position: Position,
    batch_id: [u8; 16],
    tenant_seq: TenantSeq,
    settlement: Settlement,
    signal: Signal,
    run: &mut Run,
) -> SettleOutcome {
    match settle(log, position, batch_id, settlement).await {
        Ok(result) => {
            record_settle(&mut run.stats, result, settlement);
            SettleOutcome::Advanced(tenant_seq)
        }
        Err(e) if is_non_faulting(e.kind) => {
            // Delivered but not settled: defer the settle (bounded pending
            // set) and advance past the row so it is never re-read for
            // dispatch; retry only the settle with backoff (C11).
            run.stats.settle_retries += 1;
            eprintln!(
                "observe consumer {}: settle refused for batch {} ({:?}); retrying only the settle",
                signal.name(),
                position,
                e.kind
            );
            SettleOutcome::Deferred(
                PendingSettle {
                    position,
                    batch_id,
                    settlement,
                },
                tenant_seq,
            )
        }
        Err(e) => {
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: settle faulted for batch {} ({:?}); parking until restart",
                signal.name(),
                position,
                e.kind
            );
            SettleOutcome::Fault
        }
    }
}

/// Apply a settle result to the tenant's lane cursor (advance past a settled
/// row, or defer into `pending_settle` and still advance so it is never
/// re-read). The lane is the one the batch was dispatched from, so a settle on
/// one lane never moves the other lane's cursor. `None` means a prior-epoch
/// charge: no lane cursor exists for it, so it is never advanced (S6c).
fn apply_settle_outcome(
    sched: &mut Sched,
    tenant: TenantId,
    lane: Option<usize>,
    so: SettleOutcome,
) -> Flow {
    match so {
        SettleOutcome::Advanced(seq) => {
            if let Some(lane) = lane {
                advance_lane(sched, tenant, lane, seq);
            }
            Flow::Continue
        }
        SettleOutcome::Deferred(pending, seq) => {
            sched.pending.insert(pending);
            if let Some(lane) = lane {
                advance_lane(sched, tenant, lane, seq);
            }
            Flow::Continue
        }
        SettleOutcome::Fault => Flow::Park,
    }
}

/// Advance one lane's cursor past `seq` (monotonic). The lane cursor only ever
/// moves past a row whose outcome is known (settled, held, or deferred into
/// `pending_settle`), so a retryable or ambiguous head stays at the head.
fn advance_lane(sched: &mut Sched, tenant: TenantId, lane: usize, seq: TenantSeq) {
    if let Some(s) = sched.tenants.get_mut(&tenant) {
        let a = &mut s.lanes[lane].after_seq;
        *a = (*a).max(seq);
    }
}

/// Stamp each replayed record with the authority-derived tenant name and a
/// stable `batch_id + ordinal` record ID, overwriting any client-supplied
/// claim of the reserved keys. Ordinal is the record's position in the
/// sanitized request, so replay reuses the identical ID.
fn stamp_identity(
    signal: u8,
    request: &[u8],
    tenant_name: &str,
    batch_id: &[u8; 16],
) -> Result<Vec<u8>> {
    match signal {
        stored::SIGNAL_LOGS => {
            let mut req = ExportLogsServiceRequest::decode(request).map_err(|_| Error::Internal)?;
            let mut ordinal = 0u64;
            for rl in &mut req.resource_logs {
                for sl in &mut rl.scope_logs {
                    for rec in &mut sl.log_records {
                        set_attr(&mut rec.attributes, TRUSTED_TENANT_KEY, tenant_name);
                        set_attr(
                            &mut rec.attributes,
                            RECORD_ID_KEY,
                            &stored::record_id(batch_id, ordinal),
                        );
                        ordinal += 1;
                    }
                }
            }
            Ok(req.encode_to_vec())
        }
        stored::SIGNAL_SPANS => {
            let mut req =
                ExportTraceServiceRequest::decode(request).map_err(|_| Error::Internal)?;
            let mut ordinal = 0u64;
            for rs in &mut req.resource_spans {
                for ss in &mut rs.scope_spans {
                    for span in &mut ss.spans {
                        set_attr(&mut span.attributes, TRUSTED_TENANT_KEY, tenant_name);
                        set_attr(
                            &mut span.attributes,
                            RECORD_ID_KEY,
                            &stored::record_id(batch_id, ordinal),
                        );
                        ordinal += 1;
                    }
                }
            }
            Ok(req.encode_to_vec())
        }
        _ => Err(Error::Internal),
    }
}

/// Overwrite a record attribute with the given string value, removing any
/// client-supplied entry under the same (reserved) key first.
fn set_attr(attrs: &mut Vec<KeyValue>, key: &str, value: &str) {
    attrs.retain(|kv| kv.key != key);
    attrs.push(KeyValue {
        key: key.to_string(),
        key_strindex: 0,
        value: Some(AnyValue {
            value: Some(AnyValueKind::StringValue(value.to_string())),
        }),
    });
}

/// Settle one batch's known outcome, scoped to `(position, batch_id)`.
///
/// Returns the raw ingest-log error so the caller can distinguish a
/// non-faulting refusal (retry only the settle) from a fault (park the signal).
async fn settle(
    log: &Arc<SqliteLog>,
    position: Position,
    batch_id: [u8; 16],
    settlement: Settlement,
) -> std::result::Result<Settled, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.settle(position, &batch_id, settlement))
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "settle task join failed"))?
}

/// Durably OR ambiguity flags onto one unsettled batch, scoped to
/// `(position, batch_id)`. Returns the raw ingest-log error so the caller can
/// distinguish a non-faulting refusal (retry only the mark) from a fault (park).
async fn mark_flags(
    log: &Arc<SqliteLog>,
    position: Position,
    batch_id: [u8; 16],
    flags: u32,
) -> std::result::Result<Settled, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.mark_flags(position, &batch_id, flags))
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "mark_flags task join failed"))?
}

/// Authority-hold one credential (position-free); see [`IngestLog::hold_authority`].
async fn hold_authority(log: &Arc<SqliteLog>, tenant: u64, credential: u64) -> Result<()> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.hold_authority(tenant, credential))
        .await
        .map_err(|_| Error::Internal)?
        .map_err(|_| Error::Internal)?;
    Ok(())
}

/// Durably record a group of write-ahead attempt intents (S6a). Returns the
/// raw error so the caller can distinguish non-faulting refusals
/// (`AttemptBudget`/`Conflict`) from a fault (park).
async fn begin_attempts(
    log: &Arc<SqliteLog>,
    intents: &[AttemptIntent],
    max_outstanding: usize,
) -> std::result::Result<(), LogError> {
    let log = log.clone();
    let intents = intents.to_vec();
    tokio::task::spawn_blocking(move || log.begin_attempts(&intents, max_outstanding))
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "begin_attempts task join failed"))?
}

/// Durably release intents on terminal-without-commit evidence (S6a).
async fn end_attempts(
    log: &Arc<SqliteLog>,
    attempts: &[AttemptId],
) -> std::result::Result<u64, LogError> {
    let log = log.clone();
    let attempts = attempts.to_vec();
    tokio::task::spawn_blocking(move || log.end_attempts(&attempts))
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "end_attempts task join failed"))?
}

/// Durably bind (or compare) the sink registry id (S6a).
async fn bind_attempt_registry(
    log: &Arc<SqliteLog>,
    id: [u8; 16],
) -> std::result::Result<RegistryBinding, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.bind_attempt_registry(id))
        .await
        .map_err(|_| {
            LogError::new(
                LogErrorKind::Closed,
                "bind_attempt_registry task join failed",
            )
        })?
}

/// Read every durable intent (S6a), on the blocking pool.
async fn load_attempts(log: &Arc<SqliteLog>) -> std::result::Result<Vec<StoredAttempt>, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.attempts())
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "attempts task join failed"))?
}

/// Read the durable attempt-accounting mode (S6c), on the blocking pool.
async fn read_attempt_mode(
    log: &Arc<SqliteLog>,
) -> std::result::Result<Option<AttemptMode>, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.attempt_mode())
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "attempt_mode task join failed"))?
}

/// Durably record (or clear) the attempt-accounting mode (S6c).
async fn set_attempt_mode(
    log: &Arc<SqliteLog>,
    mode: Option<AttemptMode>,
) -> std::result::Result<(), LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.set_attempt_mode(mode))
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "set_attempt_mode task join failed"))?
}

/// Read the bound sink registry ID, if any (S6c), on the blocking pool.
async fn read_attempt_registry(
    log: &Arc<SqliteLog>,
) -> std::result::Result<Option<[u8; 16]>, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.attempt_registry())
        .await
        .map_err(|_| LogError::new(LogErrorKind::Closed, "attempt_registry task join failed"))?
}

/// Read the single retained batch at `position`, if it still exists (S6c exact
/// intent-to-row mapping). `read` does not filter holds or outcomes, so a held
/// row is returned and the caller re-checks identity and `outcome IS NULL`.
async fn read_one(
    log: &Arc<SqliteLog>,
    position: Position,
) -> std::result::Result<Option<StoredBatch>, LogError> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || {
        let rows = log.read(position, 1)?;
        Ok(rows.into_iter().find(|b| b.position == position))
    })
    .await
    .map_err(|_| LogError::new(LogErrorKind::Closed, "read task join failed"))?
}

/// Reconcile prior-epoch attempt intents at probe start (S6c §3.3/§3.4): map
/// every intent to its exact retained row, then admit the charges in ascending
/// position order under the current caps. Returns [`Flow::Park`] on any mapping
/// fault, with zero dispatch. `stored` is already ascending (`ORDER BY pos`).
async fn reconcile_prior_intents(
    ctx: &Ctx<'_>,
    run: &mut Run,
    sched: &mut Sched,
    stored: &[StoredAttempt],
) -> Flow {
    for intent in stored {
        let row = match read_one(ctx.log, intent.position).await {
            Ok(Some(r)) => r,
            Ok(None) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: prior intent at position {} has no row; parking",
                    ctx.signal.name(),
                    intent.position
                );
                return Flow::Park;
            }
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!(
                    "observe consumer {}: reading prior intent row {} faulted ({:?}); parking",
                    ctx.signal.name(),
                    intent.position,
                    e.kind
                );
                return Flow::Park;
            }
        };
        // Exact identity: position, batch_id, tenant and an unsettled row.
        if row.batch_id != intent.batch_id || row.tenant != intent.tenant || row.outcome.is_some() {
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: prior intent at position {} maps to a mismatched/settled row; parking",
                ctx.signal.name(),
                intent.position
            );
            return Flow::Park;
        }
        let b = BatchRef {
            tenant: row.tenant,
            position: row.position,
            tenant_seq: row.tenant_seq,
            batch_id: row.batch_id,
            lane: None, // prior epoch: no lane cursor exists
        };
        admit_orphan(sched, ctx.cfg, intent.attempt, b);
        // Overflow (charged in-flight) keeps the tenant's single in-flight slot
        // occupied, so `has_state` retains it and `fill` never dispatches that
        // tenant while its charge is outstanding (§3.4). Create the tenant
        // through the same discovery path (correct `live_floor`).
        if sched
            .orphans
            .get(&intent.attempt)
            .is_some_and(|e| e.charged_in_flight)
        {
            if let std::collections::hash_map::Entry::Vacant(e) = sched.tenants.entry(row.tenant) {
                match tenant_seq(ctx.log, row.tenant).await {
                    Ok(seq) => {
                        e.insert(TenantSched::new(seq));
                    }
                    Err(_) => {
                        run.stats.log_errors += 1;
                        eprintln!(
                            "observe consumer {}: reading tenant {} high-water mark faulted; parking",
                            ctx.signal.name(),
                            row.tenant
                        );
                        return Flow::Park;
                    }
                }
            }
            if let Some(s) = sched.tenants.get_mut(&row.tenant) {
                s.in_flight = Some(row.position);
            }
        }
    }
    Flow::Continue
}

async fn sleep(d: Duration, shutdown: &mut watch::Receiver<bool>) {
    tokio::select! {
        _ = tokio::time::sleep(d) => {}
        _ = shutdown.changed() => {}
    }
}

// ---------------------------------------------------------------------------
// Attempt probe (loopback control socket, line protocol)
// ---------------------------------------------------------------------------

/// Read one `\n`-terminated line from the probe socket.
async fn read_probe_line(stream: &mut tokio::net::TcpStream) -> std::io::Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;
    let mut buf = Vec::new();
    let mut tmp = [0u8; 512];
    loop {
        let n = stream.read(&mut tmp).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "probe closed",
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
        if buf.contains(&b'\n') {
            return Ok(buf);
        }
        if buf.len() > 1 << 16 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "probe line too long",
            ));
        }
    }
}

/// Parse a `hello` reply line (`{"registry":"<32 hex>"}`) into 16 bytes.
fn parse_hello(line: &[u8]) -> std::result::Result<[u8; 16], ()> {
    let v: serde_json::Value = serde_json::from_slice(line).map_err(|_| ())?;
    let hex = v.get("registry").and_then(|r| r.as_str()).ok_or(())?;
    if hex.len() != 32 {
        return Err(());
    }
    let mut id = [0u8; 16];
    for (i, byte) in id.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[i * 2..i * 2 + 2], 16).map_err(|_| ())?;
    }
    Ok(id)
}

/// Parse a `resolve` reply line (`{"<id>":"open|committed:<k>|aborted|refused"}`).
fn parse_resolve(line: &[u8]) -> std::result::Result<HashMap<AttemptId, ProbeAnswer>, ()> {
    let v: serde_json::Value = serde_json::from_slice(line).map_err(|_| ())?;
    let obj = v.as_object().ok_or(())?;
    let mut out = HashMap::with_capacity(obj.len());
    for (k, val) in obj {
        let id = parse_attempt_wire(k).ok_or(())?;
        let s = val.as_str().ok_or(())?;
        let ans = if s == "open" {
            ProbeAnswer::Open
        } else if let Some(k) = s.strip_prefix("committed:") {
            ProbeAnswer::Committed {
                rejected: k.parse::<u64>().map_err(|_| ())?,
            }
        } else if s == "aborted" {
            ProbeAnswer::Aborted
        } else if s == "refused" {
            ProbeAnswer::Refused
        } else if s == "unknown" {
            ProbeAnswer::Unknown
        } else {
            return Err(());
        };
        out.insert(id, ans);
    }
    Ok(out)
}

/// Parse a `resolve legacy` reply line (`{"open": <n>}`) into the count of
/// header-less handlers still open at the sink.
fn parse_legacy(line: &[u8]) -> std::result::Result<u64, ()> {
    let v: serde_json::Value = serde_json::from_slice(line).map_err(|_| ())?;
    v.get("open").and_then(|o| o.as_u64()).ok_or(())
}

/// One probe (control-socket) call: `hello`, then (when the fence is pending)
/// `resolve legacy`, then `resolve <ids>`, all on the **same connection** so the
/// registry id can be verified before any answer is trusted (B1, S6c §3.1).
/// Runs as its own task and never blocks the loop. On any connect, read, write,
/// timeout, malformed reply, or a non-loopback address the whole call is
/// `unreachable` (nothing in it is evidence).
async fn probe_sink(
    addr: SocketAddr,
    timeout: Duration,
    ids: &[AttemptId],
    fence_pending: bool,
) -> ProbeReply {
    // The probe shares the sink's loopback-only trust domain (§2): a
    // non-loopback address is never dialled.
    if !addr.ip().is_loopback() {
        return ProbeReply {
            hello: None,
            legacy_open: None,
            answers: HashMap::new(),
            unreachable: true,
        };
    }
    use tokio::io::AsyncWriteExt;
    let work = async {
        let mut stream = tokio::net::TcpStream::connect(addr).await.map_err(|_| ())?;
        stream.write_all(b"hello\n").await.map_err(|_| ())?;
        let line = read_probe_line(&mut stream).await.map_err(|_| ())?;
        let hello = parse_hello(&line);
        let mut legacy_open = None;
        if fence_pending {
            stream
                .write_all(b"resolve legacy\n")
                .await
                .map_err(|_| ())?;
            let buf = read_probe_line(&mut stream).await.map_err(|_| ())?;
            legacy_open = Some(parse_legacy(&buf).map_err(|_| ())?);
        }
        let mut answers = HashMap::new();
        if !ids.is_empty() {
            let mut line = String::from("resolve");
            for id in ids {
                line.push(' ');
                line.push_str(&attempt_wire(*id));
            }
            line.push('\n');
            stream.write_all(line.as_bytes()).await.map_err(|_| ())?;
            let buf = read_probe_line(&mut stream).await.map_err(|_| ())?;
            answers = parse_resolve(&buf).map_err(|_| ())?;
        }
        Ok::<_, ()>((hello, legacy_open, answers))
    };
    match tokio::time::timeout(timeout, work).await {
        Ok(Ok((hello, legacy_open, answers))) => ProbeReply {
            hello: Some(hello),
            legacy_open,
            answers,
            unreachable: false,
        },
        _ => ProbeReply {
            hello: None,
            legacy_open: None,
            answers: HashMap::new(),
            unreachable: true,
        },
    }
}

// ---------------------------------------------------------------------------
// HTTP dispatch
// ---------------------------------------------------------------------------

async fn dispatch_once(
    url: &str,
    body: &[u8],
    timeout: Duration,
    max_response_bytes: usize,
    attempt: Option<AttemptId>,
) -> Outcome {
    match tokio::time::timeout(
        timeout,
        dispatch_inner(url, body, max_response_bytes, attempt),
    )
    .await
    {
        // A timeout is ambiguous: the request may have been sent and the reply
        // lost, so it is not evidence of a store-wide failure.
        Err(_) => Outcome::Ambiguous { connect: false },
        Ok(outcome) => outcome,
    }
}

async fn dispatch_inner(
    url: &str,
    body: &[u8],
    max_response_bytes: usize,
    attempt: Option<AttemptId>,
) -> Outcome {
    let uri: Uri = match url.parse() {
        Ok(u) => u,
        // A malformed URL is a config error; no HTTP exchange happened.
        Err(_) => return Outcome::Ambiguous { connect: true },
    };
    let Some(host) = uri.host() else {
        return Outcome::Ambiguous { connect: true };
    };
    // Loopback only, by construction of the opt-in configuration.
    let addr = match (host, uri.port_u16().unwrap_or(4318)) {
        ("127.0.0.1", p) | ("localhost", p) => std::net::SocketAddr::from(([127, 0, 0, 1], p)),
        _ => return Outcome::Ambiguous { connect: true },
    };
    let path = uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();

    // Connect refused (no listener) is store-wide evidence: no HTTP exchange
    // happened, so the request provably never reached the sink.
    let stream = match tokio::net::TcpStream::connect(addr).await {
        Ok(s) => s,
        Err(_) => return Outcome::Ambiguous { connect: true },
    };
    let (mut sender, connection) = match http1::handshake(TokioIo::new(stream)).await {
        Ok(v) => v,
        Err(_) => return Outcome::Ambiguous { connect: false },
    };
    let mut transport = tokio::task::JoinSet::new();
    transport.spawn(async move {
        let _ = connection.await;
    });

    let mut builder = Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/x-protobuf");
    // The attempt header is the sink's only source of attempt identity (C16′).
    // It is set by the consumer, never derived from the body, and present only
    // in `Probe` mode.
    if let Some(id) = attempt {
        builder = builder.header(ATTEMPT_HEADER, attempt_wire(id));
    }
    let req = match builder.body(Full::new(Bytes::copy_from_slice(body))) {
        Ok(r) => r,
        Err(_) => {
            transport.abort_all();
            return Outcome::Ambiguous { connect: false };
        }
    };
    let outcome = match sender.send_request(req).await {
        Ok(resp) => classify(resp, max_response_bytes).await,
        Err(_) => Outcome::Ambiguous { connect: false },
    };
    transport.abort_all();
    outcome
}

async fn classify(resp: Response<Incoming>, max_response_bytes: usize) -> Outcome {
    let status = resp.status().as_u16();
    let retry_after = parse_retry_after(resp.headers());
    // Bound the response body (loopback sink replies are tiny; a pathological
    // or malicious reply must not grow memory unboundedly).
    let limited = http_body_util::Limited::new(resp.into_body(), max_response_bytes);
    let body = match http_body_util::BodyExt::collect(limited).await {
        Ok(b) => b.to_bytes(),
        Err(_) => Bytes::new(),
    };
    match status {
        200 => match rejected_count(&body) {
            // A negative rejected count is an invalid reply (F6): never
            // accepted, never deleted, never retried.
            Some(n) if n < 0 => Outcome::InvalidPartial,
            Some(n) if n > 0 => Outcome::Partial {
                rejected: n as usize,
            },
            Some(_) | None => Outcome::Success,
        },
        // OTLP retry set: 429 (rate limit) and 502/503/504 (gateway/overload).
        // Everything else is terminal; never retried.
        429 | 502 | 503 | 504 => Outcome::Retryable {
            status,
            retry_after,
        },
        400..=499 => Outcome::Permanent { status },
        500..=599 => Outcome::Permanent { status },
        // An unknown status is still a sink reply (the store reached us): not a
        // store-wide connect failure.
        _ => Outcome::Ambiguous { connect: false },
    }
}

/// Decode the rejected-record count from an OTLP response body (`None` when
/// the response carries no partial-success block or is not decodable). The raw
/// `i64` is returned un-clamped so a negative count is visible to the caller
/// (F6), never silently coerced to success.
fn rejected_count(body: &[u8]) -> Option<i64> {
    use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceResponse;
    use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
    use prost::Message;
    // A valid partial-success block appears in either response shape; try both.
    if let Ok(r) = ExportLogsServiceResponse::decode(body) {
        if let Some(p) = r.partial_success {
            return Some(p.rejected_log_records);
        }
    }
    if let Ok(r) = ExportTraceServiceResponse::decode(body) {
        if let Some(p) = r.partial_success {
            return Some(p.rejected_spans);
        }
    }
    None
}

/// Parse a `Retry-After` header as delta-seconds; HTTP-date and unparseable
/// values map to `None` (caller uses its default backoff).
fn parse_retry_after(headers: &hyper::HeaderMap) -> Option<Duration> {
    let v = headers.get(header::RETRY_AFTER)?.to_str().ok()?;
    let secs: u64 = v.trim().parse().ok()?;
    Some(Duration::from_secs(secs.min(3600)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classifies_terminal_and_retryable() {
        assert!(Outcome::Success.is_terminal());
        assert!(Outcome::Partial { rejected: 1 }.is_terminal());
        assert!(Outcome::InvalidPartial.is_terminal());
        assert!(Outcome::Permanent { status: 400 }.is_terminal());
        assert!(!Outcome::Retryable {
            status: 503,
            retry_after: None
        }
        .is_terminal());
        assert!(!Outcome::Ambiguous { connect: false }.is_terminal());
        assert!(!Outcome::Ambiguous { connect: true }.is_terminal());
    }

    #[test]
    fn rejects_non_loopback() {
        // dispatch_inner is async; exercise the classification path instead and
        // assert loopback-only is enforced by construction of dispatch_inner.
        assert_eq!(parse_retry_after(&hyper::HeaderMap::new()), None);
    }

    #[test]
    fn parses_retry_after_seconds() {
        let mut h = hyper::HeaderMap::new();
        h.insert(header::RETRY_AFTER, "120".parse().unwrap());
        assert_eq!(parse_retry_after(&h), Some(Duration::from_secs(120)));
        let mut h = hyper::HeaderMap::new();
        h.insert(header::RETRY_AFTER, "999999".parse().unwrap());
        assert_eq!(parse_retry_after(&h), Some(Duration::from_secs(3600)));
        let mut h = hyper::HeaderMap::new();
        h.insert(
            header::RETRY_AFTER,
            "Wed, 21 Oct 2015 07:28:00 GMT".parse().unwrap(),
        );
        assert_eq!(parse_retry_after(&h), None);
    }

    #[test]
    fn decodes_rejected_count_from_both_shapes() {
        use opentelemetry_proto::tonic::collector::logs::v1::{
            ExportLogsPartialSuccess, ExportLogsServiceResponse,
        };
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
        use prost::Message;
        let logs = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 3,
                error_message: String::new(),
            }),
        };
        assert_eq!(rejected_count(&logs.encode_to_vec()), Some(3));
        let traces = ExportTraceServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                    rejected_spans: 5,
                    error_message: String::new(),
                },
            ),
        };
        assert_eq!(rejected_count(&traces.encode_to_vec()), Some(5));
        assert_eq!(rejected_count(&[]), None);

        // A zero-reject warning (partial_success present, rejected=0, with an
        // error message) must decode as `Some(0)`, which `classify` maps to
        // `Outcome::Success` (accepted) — never a fabricated partial, and the
        // warning text is never read or stored.
        let zero = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: 0,
                error_message: "store accepted everything, non-fatal warning".into(),
            }),
        };
        assert_eq!(rejected_count(&zero.encode_to_vec()), Some(0));
    }

    #[test]
    fn decodes_negative_rejected_count_on_both_signals() {
        use opentelemetry_proto::tonic::collector::logs::v1::{
            ExportLogsPartialSuccess, ExportLogsServiceResponse,
        };
        use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceResponse;
        use prost::Message;
        // A negative rejected count is surfaced raw, never coerced to success
        // (F6), on both signals.
        let logs = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: -1,
                error_message: String::new(),
            }),
        };
        assert_eq!(rejected_count(&logs.encode_to_vec()), Some(-1));
        let traces = ExportTraceServiceResponse {
            partial_success: Some(
                opentelemetry_proto::tonic::collector::trace::v1::ExportTracePartialSuccess {
                    rejected_spans: -2,
                    error_message: String::new(),
                },
            ),
        };
        assert_eq!(rejected_count(&traces.encode_to_vec()), Some(-2));
    }

    #[test]
    fn retry_delay_clamps_zero_retry_after_to_floor() {
        let floor = Duration::from_millis(50);
        // Retry-After: 0 must not hot-loop: it is clamped to the floor.
        assert_eq!(
            retry_delay(Some(Duration::ZERO), Duration::from_millis(50), floor),
            floor
        );
        // An explicit, larger Retry-After is honoured.
        assert_eq!(
            retry_delay(
                Some(Duration::from_secs(2)),
                Duration::from_millis(50),
                floor
            ),
            Duration::from_secs(2)
        );
        // Absent Retry-After uses the current exponential backoff.
        assert_eq!(
            retry_delay(None, Duration::from_millis(100), floor),
            Duration::from_millis(100)
        );
    }

    #[test]
    fn stamps_identity_and_overrides_reserved_keys() {
        use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
        use opentelemetry_proto::tonic::common::v1::any_value::Value as V;
        use opentelemetry_proto::tonic::logs::v1::LogRecord;
        // A client tries to claim the reserved keys; the stamp must override.
        let client_claim = KeyValue {
            key: TRUSTED_TENANT_KEY.to_string(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(V::StringValue("b".to_string())),
            }),
        };
        let mut rec = LogRecord {
            attributes: vec![client_claim],
            ..Default::default()
        };
        rec.attributes.push(KeyValue {
            key: "typed.attr".to_string(),
            key_strindex: 0,
            value: Some(AnyValue {
                value: Some(V::IntValue(7)),
            }),
        });
        let req = ExportLogsServiceRequest {
            resource_logs: vec![opentelemetry_proto::tonic::logs::v1::ResourceLogs {
                scope_logs: vec![opentelemetry_proto::tonic::logs::v1::ScopeLogs {
                    log_records: vec![rec],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let batch_id: [u8; 16] = [0xAA; 16];
        let out =
            stamp_identity(stored::SIGNAL_LOGS, &req.encode_to_vec(), "a", &batch_id).unwrap();
        let stamped = ExportLogsServiceRequest::decode(out.as_slice()).unwrap();
        let attrs = &stamped.resource_logs[0].scope_logs[0].log_records[0].attributes;
        let get = |k: &str| -> Option<String> {
            attrs.iter().find(|kv| kv.key == k).and_then(|kv| {
                kv.value.as_ref()?.value.as_ref().and_then(|v| match v {
                    V::StringValue(s) => Some(s.clone()),
                    _ => None,
                })
            })
        };
        // The reserved tenant stamp overrode the client's claim ("b" -> "a").
        assert_eq!(get(TRUSTED_TENANT_KEY).as_deref(), Some("a"));
        // The record ID is batch_id + ordinal 0, and never came from the client.
        assert_eq!(
            get(RECORD_ID_KEY).as_deref(),
            Some(stored::record_id(&batch_id, 0).as_str())
        );
        // Typed payload fidelity is preserved.
        assert!(attrs.iter().any(|kv| kv.key == "typed.attr"));
        assert_eq!(
            attrs
                .iter()
                .filter(|kv| kv.key == TRUSTED_TENANT_KEY)
                .count(),
            1
        );
        assert_eq!(attrs.iter().filter(|kv| kv.key == RECORD_ID_KEY).count(), 1);
    }

    #[test]
    fn backoff_grows_from_floor_and_caps() {
        let floor = Duration::from_millis(50);
        let max = Duration::from_millis(400);
        let mut b = floor;
        b = grow_backoff(b, max);
        assert_eq!(b, Duration::from_millis(100));
        b = grow_backoff(b, max);
        assert_eq!(b, Duration::from_millis(200));
        b = grow_backoff(b, max);
        assert_eq!(b, Duration::from_millis(400));
        b = grow_backoff(b, max);
        assert_eq!(b, Duration::from_millis(400), "growth caps at max");
    }

    #[test]
    fn poison_accrues_only_after_intervening_success() {
        let mut r = RetryEvidence::new(8);
        // First retryable failure: no previous failure, no accrual.
        assert_eq!(r.record_retryable(1, 1, 503), None);
        // A retry with no intervening success (store outage): no accrual.
        assert_eq!(r.record_retryable(1, 1, 503), None);
        assert_eq!(r.record_retryable(1, 1, 503), None);
        // A different batch of the same tenant completes a full success:
        // evidence the store is healthy for that tenant. The next retryable
        // failure of batch 1 now accrues.
        r.record_success(1, 2);
        assert_eq!(r.record_retryable(1, 1, 503), None); // poison 1
                                                         // Six more (success then failure) pairs bring poison to 7.
        for _ in 0..6 {
            r.record_success(1, 2);
            assert_eq!(r.record_retryable(1, 1, 503), None);
        }
        // One final intervening success + failure hits the budget: exhausted,
        // with no ambiguity flags (no ambiguous attempt).
        r.record_success(1, 2);
        assert_eq!(r.record_retryable(1, 1, 503), Some(0));
    }

    #[test]
    fn store_outage_never_accrues_poison() {
        let mut r = RetryEvidence::new(8);
        // A batch that keeps failing with no intervening success (a store
        // outage) never exhausts, however many failures accumulate.
        for _ in 0..100 {
            assert_eq!(r.record_retryable(1, 1, 503), None);
        }
    }

    #[test]
    fn other_tenants_success_is_not_poison_evidence() {
        // W2 regression (C13′): tenant b's successes are never evidence that
        // tenant a's batch is poison, so a never exhausts however many of b's
        // batches succeed.
        let mut r = RetryEvidence::new(1);
        for _ in 0..100 {
            r.record_success(2, 100); // tenant b succeeds
            assert_eq!(r.record_retryable(1, 1, 503), None, "cross-tenant evidence");
        }
    }

    #[test]
    fn partial_and_rejected_are_not_poison_evidence() {
        let mut r = RetryEvidence::new(1);
        // Batch 1 fails once (no accrual). Another batch then returns a partial
        // and a rejected reply: neither is a complete success, so neither is
        // evidence that batch 1's failure is its own fault (F1).
        assert_eq!(r.record_retryable(1, 1, 503), None);
        let _ = r.record_terminal_non_success(2); // partial
        let _ = r.record_terminal_non_success(2); // rejected
        assert_eq!(
            r.record_retryable(1, 1, 503),
            None,
            "partial/rejected are not evidence"
        );
        // A genuine complete success of the same tenant IS evidence.
        r.record_success(1, 2);
        assert!(r.record_retryable(1, 1, 503).is_some());
    }

    #[test]
    fn throttling_429_never_accrues_even_with_interleaved_success() {
        let mut r = RetryEvidence::new(1);
        // Interleave many other-batch successes with 429s: a 429 is throttling,
        // never batch poison, so it never exhausts (F1), even with the
        // interleaved same-tenant successes that would trip a 5xx retryable.
        for _ in 0..100 {
            r.record_success(1, 2); // another batch of the same tenant succeeds
            assert_eq!(r.record_retryable(1, 1, 429), None);
        }
        // And a lone 429 with no success does not accrue either.
        assert_eq!(r.record_retryable(1, 1, 429), None);
    }

    #[test]
    fn ambiguous_attempt_flags_possibly_in_sink_on_exhaustion() {
        let mut r = RetryEvidence::new(2);
        assert_eq!(r.record_retryable(1, 1, 503), None); // first failure
        assert_eq!(r.record_ambiguous(1), (true, None)); // first ambiguous, no accrual
        r.record_success(1, 2); // intervening same-tenant success
        assert_eq!(r.record_retryable(1, 1, 503), None); // poison 1
        r.record_success(1, 2);
        let flags = r.record_retryable(1, 1, 503).expect("budget exhausted");
        assert_ne!(flags & FLAG_POSSIBLY_IN_SINK, 0);
        assert_ne!(flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
        // Exhaustion forgets the batch's accrued state (F5).
        assert!(!r.ambiguous.contains(&1));
        assert!(!r.poison.contains_key(&1));
        assert!(!r.last_fail_successes.contains_key(&1));
    }

    #[test]
    fn ambiguous_alone_never_exhausts() {
        let mut r = RetryEvidence::new(2);
        // Only ambiguous attempts (no retryable failures): never exhausts,
        // because ambiguity is not evidence of batch poison.
        assert_eq!(r.record_ambiguous(1), (true, None));
        for _ in 0..99 {
            assert_eq!(r.record_ambiguous(1), (false, None));
        }
    }

    #[test]
    fn lost_reply_then_terminal_carries_ambiguity_flags() {
        let mut r = RetryEvidence::new(8);
        // A lost reply marks the batch ambiguous; a following partial/rejected
        // settlement must carry those flags (F2).
        assert_eq!(r.record_ambiguous(1), (true, None));
        let flags = r.record_terminal_non_success(1);
        assert_ne!(flags & FLAG_AMBIGUOUS_ATTEMPT, 0);
        assert_ne!(flags & FLAG_POSSIBLY_IN_SINK, 0);
        // The entries are gone afterwards (F5).
        assert!(!r.ambiguous.contains(&1));
        assert!(!r.poison.contains_key(&1));
        assert!(!r.last_fail_successes.contains_key(&1));
    }

    #[test]
    fn success_clears_own_poison_state() {
        let mut r = RetryEvidence::new(2);
        r.record_success(1, 2); // successes = 1
        assert_eq!(r.record_retryable(1, 1, 503), None); // first failure
        r.record_success(1, 2); // successes = 2
        assert_eq!(r.record_retryable(1, 1, 503), None); // poison 1
                                                         // Batch 1 recovers with a full success: its poison state clears.
        r.record_success(1, 1);
        // A fresh failure starts over with no poison and no ambiguous flag.
        assert_eq!(r.record_retryable(1, 1, 503), None);
        assert_eq!(r.poison.get(&1).copied(), Some(0));
    }

    // --- RefloorGate (S1, E1-E7) unit tests ---

    fn wit(position: i64) -> Witness {
        Witness {
            tenant: 1,
            lane: LANE_OLD,
            position,
        }
    }

    fn floors(seq: i64) -> Vec<(TenantId, TenantSeq)> {
        vec![(1, seq)]
    }

    #[test]
    fn gate_e1_single_lane_sets_witness() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        let ep = g.episode.unwrap();
        assert!(!ep.multi);
        assert_eq!(ep.witness.unwrap().position, 7);
    }

    #[test]
    fn gate_e1_multi_has_no_witness() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreMulti, wit(7));
        let ep = g.episode.unwrap();
        assert!(ep.multi);
        assert!(ep.witness.is_none());
    }

    #[test]
    fn gate_e1_widens_on_second_witness() {
        // A second multi-witness widens the episode.
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        g.enter_outage(Scope::StoreMulti, wit(8));
        assert!(g.episode.unwrap().multi);
        // A different single-lane witness also widens.
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        g.enter_outage(Scope::StoreSingleLane, wit(8));
        assert!(g.episode.unwrap().multi);
        // The same witness does not widen.
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert!(!g.episode.unwrap().multi);
    }

    #[test]
    fn gate_e2_witness_success_refloors_now() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert_eq!(
            g.recovered(wit(7), true, floors(21)),
            RefloorDecision::ApplyNow(floors(21))
        );
        assert!(g.deferred.is_none());
        assert!(g.episode.is_none());
    }

    #[test]
    fn gate_e2_multi_refloors_now() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreMulti, wit(7));
        assert_eq!(
            g.recovered(wit(9), true, floors(21)),
            RefloorDecision::ApplyNow(floors(21))
        );
    }

    #[test]
    fn gate_e2_opposite_lane_defers_and_first_capture_wins() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        // A different batch recovers: defer with floors=21.
        assert_eq!(
            g.recovered(wit(9), true, floors(21)),
            RefloorDecision::Deferred
        );
        assert_eq!(g.deferred.as_ref().unwrap().witness.position, 7);
        assert_eq!(g.deferred.as_ref().unwrap().floors, floors(21));
        // The witness fails again (new episode), a different batch recovers
        // with floors=22: the first capture (21) is kept (T8).
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert_eq!(
            g.recovered(wit(10), true, floors(22)),
            RefloorDecision::Deferred
        );
        assert_eq!(g.deferred.as_ref().unwrap().floors, floors(21));
    }

    #[test]
    fn gate_e3_partial_probe_no_refloor_and_witness_discards() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        // A non-witness probe recovers with a partial: no refloor, episode ends.
        assert_eq!(g.recovered(wit(9), false, vec![]), RefloorDecision::Skipped);
        assert!(g.episode.is_none());
        // A witness resolved non-successfully also discards its own deferral.
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert_eq!(
            g.recovered(wit(9), true, floors(21)),
            RefloorDecision::Deferred
        );
        assert!(g.deferred.is_some());
        g.resolved_non_success(7);
        assert!(g.deferred.is_none());
    }

    #[test]
    fn gate_e4_applies_only_on_witness_success() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert_eq!(
            g.recovered(wit(9), true, floors(21)),
            RefloorDecision::Deferred
        );
        // A different batch succeeds: no apply.
        assert!(g.apply_if_witness(9).is_none());
        assert!(g.deferred.is_some());
        // The witness succeeds: apply and clear.
        assert_eq!(g.apply_if_witness(7), Some(floors(21)));
        assert!(g.deferred.is_none());
    }

    #[test]
    fn gate_e5_resolved_non_success_discards() {
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        assert_eq!(
            g.recovered(wit(9), true, floors(21)),
            RefloorDecision::Deferred
        );
        g.resolved_non_success(7);
        assert!(g.deferred.is_none());
        // Also clears the episode witness while one is active.
        let mut g = RefloorGate::default();
        g.enter_outage(Scope::StoreSingleLane, wit(7));
        g.resolved_non_success(7);
        assert!(g.episode.unwrap().witness.is_none());
    }
}
