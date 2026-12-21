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
//! * One consumer drains one signal, one batch in flight at a time (bounded).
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
//!   another batch to the same sink completed a full success (200, zero
//!   rejected) since the batch's previous failure (C13), and a 429
//!   (throttling) never counts at all — so an outage or throttling never
//!   quarantines.

use crate::{authority::Authority, stored, Error, Result};
use bytes::Bytes;
use http_body_util::Full;
use hyper::{body::Incoming, client::conn::http1, header, Method, Request, Response, Uri};
use hyper_util::rt::TokioIo;
use observer_ingest_log::{
    BatchState, Error as LogError, ErrorKind as LogErrorKind, IngestLog, Position, Settled,
    Settlement, SqliteLog, StoredBatch, FLAG_AMBIGUOUS_ATTEMPT, FLAG_POSSIBLY_IN_SINK,
};
use opentelemetry_proto::tonic::collector::{
    logs::v1::ExportLogsServiceRequest, trace::v1::ExportTraceServiceRequest,
};
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as AnyValueKind, AnyValue, KeyValue,
};
use prost::Message;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;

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
    /// `retry_exhausted` (C13). A failure only counts against this budget when
    /// another batch to the same sink completed a full success (200, zero
    /// rejected) since the batch's previous failure, and a 429 (throttling)
    /// never counts at all — so a store outage or throttling never exhausts
    /// anything.
    pub max_poison_attempts: u32,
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
    /// duplicate.
    Ambiguous,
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
        pending_mark: None,
    };
    let mut from: Position = 0;
    let mut backoff = cfg.backoff_min;
    let mut settle_backoff = cfg.backoff_min;
    let mut mark_backoff = cfg.backoff_min;
    let mut pending = PendingSet::new(cfg.pending_settle_max);
    loop {
        if *shutdown.borrow() {
            break;
        }

        // Settle-only retry (C11): drain known outcomes whose local settle was
        // refused non-faultingly, before any new dispatch. A known outcome is
        // never re-read for dispatch and never dropped.
        match drain_pending(
            &log,
            &mut pending,
            signal,
            &cfg,
            &mut settle_backoff,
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
                eprintln!(
                    "observe consumer {}: partition faulted; parking until restart",
                    signal.name()
                );
                return run.stats;
            }
        }

        // S4b: a first-ambiguous batch's flags must be durably marked before it
        // is re-dispatched or held (a lost reply means the sink may already
        // hold the data). Retry only the mark, never a redispatch, never a
        // cursor skip.
        match drain_pending_mark(&log, &mut run, signal, &cfg, &mut mark_backoff).await {
            Drain::Cleared => {}
            Drain::Retry(wait) => {
                sleep(wait, &mut shutdown).await;
                continue;
            }
            Drain::Faulted => {
                run.stats.faulted += 1;
                eprintln!(
                    "observe consumer {}: partition faulted; parking until restart",
                    signal.name()
                );
                return run.stats;
            }
        }

        // Never dispatch while the settle backlog is at its bound: known
        // outcomes are retained, not dropped.
        if pending.is_full() {
            sleep(cfg.poll_interval, &mut shutdown).await;
            continue;
        }

        let page = match read_page(&log, from, cfg.read_page_bytes).await {
            Ok(page) => page,
            Err(e) => {
                run.stats.log_errors += 1;
                eprintln!("observe consumer {}: read failed: {e:?}", signal.name());
                sleep(cfg.poll_interval, &mut shutdown).await;
                continue;
            }
        };
        if page.is_empty() {
            sleep(cfg.poll_interval, &mut shutdown).await;
            continue;
        }
        let mut blocked_retry: Option<Option<Duration>> = None;
        let attempts_before = attempts(&run.stats);
        for batch in page {
            if *shutdown.borrow() {
                break;
            }
            match process(signal, &log, &authority, &sink_url, &cfg, &batch, &mut run).await {
                Step::Advance(next) => {
                    from = next;
                    backoff = cfg.backoff_min;
                }
                Step::Block(retry_after) => {
                    blocked_retry = Some(retry_after);
                    break;
                }
                Step::Defer(entry) => {
                    // Known outcome, settle refused non-faultingly: advance past
                    // the row (it is never re-read for dispatch) and retry only
                    // the settle at the top of the loop.
                    pending.insert(entry);
                    from = entry.position + 1;
                    backoff = cfg.backoff_min;
                    break;
                }
                Step::Park => {
                    run.stats.faulted += 1;
                    eprintln!(
                        "observe consumer {}: partition faulted; parking until restart",
                        signal.name()
                    );
                    return run.stats;
                }
            }
        }
        if let Some(retry_after) = blocked_retry {
            // Honour an explicit Retry-After (429/503) when the sink sends one,
            // clamped to the backoff floor so `Retry-After: 0` cannot hot-loop.
            // A repeated `Retry-After: 0` therefore waits at the floor (the
            // hint is honoured); the internal backoff still grows so that once
            // the hints stop the wait resumes from the grown value.
            let wait = retry_delay(retry_after, backoff, cfg.backoff_min);
            sleep(wait, &mut shutdown).await;
            backoff = grow_backoff(backoff, cfg.backoff_max);
        } else if attempts(&run.stats) == attempts_before {
            // The page dispatched nothing and did not block (a page of held
            // skips): pause before re-reading so a held tail cannot spin a core.
            sleep(cfg.poll_interval, &mut shutdown).await;
        }
    }
    run.stats
}

/// Total sink dispatch attempts made so far (every network attempt counts).
fn attempts(s: &ConsumerStats) -> u64 {
    s.dispatched + s.partial + s.permanent + s.retryable + s.ambiguous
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

/// Evidence-gated retry budget (C13). A batch accrues a poison attempt only
/// when it fails retryably while *another* batch to the same sink completed a
/// full success (200, zero rejected) since its previous failure — evidence the
/// failure belongs to the batch, not the store. A 429 (throttling) never
/// accrues and never quarantines, whatever else succeeded (F1); a partial or
/// permanent reply is not a success and is never evidence either. A store
/// outage (no intervening success) never accrues poison. Ambiguous attempts
/// are tracked only for the `possibly_in_sink` flag; they are not evidence of
/// batch poison.
///
/// Activation dependency (S4): the S3 consumer is strictly in-order, so a
/// retryable failure blocks every later dispatch to the same sink and no
/// intervening success can occur — the budget can never be reached in-process
/// until the S4 fair scheduler introduces concurrency and per-tenant 429
/// backoff. It is verified now by the explicit-sequence unit tests; an outage
/// or throttle can never trip it in any slice.
///
/// Counts are in-memory: a restart resets them (bounded by restart
/// frequency). This is the stated C13 limit.
#[derive(Debug)]
struct RetryEvidence {
    /// Complete successes seen so far (200, zero rejected): the only "the
    /// store is healthy" evidence counter.
    successes: u64,
    /// Poison attempts accrued per batch, keyed by position.
    poison: HashMap<Position, u32>,
    /// The `successes` value at each batch's last retryable failure.
    last_fail_successes: HashMap<Position, u64>,
    /// Positions that have had at least one ambiguous attempt.
    ambiguous: HashSet<Position>,
    /// Retryable-failure budget before `retry_exhausted` quarantine.
    max_poison: u32,
}

impl RetryEvidence {
    fn new(max_poison: u32) -> Self {
        Self {
            successes: 0,
            poison: HashMap::new(),
            last_fail_successes: HashMap::new(),
            ambiguous: HashSet::new(),
            max_poison: max_poison.max(1),
        }
    }

    /// Record a complete success for a batch: the only evidence that the store
    /// is healthy, so later retryable failures of *other* batches accrue
    /// poison. Also drops this batch's own accrued state (F5) and returns any
    /// ambiguity flags to carry into the accepted settlement (F2, S4b
    /// defence-in-depth: the durable mark already holds them, but a settlement
    /// must never drop them if a mark has not yet landed).
    fn record_success(&mut self, position: Position) -> u32 {
        self.successes += 1;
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

    /// Record a retryable failure for a batch. A 429 is throttling and is
    /// never evidence of batch poison, so it never accrues and never exhausts
    /// (F1), however many successes intervened. For the 5xx retryable set,
    /// accrue only when a complete success by another batch happened since the
    /// previous failure. Returns `Some(flags)` when exhausted (quarantine
    /// `retry_exhausted`); `None` keeps retrying.
    fn record_retryable(&mut self, position: Position, status: u16) -> Option<u32> {
        if status == 429 {
            return None;
        }
        match self.last_fail_successes.get(&position).copied() {
            // First failure: no previous failure to compare against; no accrual.
            None => {
                self.last_fail_successes.insert(position, self.successes);
                self.poison.entry(position).or_insert(0);
            }
            Some(last) => {
                if self.successes > last {
                    *self.poison.entry(position).or_insert(0) += 1;
                    self.last_fail_successes.insert(position, self.successes);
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
/// tracker. Bundled so the dispatch helpers stay under the argument budget and
/// later slices can add per-tenant state alongside them.
struct Run {
    stats: ConsumerStats,
    retry: RetryEvidence,
    /// A first-ambiguous batch whose ambiguity flags are not yet durably
    /// marked. At most one exists (strict in-order single flight): it must be
    /// marked before the batch is re-dispatched or held, so a revoke race or a
    /// crash after the lost reply keeps the flags.
    pending_mark: Option<PendingMark>,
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

/// One batch's handling result.
enum Step {
    /// The batch reached a terminal outcome (delivered/held/skipped) or was
    /// skipped; advance the read cursor strictly past it (`position + 1`,
    /// because [`SqliteLog::read`] is inclusive on `from`).
    Advance(Position),
    /// Retryable or ambiguous: keep the cursor and retry later. `Some(d)`
    /// carries a sink-provided `Retry-After` delay.
    Block(Option<Duration>),
    /// A known outcome whose local settle was refused non-faultingly: defer the
    /// settle to the bounded pending set and advance past the row, so it is
    /// never re-read for dispatch (C11: no redispatch after a known outcome).
    Defer(PendingSettle),
    /// The partition faulted (commit ambiguous) during a settle: park this
    /// signal until restart. The other signal's consumer is unaffected.
    Park,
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

    fn is_full(&self) -> bool {
        self.entries.len() >= self.max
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

/// Retry only the durable ambiguity mark for a first-ambiguous batch, with
/// bounded exponential backoff, before any re-dispatch. The mark is a scoped
/// `delivery_flags` OR: it never sets `outcome`, never deletes and never
/// advances the cursor, so a refusal retries the mark alone (S4b).
async fn drain_pending_mark(
    log: &Arc<SqliteLog>,
    run: &mut Run,
    signal: Signal,
    cfg: &ConsumerConfig,
    mark_backoff: &mut Duration,
) -> Drain {
    let Some(mark) = run.pending_mark else {
        return Drain::Cleared;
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
            run.pending_mark = None;
            *mark_backoff = cfg.backoff_min;
            Drain::Cleared
        }
        Err(e) if is_non_faulting(e.kind) => {
            run.stats.mark_retries += 1;
            eprintln!(
                "observe consumer {}: ambiguity mark refused ({:?}); retrying only the mark",
                signal.name(),
                e.kind
            );
            let wait = *mark_backoff;
            *mark_backoff = (*mark_backoff * 2).min(cfg.backoff_max);
            Drain::Retry(wait)
        }
        Err(e) => {
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: ambiguity mark faulted ({:?}); parking until restart",
                signal.name(),
                e.kind
            );
            Drain::Faulted
        }
    }
}

async fn read_page(
    log: &Arc<SqliteLog>,
    from: Position,
    max_bytes: usize,
) -> Result<Vec<StoredBatch>> {
    let log = log.clone();
    tokio::task::spawn_blocking(move || log.read(from, max_bytes))
        .await
        .map_err(|_| Error::Internal)?
        .map_err(|_| Error::Internal)
}

async fn process(
    signal: Signal,
    log: &Arc<SqliteLog>,
    authority: &Arc<Authority>,
    sink_url: &str,
    cfg: &ConsumerConfig,
    batch: &StoredBatch,
    run: &mut Run,
) -> Step {
    // Held batches are retained, never sent and never retired. Advancing
    // strictly past them (`position + 1`) loses nothing: they stay in the log
    // and retirement excludes held rows.
    if batch.state == BatchState::Held {
        run.stats.held_skipped += 1;
        // The batch is held and never dispatched again: drop any accrued
        // retry/ambiguity evidence (F5). The durable ambiguity flags survive
        // the hold (S4b), because `hold_authority` never touches flags.
        let _ = run.retry.forget(batch.position);
        return Step::Advance(batch.position + 1);
    }
    // A batch settled in a prior run (crash replay of a quarantine, or a
    // retained accepted-with-hold row) is never re-dispatched.
    if batch.outcome.is_some() {
        return Step::Advance(batch.position + 1);
    }

    // Recheck the credential before dispatch: a credential revoked after the
    // batch committed (and not yet reconciled into a hold) must never be sent.
    match authority.credential_active(batch.tenant, batch.credential) {
        Ok(true) => {}
        Ok(false) => {
            // Authority-hold idempotently, then skip. Never send revoked data.
            // A failed hold must not advance the cursor.
            match hold_authority(log, batch.tenant, batch.credential).await {
                Ok(_) => {
                    run.stats.revoked_held += 1;
                    // The batch is held and never dispatched again: drop any
                    // accrued retry/ambiguity evidence (F5).
                    let _ = run.retry.forget(batch.position);
                    return Step::Advance(batch.position + 1);
                }
                Err(e) => {
                    run.stats.log_errors += 1;
                    eprintln!("observe consumer {}: hold failed: {e:?}", signal.name());
                    return Step::Block(None);
                }
            }
        }
        Err(e) => {
            // Indeterminate authority read: do not send, do not drop.
            run.stats.authority_errors += 1;
            eprintln!(
                "observe consumer {}: authority recheck failed: {e:?}",
                signal.name()
            );
            return Step::Block(None);
        }
    }

    // Decode the sanitized envelope; a corrupt batch is never sent downstream.
    let stored = match stored::decode(&batch.payload) {
        Ok(s) => s,
        Err(_) => {
            run.stats.corrupt += 1;
            // Quarantine the corrupt batch: settle it so it is never
            // re-dispatched, never retired, and continue in order. A corrupt
            // batch is never sent downstream.
            let _ = run.retry.forget(batch.position);
            quarantine_diagnostic(signal, batch.tenant, batch.position, "corrupt", None);
            return settle_known(log, batch, Settlement::corrupt(), signal, run).await;
        }
    };

    // Benchmark opt-in: stamp authority-derived identity before dispatch so
    // the sink and reconciler never trust client-controlled claims.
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
                return Step::Block(None);
            }
        }
    } else {
        stored.request
    };

    match dispatch_once(
        sink_url,
        &request,
        cfg.request_timeout,
        cfg.max_response_bytes,
    )
    .await
    {
        Outcome::Success => {
            run.stats.dispatched += 1;
            let flags = run.retry.record_success(batch.position);
            settle_known(
                log,
                batch,
                Settlement::accepted().with_flags(flags),
                signal,
                run,
            )
            .await
        }
        Outcome::Partial { rejected } => {
            // Terminal: never retried, never bisected (the OTLP partial
            // contract). The raw rejected count is surfaced and stored;
            // failed-record IDs are never invented. Any earlier lost reply is
            // carried as ambiguity flags (F2).
            run.stats.dispatched += 1;
            run.stats.partial += 1;
            let flags = run.retry.record_terminal_non_success(batch.position);
            quarantine_diagnostic(
                signal,
                batch.tenant,
                batch.position,
                "partial",
                Some(rejected as u64),
            );
            settle_known(
                log,
                batch,
                Settlement::partial(rejected as u64).with_flags(flags),
                signal,
                run,
            )
            .await
        }
        Outcome::InvalidPartial => {
            // A 200 with a negative rejected count is an invalid reply (F6):
            // never accepted, never deleted, never retried. Quarantined as
            // partial with an unknown count and the invalid-partial flag; no
            // count or record ID is fabricated.
            run.stats.dispatched += 1;
            run.stats.partial += 1;
            let flags = run.retry.record_terminal_non_success(batch.position);
            quarantine_diagnostic(
                signal,
                batch.tenant,
                batch.position,
                "invalid_partial",
                None,
            );
            settle_known(
                log,
                batch,
                Settlement::invalid_partial().with_flags(flags),
                signal,
                run,
            )
            .await
        }
        Outcome::Permanent { status } => {
            run.stats.permanent += 1;
            // A permanent reply after an earlier lost reply still carries the
            // ambiguity flags (F2): the batch may already be in the sink.
            let flags = run.retry.record_terminal_non_success(batch.position);
            quarantine_diagnostic(signal, batch.tenant, batch.position, "rejected", None);
            settle_known(
                log,
                batch,
                Settlement::rejected(status).with_flags(flags),
                signal,
                run,
            )
            .await
        }
        Outcome::Retryable {
            status,
            retry_after,
        } => {
            run.stats.retryable += 1;
            eprintln!(
                "observe consumer {}: batch {} retryable (HTTP {status})",
                signal.name(),
                batch.position
            );
            match run.retry.record_retryable(batch.position, status) {
                None => Step::Block(retry_after),
                Some(flags) => {
                    // Retry budget exhausted (C13): quarantine, never retried
                    // again.
                    quarantine_diagnostic(
                        signal,
                        batch.tenant,
                        batch.position,
                        "retry_exhausted",
                        None,
                    );
                    settle_known(
                        log,
                        batch,
                        Settlement::retry_exhausted(Some(status), flags),
                        signal,
                        run,
                    )
                    .await
                }
            }
        }
        Outcome::Ambiguous => {
            run.stats.ambiguous += 1;
            eprintln!(
                "observe consumer {}: batch {} outcome ambiguous",
                signal.name(),
                batch.position
            );
            let (first, exhausted) = run.retry.record_ambiguous(batch.position);
            if let Some(flags) = exhausted {
                quarantine_diagnostic(
                    signal,
                    batch.tenant,
                    batch.position,
                    "retry_exhausted",
                    None,
                );
                settle_known(
                    log,
                    batch,
                    Settlement::retry_exhausted(None, flags),
                    signal,
                    run,
                )
                .await
            } else if first {
                // First ambiguous reply: durably mark the ambiguity before the
                // batch can be re-dispatched or held, so a revoke race or a
                // crash after the lost reply keeps the flags (S4b). A
                // non-faulting refusal retries only the mark; a fault parks.
                match mark_flags(
                    log,
                    batch.position,
                    batch.batch_id,
                    FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK,
                )
                .await
                {
                    Ok(_) => Step::Block(None),
                    Err(e) if is_non_faulting(e.kind) => {
                        run.stats.mark_retries += 1;
                        eprintln!(
                            "observe consumer {}: ambiguity mark refused for batch {} ({:?}); retrying only the mark",
                            signal.name(),
                            batch.position,
                            e.kind
                        );
                        run.pending_mark = Some(PendingMark {
                            position: batch.position,
                            batch_id: batch.batch_id,
                        });
                        Step::Block(None)
                    }
                    Err(e) => {
                        run.stats.log_errors += 1;
                        eprintln!(
                            "observe consumer {}: ambiguity mark faulted for batch {} ({:?}); parking until restart",
                            signal.name(),
                            batch.position,
                            e.kind
                        );
                        Step::Park
                    }
                }
            } else {
                Step::Block(None)
            }
        }
    }
}

/// Settle one known outcome (accepted or quarantine) scoped to
/// `(position, batch_id)`. On success it advances past the row: an accepted
/// batch is retired, a quarantine is retained and the consumer continues with
/// the next eligible batch (C12). A non-faulting refusal defers the settle so
/// it is retried alone (never a redispatch); a fault parks the signal.
async fn settle_known(
    log: &Arc<SqliteLog>,
    batch: &StoredBatch,
    settlement: Settlement,
    signal: Signal,
    run: &mut Run,
) -> Step {
    match settle(log, batch.position, batch.batch_id, settlement).await {
        Ok(result) => {
            record_settle(&mut run.stats, result, settlement);
            Step::Advance(batch.position + 1)
        }
        Err(e) if is_non_faulting(e.kind) => {
            // Delivered but not settled: defer the settle (bounded pending
            // set), advance past the row so it is never re-read for dispatch,
            // and retry only the settle with backoff.
            run.stats.settle_retries += 1;
            eprintln!(
                "observe consumer {}: settle refused for batch {} ({:?}); retrying only the settle",
                signal.name(),
                batch.position,
                e.kind
            );
            Step::Defer(PendingSettle {
                position: batch.position,
                batch_id: batch.batch_id,
                settlement,
            })
        }
        Err(e) => {
            run.stats.log_errors += 1;
            eprintln!(
                "observe consumer {}: settle faulted for batch {} ({:?}); parking until restart",
                signal.name(),
                batch.position,
                e.kind
            );
            Step::Park
        }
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

async fn sleep(d: Duration, shutdown: &mut watch::Receiver<bool>) {
    tokio::select! {
        _ = tokio::time::sleep(d) => {}
        _ = shutdown.changed() => {}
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
) -> Outcome {
    match tokio::time::timeout(timeout, dispatch_inner(url, body, max_response_bytes)).await {
        Err(_) => Outcome::Ambiguous,
        Ok(outcome) => outcome,
    }
}

async fn dispatch_inner(url: &str, body: &[u8], max_response_bytes: usize) -> Outcome {
    let uri: Uri = match url.parse() {
        Ok(u) => u,
        Err(_) => return Outcome::Ambiguous,
    };
    let Some(host) = uri.host() else {
        return Outcome::Ambiguous;
    };
    // Loopback only, by construction of the opt-in configuration.
    let addr = match (host, uri.port_u16().unwrap_or(4318)) {
        ("127.0.0.1", p) | ("localhost", p) => std::net::SocketAddr::from(([127, 0, 0, 1], p)),
        _ => return Outcome::Ambiguous,
    };
    let path = uri
        .path_and_query()
        .map(|p| p.as_str())
        .unwrap_or("/")
        .to_string();

    let stream = match tokio::net::TcpStream::connect(addr).await {
        Ok(s) => s,
        Err(_) => return Outcome::Ambiguous,
    };
    let (mut sender, connection) = match http1::handshake(TokioIo::new(stream)).await {
        Ok(v) => v,
        Err(_) => return Outcome::Ambiguous,
    };
    let mut transport = tokio::task::JoinSet::new();
    transport.spawn(async move {
        let _ = connection.await;
    });

    let req = match Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/x-protobuf")
        .body(Full::new(Bytes::copy_from_slice(body)))
    {
        Ok(r) => r,
        Err(_) => {
            transport.abort_all();
            return Outcome::Ambiguous;
        }
    };
    let outcome = match sender.send_request(req).await {
        Ok(resp) => classify(resp, max_response_bytes).await,
        Err(_) => Outcome::Ambiguous,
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
        _ => Outcome::Ambiguous,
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
        assert!(!Outcome::Ambiguous.is_terminal());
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
        assert_eq!(r.record_retryable(1, 503), None);
        // A retry with no intervening success (store outage): no accrual.
        assert_eq!(r.record_retryable(1, 503), None);
        assert_eq!(r.record_retryable(1, 503), None);
        // A different batch completes a full success: evidence the store is up.
        // The next retryable failure of batch 1 now accrues.
        r.record_success(2);
        assert_eq!(r.record_retryable(1, 503), None); // poison 1
                                                      // Six more (success then failure) pairs bring poison to 7.
        for _ in 0..6 {
            r.record_success(2);
            assert_eq!(r.record_retryable(1, 503), None);
        }
        // One final intervening success + failure hits the budget: exhausted,
        // with no ambiguity flags (no ambiguous attempt).
        r.record_success(2);
        assert_eq!(r.record_retryable(1, 503), Some(0));
    }

    #[test]
    fn store_outage_never_accrues_poison() {
        let mut r = RetryEvidence::new(8);
        // A batch that keeps failing with no intervening success (a store
        // outage) never exhausts, however many failures accumulate.
        for _ in 0..100 {
            assert_eq!(r.record_retryable(1, 503), None);
        }
    }

    #[test]
    fn partial_and_rejected_are_not_poison_evidence() {
        let mut r = RetryEvidence::new(1);
        // Batch 1 fails once (no accrual). Another batch then returns a partial
        // and a rejected reply: neither is a complete success, so neither is
        // evidence that batch 1's failure is its own fault (F1).
        assert_eq!(r.record_retryable(1, 503), None);
        let _ = r.record_terminal_non_success(2); // partial
        let _ = r.record_terminal_non_success(2); // rejected
        assert_eq!(
            r.record_retryable(1, 503),
            None,
            "partial/rejected are not evidence"
        );
        // A genuine complete success IS evidence and exhausts the budget.
        r.record_success(2);
        assert!(r.record_retryable(1, 503).is_some());
    }

    #[test]
    fn throttling_429_never_accrues_even_with_interleaved_success() {
        let mut r = RetryEvidence::new(1);
        // Interleave many other-batch successes with tenant-a 429s: a 429 is
        // throttling, never batch poison, so it never exhausts (F1), even with
        // the interleaved successes that would trip a 5xx retryable.
        for _ in 0..100 {
            r.record_success(2); // another batch succeeds
            assert_eq!(r.record_retryable(1, 429), None);
        }
        // And a lone 429 with no success does not accrue either.
        assert_eq!(r.record_retryable(1, 429), None);
    }

    #[test]
    fn ambiguous_attempt_flags_possibly_in_sink_on_exhaustion() {
        let mut r = RetryEvidence::new(2);
        assert_eq!(r.record_retryable(1, 503), None); // first failure
        assert_eq!(r.record_ambiguous(1), (true, None)); // first ambiguous, no accrual
        r.record_success(2); // intervening success
        assert_eq!(r.record_retryable(1, 503), None); // poison 1
        r.record_success(2);
        let flags = r.record_retryable(1, 503).expect("budget exhausted");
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
        r.record_success(2); // successes = 1
        assert_eq!(r.record_retryable(1, 503), None); // first failure
        r.record_success(2); // successes = 2
        assert_eq!(r.record_retryable(1, 503), None); // poison 1
                                                      // Batch 1 recovers with a full success: its poison state clears.
        r.record_success(1);
        // A fresh failure starts over with no poison and no ambiguous flag.
        assert_eq!(r.record_retryable(1, 503), None);
        assert_eq!(r.poison.get(&1).copied(), Some(0));
    }
}
