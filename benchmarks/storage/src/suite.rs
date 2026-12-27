//! The shared adapter suite. Every adapter runs the same checks; a check for a
//! capability the adapter does not declare asserts the typed refusal. A
//! declaration the suite cannot prove is reported unverified, which is not a
//! pass; [`Report::accepted`] tolerates that for durability alone.
//!
//! Records come from the TEST-062 corpus and are compared twice: typed values
//! against what was written, and `p1-bench`'s reconciler against the corpus
//! regenerated from its seed. Identical repeats are collapsed before counting;
//! only an adapter that declares batch dedup is held to the number of rows a
//! query returns. An adapter whose writes are not visible on success is given
//! time to show them.
//!
//! The checks that are not about one signal run on the adapter's first: logs if
//! it declares them, and spans otherwise. Every signal it does not declare must
//! be refused.

use crate::contract::{
    Adapter, Aggregate, AggregateQuery, AggregateResult, BatchId, Call, Capability, Data,
    Declarations, LogData, Page, RecordId, Row, Signal, SpanData, StoreError, StoredRow, TenantId,
    TraceId, Window,
};
use crate::promote::{promote, Field, Value, LOG_FIELDS, SPAN_FIELDS};
use anyhow::{anyhow, ensure, Context, Result};
use opentelemetry_proto::tonic::collector::logs::v1::ExportLogsServiceRequest;
use opentelemetry_proto::tonic::collector::trace::v1::ExportTraceServiceRequest;
use opentelemetry_proto::tonic::common::v1::{
    any_value::Value as Any, AnyValue, InstrumentationScope, KeyValue,
};
use opentelemetry_proto::tonic::resource::v1::Resource;
use p1_bench::record::{self, Corpus};
use p1_bench::{reconcile, wire};
use prost::Message;
use serde::Serialize;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::{sleep, Instant};

/// What the suite needs from the running store besides the adapter.
#[allow(async_fn_in_trait)]
pub trait Harness {
    /// Kill the store without warning and start it again over the same data.
    async fn restart(&mut self) -> Result<()>;

    /// While on, the next write that reaches the store is carried out and its
    /// reply is lost.
    fn set_reply_loss(&mut self, on: bool);
}

#[derive(Clone, Debug)]
pub struct Config {
    /// Prefix of every tenant this run writes, so runs do not see each other.
    pub namespace: String,
    pub seed: u64,
    /// Added to the corpus's near-1970 times.
    pub time_base_ns: u64,
    /// How long an adapter whose writes are not visible on success may take.
    pub settle_wait: Duration,
}

pub const CHECKS: [&str; 17] = [
    "round_trip",
    "promoted_fields",
    "replay",
    "lost_reply",
    "identical_records",
    "time_range",
    "large_page",
    "late_arrival",
    "trace_lookup",
    "record_lookup",
    "tenant_isolation",
    "visibility",
    "time_limit",
    "spans",
    "aggregates",
    "deletion",
    "durability",
];

/// Run last: it stops the store under the others.
pub const RESTART_CHECK: &str = "restart";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Verdict {
    Pass,
    Fail,
    /// The adapter declares something this suite cannot prove.
    Unverified,
}

/// What a check saw go wrong, where it can say. A store that returns an error
/// has none, so a dead store cannot look like the fault a check is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
pub enum Cause {
    ExtraRows,
    MissingRows,
    NotVisible,
    /// The truncation flag was wrong.
    Truncation,
    /// A record or a promoted column came back different.
    Altered,
    WrongAggregate,
    /// A call ran past an execution limit the adapter declares.
    LimitIgnored,
    Unproven,
}

#[derive(Debug)]
struct Finding {
    cause: Cause,
    message: String,
}

impl std::fmt::Display for Finding {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Finding {}

fn finding(cause: Cause, message: impl Into<String>) -> anyhow::Error {
    anyhow::Error::new(Finding {
        cause,
        message: message.into(),
    })
}

#[derive(Debug, Serialize)]
pub struct Outcome {
    pub check: &'static str,
    pub verdict: Verdict,
    pub cause: Option<Cause>,
    pub detail: String,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub declarations: Declarations,
    pub outcomes: Vec<Outcome>,
}

impl Report {
    /// Every check ran and passed; an unverified one did not.
    pub fn passed(&self) -> bool {
        self.outcomes.iter().all(|o| o.verdict == Verdict::Pass)
    }

    /// The trial's gate: every check passed, except that durability, which this
    /// suite cannot prove, may stay unverified.
    pub fn accepted(&self) -> bool {
        self.outcomes.iter().all(|o| {
            o.verdict == Verdict::Pass
                || (o.check == "durability" && o.verdict == Verdict::Unverified)
        })
    }
}

const RUN: &str = "storage";
const HOUR_NS: u64 = 3_600_000_000_000;
const LIMIT: usize = 1000;
/// Far under any limit worth declaring, and too short for the calls made with it.
const TOO_SHORT: Duration = Duration::from_millis(1);

struct Suite<'a, A: Adapter> {
    adapter: &'a A,
    config: &'a Config,
    /// The longest an acknowledged write has taken to appear.
    lag: Cell<Duration>,
    /// Batch IDs handed out so far.
    batches: Cell<u64>,
}

impl<A: Adapter> Suite<'_, A> {
    fn tenant(&self, name: &str) -> Result<TenantId> {
        Ok(TenantId::new(format!("{}-{name}", self.config.namespace))?)
    }

    /// A window holding the whole corpus, including a late record.
    fn everything(&self) -> Window {
        Window {
            start_ns: self.config.time_base_ns.saturating_sub(40 * HOUR_NS),
            end_ns: self.config.time_base_ns.saturating_add(HOUR_NS / 2),
        }
    }

    /// [`log_rows`] with this run's seed and times.
    fn rows(&self, corpus: Corpus, owner: &str, count: u64) -> Result<Vec<Row>> {
        log_rows(self.config, corpus, owner, count)
    }

    /// [`span_rows`] with this run's seed and times.
    fn spans(&self, corpus: Corpus, owner: &str, count: u64) -> Result<Vec<Row>> {
        span_rows(self.config, corpus, owner, count)
    }

    /// The signal the checks that are not about one signal run on.
    fn signal(&self) -> Signal {
        if self.declares(Signal::Logs) {
            Signal::Logs
        } else {
            Signal::Spans
        }
    }

    fn declares(&self, signal: Signal) -> bool {
        self.adapter.declarations().signals.contains(&signal)
    }

    /// [`Self::rows`] or [`Self::spans`], by [`Self::signal`].
    fn records(&self, corpus: Corpus, owner: &str, count: u64) -> Result<Vec<Row>> {
        match self.signal() {
            Signal::Logs => self.rows(corpus, owner, count),
            Signal::Spans => self.spans(corpus, owner, count),
        }
    }

    fn batch(&self) -> Result<BatchId> {
        self.batches.set(self.batches.get() + 1);
        Ok(BatchId::new(format!("b{}", self.batches.get()))?)
    }

    /// Write, and return once a query can see the rows.
    async fn write(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        self.send(tenant, rows).await?;
        self.settle(tenant, rows).await
    }

    /// [`Self::write`] as one batch under an ID the caller can use again.
    async fn write_as(&self, tenant: &TenantId, batch: &BatchId, rows: &[Row]) -> Result<()> {
        self.adapter
            .write(Call::new(tenant), batch, rows)
            .await
            .context("write")?;
        self.settle(tenant, rows).await
    }

    async fn send(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        for chunk in rows.chunks(50) {
            self.adapter
                .write(Call::new(tenant), &self.batch()?, chunk)
                .await
                .context("write")?;
        }
        Ok(())
    }

    fn visible_on_success(&self) -> bool {
        self.adapter.declarations().visible_on_success
    }

    /// Wait for acknowledged rows to appear, unless the adapter says they
    /// already have. `visibility` holds an adapter to that claim.
    async fn settle(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        if self.visible_on_success() {
            return Ok(());
        }
        self.wait_visible(tenant, rows).await
    }

    async fn wait_visible(&self, tenant: &TenantId, rows: &[Row]) -> Result<()> {
        let Some(first) = rows.first() else {
            return Ok(());
        };
        let signal = first.data.signal();
        let started = Instant::now();
        loop {
            let seen = self
                .adapter
                .time_range(Call::new(tenant), signal, self.everything(), LIMIT)
                .await
                .context("waiting for a write")?
                .rows;
            if rows
                .iter()
                .all(|r| seen.iter().any(|s| s.id == r.id && s.data == r.data))
            {
                self.lag.set(self.lag.get().max(started.elapsed()));
                return Ok(());
            }
            if started.elapsed() > self.config.settle_wait {
                return Err(finding(Cause::MissingRows, "a write never became visible"));
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    /// Before asserting that a late adapter did not add a row: wait longer than
    /// it has been seen to take. It cannot prove the row never arrives.
    async fn drain(&self) {
        if !self.visible_on_success() {
            sleep((2 * self.lag.get()).max(Duration::from_millis(500))).await;
        }
    }

    async fn all(&self, tenant: &TenantId, signal: Signal) -> Result<Page> {
        let page = self
            .adapter
            .time_range(Call::new(tenant), signal, self.everything(), LIMIT)
            .await
            .context("time range")?;
        ensure!(!page.truncated, "unexpectedly truncated");
        Ok(page)
    }

    async fn by_id(
        &self,
        tenant: &TenantId,
        signal: Signal,
        id: &RecordId,
    ) -> Result<Vec<StoredRow>> {
        let page = self
            .adapter
            .record(Call::new(tenant), signal, id, self.everything(), LIMIT)
            .await
            .context("record lookup")?;
        untruncated(page)
    }

    async fn by_trace(
        &self,
        tenant: &TenantId,
        signal: Signal,
        trace: TraceId,
    ) -> Result<Vec<StoredRow>> {
        let page = self
            .adapter
            .trace(Call::new(tenant), signal, trace, self.everything(), LIMIT)
            .await
            .context("trace lookup")?;
        untruncated(page)
    }

    /// [`reconcile_corpus`] with this run's seed and times.
    fn reconcile(
        &self,
        corpus: Corpus,
        owner: &str,
        count: u64,
        stored: &[StoredRow],
    ) -> Result<()> {
        reconcile_corpus(self.config, corpus, owner, count, stored)
    }

    async fn round_trip(&self) -> Result<String> {
        let variants = [
            ("base", Corpus::default()),
            (
                "sparse",
                Corpus {
                    sparse_fields: true,
                    ..Corpus::default()
                },
            ),
            (
                "nested",
                Corpus {
                    nested_secret: true,
                    ..Corpus::default()
                },
            ),
        ];
        for (name, corpus) in variants {
            let tenant = self.tenant(&format!("round-{name}"))?;
            let written = self.records(corpus, "a", 40)?;
            self.write(&tenant, &written).await?;
            let stored = logical(self.all(&tenant, self.signal()).await?.rows);
            same(&written, &stored).with_context(|| name)?;
            self.reconcile(corpus, "a", 40, &stored)
                .with_context(|| name)?;
        }
        Ok("40 records each of the base, sparse and nested corpus".into())
    }

    async fn promoted_fields(&self) -> Result<String> {
        let tenant = self.tenant("promoted")?;
        let signal = self.signal();
        let base = self.records(Corpus::default(), "a", 4)?;
        let edit = |index: usize, attributes: Vec<KeyValue>| {
            let mut row = base[index].clone();
            let (resource, own) = match &mut row.data {
                Data::Log(log) => (&mut log.resource, &mut log.record.attributes),
                Data::Span(span) => (&mut span.resource, &mut span.span.attributes),
            };
            own.extend(attributes);
            if let Some(resource) = resource {
                resource.attributes.extend([
                    text("deployment.environment.name", "prod"),
                    text("service.version", "1.2.3"),
                    text("deployment.id", "d-7"),
                ]);
            }
            row
        };
        let longest = "v".repeat(256);
        let mut rows = vec![
            edit(
                0,
                vec![
                    text("observer.run.id", "run-1"),
                    text("session.id", "session \"quoted\" \\ é"),
                    text("gen_ai.request.model", &longest),
                    text("gen_ai.tool.name", "search"),
                    text("error.type", ""),
                ],
            ),
            edit(
                1,
                vec![
                    attribute("observer.run.id", Any::IntValue(7)),
                    text("gen_ai.request.model", &format!("{longest}v")),
                ],
            ),
            // Loki rewrites U+FFFD in a column unless the adapter guards it.
            edit(2, vec![text("gen_ai.tool.name", "caf\u{fffd} \\ \\uFFFD")]),
            base[3].clone(),
        ];
        // Nothing to promote at all.
        // A span keeps its trace ID: a store may refuse one without.
        match &mut rows[3].data {
            Data::Log(log) => {
                log.resource = None;
                log.record.severity_number = 0;
                log.record.trace_id.clear();
                log.record.span_id.clear();
            }
            Data::Span(span) => {
                span.resource = None;
                span.span.span_id.clear();
                span.span.status = None;
                span.span.name.clear();
                span.span.end_time_unix_nano = 0;
            }
        }
        self.write(&tenant, &rows).await?;
        let stored = logical(self.all(&tenant, signal).await?.rows);
        same(&rows, &stored)?;
        let by_id = |id: &RecordId| stored.iter().find(|r| r.id == *id).context("row");
        let fields = match signal {
            Signal::Logs => LOG_FIELDS.len(),
            Signal::Spans => SPAN_FIELDS.len(),
        };
        let full = &by_id(&rows[0].id)?.promoted;
        ensure!(
            full.present().count_ones() as usize == fields,
            "all {fields} fields present"
        );
        let wrong = &by_id(&rows[1].id)?.promoted;
        ensure!(
            wrong.rejected == Field::RunId.bit() | Field::Model.bit(),
            "rejected mask {}",
            wrong.rejected
        );
        let none = &by_id(&rows[3].id)?.promoted;
        let kept = match signal {
            Signal::Logs => 0,
            Signal::Spans => Field::TraceId.bit(),
        };
        ensure!(
            none.present() == kept && none.rejected == 0,
            "absent fields"
        );
        Ok("present, empty, 256-byte, wrong-type, oversize and absent values".into())
    }

    async fn replay(&self) -> Result<String> {
        let tenant = self.tenant("replay")?;
        let written = self.records(Corpus::default(), "a", 20)?;
        let batch = self.batch()?;
        self.write_as(&tenant, &batch, &written).await?;
        self.write_as(&tenant, &batch, &written).await?;
        self.drain().await;
        let page = self.all(&tenant, self.signal()).await?;
        let raw = page.rows.len();
        let stored = logical(page.rows);
        same(&written, &stored)?;
        if self.adapter.declarations().batch_dedup {
            ensure!(raw == written.len(), "declared dedup, {raw} rows returned");
            Ok("the replay added no row".into())
        } else {
            Ok("one logical record per ID; no claim on stored copies".into())
        }
    }

    async fn lost_reply<H: Harness>(&self, harness: &mut H) -> Result<String> {
        let tenant = self.tenant("lost")?;
        let written = self.records(Corpus::default(), "a", 10)?;
        let batch = self.batch()?;
        harness.set_reply_loss(true);
        let first = self
            .adapter
            .write(Call::new(&tenant), &batch, &written)
            .await;
        harness.set_reply_loss(false);
        ensure!(
            matches!(first, Err(StoreError::Indeterminate(_))),
            "a lost reply must be indeterminate, got {first:?}"
        );
        // Visibility is promised for an acknowledged write, not for this one.
        self.wait_visible(&tenant, &written).await?;
        let committed = logical(self.all(&tenant, self.signal()).await?.rows);
        same(&written, &committed).context("before the retry")?;
        self.write_as(&tenant, &batch, &written).await?;
        self.drain().await;
        let stored = logical(self.all(&tenant, self.signal()).await?.rows);
        same(&written, &stored).context("after the retry")?;
        Ok("indeterminate, committed, and one logical copy after retry".into())
    }

    async fn identical_records(&self) -> Result<String> {
        let tenant = self.tenant("identical")?;
        let one = self.records(Corpus::default(), "a", 1)?.remove(0);
        let twin = Row {
            id: RecordId::new("twin")?,
            data: one.data.clone(),
        };
        self.write(&tenant, &[one.clone(), twin.clone(), one.clone()])
            .await?;
        let stored = logical(self.all(&tenant, self.signal()).await?.rows);
        same(&[one, twin], &stored)?;
        Ok("equal content under two IDs counts as two".into())
    }

    async fn time_range(&self) -> Result<String> {
        let tenant = self.tenant("range")?;
        let written = self.records(Corpus::default(), "a", 8)?;
        self.write(&tenant, &written).await?;
        let at = |index: usize| written[index].data.time_ns();
        let ask = |start_ns, end_ns, limit| {
            self.adapter.time_range(
                Call::new(&tenant),
                self.signal(),
                Window { start_ns, end_ns },
                limit,
            )
        };
        let inner = ask(at(2), at(6), LIMIT).await?;
        same(&written[2..6], &logical(inner.rows)).context("[3rd, 7th)")?;
        let one = ask(at(0), at(0) + 1, LIMIT).await?;
        same(&written[..1], &logical(one.rows)).context("one nanosecond")?;
        let none = ask(at(7) + 1, at(7) + 1000, LIMIT).await?;
        ensure!(none.rows.is_empty() && !none.truncated, "empty window");
        let short = ask(at(0), at(7) + 1, 3).await?;
        ensure!(short.truncated, "limit 3 of 8 must say truncated");
        same(&written[..3], &short.rows).context("first three")?;
        let exact = ask(at(0), at(7) + 1, 8).await?;
        ensure!(!exact.truncated && exact.rows.len() == 8, "limit 8 of 8");
        let empty = ask(at(0), at(0), LIMIT).await;
        ensure!(
            matches!(empty, Err(StoreError::Invalid(_))),
            "an empty window is refused, got {empty:?}"
        );
        Ok("half-open bounds, ordering and truncation".into())
    }

    /// One page of several megabytes, more than a store's default message size.
    async fn large_page(&self) -> Result<String> {
        let tenant = self.tenant("large")?;
        let mut written = self.records(Corpus::default(), "a", LIMIT as u64)?;
        // The corpus's spans are too small for this on their own.
        for row in &mut written {
            if let Data::Span(span) = &mut row.data {
                let padding = text("observer.test.padding", &"x".repeat(2048));
                span.span.attributes.push(padding);
            }
        }
        self.write(&tenant, &written).await?;
        let stored = logical(self.all(&tenant, self.signal()).await?.rows);
        same(&written, &stored)?;
        let bytes: usize = written.iter().map(encoded_len).sum();
        ensure!(bytes > 2 << 20, "page of {bytes} record bytes is too small");
        Ok(format!("{LIMIT} rows, {bytes} record bytes in one page"))
    }

    async fn late_arrival(&self) -> Result<String> {
        let tenant = self.tenant("late")?;
        let mut written = self.records(Corpus::default(), "a", 2)?;
        match &mut written[1].data {
            Data::Log(log) => log.record.time_unix_nano -= 30 * HOUR_NS,
            Data::Span(span) => {
                span.span.start_time_unix_nano -= 30 * HOUR_NS;
                span.span.end_time_unix_nano -= 30 * HOUR_NS;
            }
        }
        self.write(&tenant, &written[..1]).await?;
        self.write(&tenant, &written[1..]).await?;
        let stored = logical(self.all(&tenant, self.signal()).await?.rows);
        written.reverse();
        same(&written, &stored)?;
        Ok("a record 30h behind the newest is stored and ordered".into())
    }

    /// A long trace, then the same lookup under a limit and a window.
    async fn trace_lookup(&self) -> Result<String> {
        let tenant = self.tenant("trace")?;
        let signal = self.signal();
        let mut written = self.records(Corpus::default(), "a", 125)?;
        let shared = trace_of(&written[1])?;
        for row in &mut written[2..121] {
            set_trace(row, shared);
        }
        // Spans come in trees that share a trace; the first record must not.
        if trace_of(&written[0])? == shared {
            set_trace(&mut written[0], TraceId([1; 16]));
        }
        self.write(&tenant, &written).await?;
        let long = &written[1..121];
        same(long, &self.by_trace(&tenant, signal, shared).await?).context("shared trace")?;
        let single = self
            .by_trace(&tenant, signal, trace_of(&written[0])?)
            .await?;
        same(&written[..1], &single).context("single-record trace")?;
        let unknown = self.by_trace(&tenant, signal, TraceId([9; 16])).await?;
        ensure!(
            unknown.is_empty(),
            "unknown trace returned {}",
            unknown.len()
        );
        let at = |index: usize| written[index].data.time_ns();
        let ask = |window, limit| {
            self.adapter
                .trace(Call::new(&tenant), signal, shared, window, limit)
        };
        let short = ask(self.everything(), 5).await?;
        page_is(short, &long[..5], true).context("limit 5 of 120")?;
        let exact = ask(self.everything(), 120).await?;
        page_is(exact, long, false).context("limit 120 of 120")?;
        let window = Window {
            start_ns: at(10),
            end_ns: at(20),
        };
        let inner = ask(window, LIMIT).await?;
        page_is(inner, &written[10..20], false).context("window inside the trace")?;
        Ok("a 120-record trace, its limit and window, and unknown IDs".into())
    }

    /// Two versions of one record ID, which are both kept (spec 27.7), give the
    /// lookup something to truncate and to leave outside a window.
    async fn record_lookup(&self) -> Result<String> {
        let tenant = self.tenant("record")?;
        let signal = self.signal();
        let written = self.records(Corpus::default(), "a", 8)?;
        self.write(&tenant, &written).await?;
        let mut changed = written[4].clone();
        match &mut changed.data {
            Data::Log(log) => log.record.time_unix_nano += 500,
            Data::Span(span) => {
                span.span.start_time_unix_nano += 500;
                span.span.end_time_unix_nano += 500;
            }
        }
        self.write(&tenant, std::slice::from_ref(&changed)).await?;
        let versions = [written[4].clone(), changed];
        let id = &versions[0].id;
        same(&versions, &self.by_id(&tenant, signal, id).await?)?;
        // A second version at the very same time, which a store that replaces
        // rows by tenant, time and ID would lose.
        let mut rival = written[6].clone();
        diverge(&mut rival);
        self.write(&tenant, std::slice::from_ref(&rival)).await?;
        let found = self.by_id(&tenant, signal, &rival.id).await?;
        same(&[written[6].clone(), rival], &found).context("two versions at one time")?;
        let unknown = self
            .by_id(&tenant, signal, &RecordId::new("absent")?)
            .await?;
        ensure!(unknown.is_empty(), "unknown ID returned {}", unknown.len());
        let ask = |window, limit| {
            self.adapter
                .record(Call::new(&tenant), signal, id, window, limit)
        };
        let short = ask(self.everything(), 1).await?;
        page_is(short, &versions[..1], true).context("limit 1 of 2")?;
        let exact = ask(self.everything(), 2).await?;
        page_is(exact, &versions, false).context("limit 2 of 2")?;
        let later = Window {
            start_ns: versions[0].data.time_ns() + 1,
            ..self.everything()
        };
        let found = ask(later, LIMIT).await?;
        page_is(found, &versions[1..], false).context("window after the first")?;
        let earlier = Window {
            end_ns: versions[1].data.time_ns(),
            ..self.everything()
        };
        let found = ask(earlier, LIMIT).await?;
        page_is(found, &versions[..1], false).context("window ending at the second")?;
        Ok("known and unknown IDs, two versions, one shared time, limit and window".into())
    }

    /// Two tenants with the same record, trace and span IDs, and a third that
    /// wrote nothing.
    async fn tenant_isolation(&self) -> Result<String> {
        let signal = self.signal();
        let owners = ["a", "b"];
        // One batch ID for both: it names a batch within a tenant only.
        let batch = self.batch()?;
        for owner in owners {
            let rows = self.records(Corpus::default(), owner, 8)?;
            self.write_as(&self.tenant(&format!("iso-{owner}"))?, &batch, &rows)
                .await?;
        }
        for owner in owners {
            let tenant = self.tenant(&format!("iso-{owner}"))?;
            let own = self.records(Corpus::default(), owner, 8)?;
            let stored = logical(self.all(&tenant, signal).await?.rows);
            same(&own, &stored).with_context(|| format!("time range as {owner}"))?;
            self.reconcile(Corpus::default(), owner, 8, &stored)?;
            let traced = self.by_trace(&tenant, signal, trace_of(&own[2])?).await?;
            same(&in_trace(&own, trace_of(&own[2])?)?, &traced)
                .with_context(|| format!("trace as {owner}"))?;
            let found = self.by_id(&tenant, signal, &own[2].id).await?;
            same(&own[2..3], &found).with_context(|| format!("record as {owner}"))?;
        }
        let bystander = self.tenant("iso-c")?;
        let shared = self.records(Corpus::default(), "a", 3)?.remove(2);
        ensure!(
            self.all(&bystander, signal).await?.rows.is_empty(),
            "time range as c"
        );
        let traced = self
            .by_trace(&bystander, signal, trace_of(&shared)?)
            .await?;
        ensure!(traced.is_empty(), "trace as c");
        ensure!(
            self.by_id(&bystander, signal, &shared.id).await?.is_empty(),
            "record as c"
        );
        Ok("time range, trace and record lookups stay inside the tenant".into())
    }

    /// Query once, straight after the reply. A declared guarantee must hold on
    /// that first query; otherwise wait and report how long it took.
    async fn visibility(&self) -> Result<String> {
        let tenant = self.tenant("visible")?;
        let written = self.records(Corpus::default(), "a", 10)?;
        let declared = self.visible_on_success();
        self.adapter
            .write(Call::new(&tenant), &self.batch()?, &written)
            .await?;
        let replied = Instant::now();
        loop {
            let stored = logical(self.all(&tenant, self.signal()).await?.rows);
            if stored.len() >= written.len() {
                same(&written, &stored)?;
                return Ok(format!(
                    "declared {declared}; complete {} ms after the reply",
                    replied.elapsed().as_millis()
                ));
            }
            if declared {
                let message = format!(
                    "declared visible on success, first query saw {} of {}",
                    stored.len(),
                    written.len()
                );
                return Err(finding(Cause::NotVisible, message));
            }
            if replied.elapsed() >= self.config.settle_wait {
                return Err(finding(Cause::NotVisible, "never became visible"));
            }
            sleep(Duration::from_millis(100)).await;
        }
    }

    async fn time_limit(&self) -> Result<String> {
        let declared = self.adapter.declarations();
        let tenant = self.tenant("limit")?;
        // Enough rows for reading them all to outlast a millisecond.
        let written = self.records(Corpus::default(), "a", LIMIT as u64)?;
        self.write(&tenant, &written).await?;
        let read = |limit| {
            self.adapter.time_range(
                Call::within(&tenant, limit),
                self.signal(),
                self.everything(),
                LIMIT,
            )
        };
        let query = if declared.query_time_limit.is_some() {
            let generous = read(Duration::from_secs(10)).await?;
            same(&written, &logical(generous.rows))?;
            for attempt in 1..=3 {
                match read(TOO_SHORT).await {
                    Err(StoreError::TimedOut) => {}
                    Ok(page) => {
                        let message = format!(
                            "attempt {attempt}: a 1 ms query returned {} rows",
                            page.rows.len()
                        );
                        return Err(finding(Cause::LimitIgnored, message));
                    }
                    Err(error) => return Err(error).context("a 1 ms query"),
                }
            }
            same(
                std::slice::from_ref(&written[6]),
                &self.by_id(&tenant, self.signal(), &written[6].id).await?,
            )?;
            "a 1 ms limit ends a query as TimedOut"
        } else {
            refuses(
                read(Duration::from_secs(1)).await,
                Capability::QueryTimeLimit,
            )?;
            "query limit refused"
        };
        let write = self.write_limit(&written).await?;
        Ok(format!(
            "{query}; {write}; the declared maxima are not exercised"
        ))
    }

    async fn write_limit(&self, rows: &[Row]) -> Result<String> {
        let tenant = self.tenant("limit-write")?;
        let (one, many) = rows.split_at(1);
        let generous = Call::within(&tenant, Duration::from_secs(10));
        if self.adapter.declarations().write_time_limit.is_none() {
            let refused = self.adapter.write(generous, &self.batch()?, one).await;
            refuses(refused, Capability::WriteTimeLimit)?;
            self.drain().await;
            ensure!(
                self.all(&tenant, self.signal()).await?.rows.is_empty(),
                "a refused write stored a row"
            );
            return Ok("write limit refused".into());
        }
        self.adapter.write(generous, &self.batch()?, one).await?;
        let batch = self.batch()?;
        for attempt in 1..=3 {
            let call = Call::within(&tenant, TOO_SHORT);
            match self.adapter.write(call, &batch, many).await {
                Err(StoreError::TimedOut) => {}
                Ok(()) => {
                    let message = format!("attempt {attempt}: a 1 ms write was acknowledged");
                    return Err(finding(Cause::LimitIgnored, message));
                }
                Err(error) => return Err(error).context("a 1 ms write"),
            }
        }
        self.drain().await;
        let kept = logical(self.all(&tenant, self.signal()).await?.rows).len() - one.len();
        // A timed-out write may or may not be stored; the same batch ID makes
        // writing it again safe either way.
        self.write_as(&tenant, &batch, many).await?;
        self.drain().await;
        same(rows, &logical(self.all(&tenant, self.signal()).await?.rows))?;
        Ok(format!(
            "a 1 ms write is TimedOut ({kept} of {} rows stored by it), then retried once",
            many.len()
        ))
    }

    /// Spans get the checks logs get, and stay apart from logs. A signal the
    /// adapter does not declare is refused.
    async fn span_checks(&self) -> Result<String> {
        if !self.declares(Signal::Spans) {
            self.refused(Signal::Spans).await?;
            return Ok("not declared; spans are refused".into());
        }
        let spans = Signal::Spans;
        let variants = [
            ("base", Corpus::default()),
            (
                "sparse",
                Corpus {
                    sparse_fields: true,
                    ..Corpus::default()
                },
            ),
            (
                "nested",
                Corpus {
                    nested_secret: true,
                    ..Corpus::default()
                },
            ),
        ];
        for (name, corpus) in variants {
            let tenant = self.tenant(&format!("span-{name}"))?;
            let written = self.spans(corpus, "a", 40)?;
            self.write(&tenant, &written).await?;
            let stored = logical(self.all(&tenant, spans).await?.rows);
            same(&written, &stored).with_context(|| name)?;
            self.reconcile(corpus, "a", 40, &stored)
                .with_context(|| name)?;
        }

        // A replayed batch, then a lookup of one tree by its trace ID.
        let tenant = self.tenant("span-trace")?;
        let written = self.spans(Corpus::default(), "a", 24)?;
        let batch = self.batch()?;
        self.write_as(&tenant, &batch, &written).await?;
        self.write_as(&tenant, &batch, &written).await?;
        self.drain().await;
        let page = self.all(&tenant, spans).await?;
        if self.adapter.declarations().batch_dedup {
            let raw = page.rows.len();
            ensure!(raw == written.len(), "declared dedup, {raw} rows returned");
        }
        same(&written, &logical(page.rows)).context("after a replay")?;
        let tree = &written[8..16];
        let trace = trace_of(&tree[0])?;
        same(tree, &self.by_trace(&tenant, spans, trace).await?).context("one trace")?;
        let ask = |window, limit| {
            self.adapter
                .trace(Call::new(&tenant), spans, trace, window, limit)
        };
        let short = ask(self.everything(), 3).await?;
        page_is(short, &tree[..3], true).context("limit 3 of 8 spans")?;
        let window = Window {
            start_ns: tree[2].data.time_ns(),
            end_ns: tree[5].data.time_ns(),
        };
        page_is(ask(window, LIMIT).await?, &tree[2..5], false).context("window in a trace")?;
        let unknown = self.by_trace(&tenant, spans, TraceId([9; 16])).await?;
        ensure!(unknown.is_empty(), "unknown trace");

        // Two versions of one span ID at one time.
        let mut rival = written[3].clone();
        if let Data::Span(span) = &mut rival.data {
            span.span.name = "rival".into();
        }
        self.write(&tenant, std::slice::from_ref(&rival)).await?;
        let found = self.by_id(&tenant, spans, &rival.id).await?;
        let id = rival.id.clone();
        same(&[written[3].clone(), rival], &found).context("two versions of a span")?;
        let page = self
            .adapter
            .record(Call::new(&tenant), spans, &id, self.everything(), 1)
            .await?;
        ensure!(page.truncated && page.rows.len() == 1, "limit 1 of 2 spans");

        // The same record, trace, span and batch IDs under two tenants.
        let batch = self.batch()?;
        for owner in ["a", "b"] {
            let own = self.spans(Corpus::default(), owner, 8)?;
            self.write_as(&self.tenant(&format!("span-iso-{owner}"))?, &batch, &own)
                .await?;
        }
        for owner in ["a", "b"] {
            let tenant = self.tenant(&format!("span-iso-{owner}"))?;
            let own = self.spans(Corpus::default(), owner, 8)?;
            let stored = logical(self.all(&tenant, spans).await?.rows);
            same(&own, &stored).with_context(|| format!("spans as {owner}"))?;
            let traced = self.by_trace(&tenant, spans, trace_of(&own[0])?).await?;
            same(&own, &traced).with_context(|| format!("trace as {owner}"))?;
            let found = self.by_id(&tenant, spans, &own[2].id).await?;
            same(&own[2..3], &found).with_context(|| format!("span as {owner}"))?;
        }
        let bystander = self.tenant("span-iso-c")?;
        ensure!(
            self.all(&bystander, spans).await?.rows.is_empty(),
            "spans as c"
        );

        if !self.declares(Signal::Logs) {
            self.refused(Signal::Logs).await?;
            return Ok("three corpora, replay, trace, record and tenant; logs are refused".into());
        }

        // One record ID and one trace ID in both signals of one tenant.
        let tenant = self.tenant("span-signals")?;
        let span = self.spans(Corpus::default(), "a", 1)?.remove(0);
        let mut log = self.rows(Corpus::default(), "a", 1)?.remove(0);
        log.id = span.id.clone();
        if let Data::Log(data) = &mut log.data {
            data.record.trace_id = trace_of(&span)?.0.to_vec();
        }
        let mixed = [log.clone(), span.clone()];
        let refused = self
            .adapter
            .write(Call::new(&tenant), &self.batch()?, &mixed)
            .await;
        ensure!(
            matches!(refused, Err(StoreError::Invalid(_))),
            "a batch of two signals is refused, got {refused:?}"
        );
        self.drain().await;
        for signal in [Signal::Logs, spans] {
            let rows = self.all(&tenant, signal).await?.rows;
            ensure!(rows.is_empty(), "a refused batch stored a row");
        }
        for row in &mixed {
            self.write(&tenant, std::slice::from_ref(row)).await?;
        }
        for row in &mixed {
            let signal = row.data.signal();
            let one = std::slice::from_ref(row);
            same(one, &self.by_id(&tenant, signal, &row.id).await?).context("by ID")?;
            let traced = self.by_trace(&tenant, signal, trace_of(row)?).await?;
            same(one, &traced).context("by trace")?;
        }
        Ok("three corpora, replay, trace, record, tenant and signal separation".into())
    }

    /// An adapter without a signal refuses it, whole batches included.
    async fn refused(&self, missing: Signal) -> Result<()> {
        let tenant = self.tenant("refused")?;
        let wanted = Capability::Signal(missing);
        let log = self.rows(Corpus::default(), "a", 1)?.remove(0);
        let span = self.spans(Corpus::default(), "a", 1)?.remove(0);
        let id = match missing {
            Signal::Logs => log.id.clone(),
            Signal::Spans => span.id.clone(),
        };
        let call = Call::new(&tenant);
        refuses(
            self.adapter.write(call, &self.batch()?, &[log, span]).await,
            wanted,
        )?;
        self.drain().await;
        ensure!(
            self.all(&tenant, self.signal()).await?.rows.is_empty(),
            "a refused batch stored a row"
        );
        let window = self.everything();
        refuses(
            self.adapter.time_range(call, missing, window, LIMIT).await,
            wanted,
        )?;
        refuses(
            self.adapter
                .trace(call, missing, TraceId([1; 16]), window, LIMIT)
                .await,
            wanted,
        )?;
        refuses(
            self.adapter.record(call, missing, &id, window, LIMIT).await,
            wanted,
        )
    }

    /// Ask one aggregate and compare it with the same one over `written`.
    async fn aggregate_is(
        &self,
        tenant: &TenantId,
        written: &[Row],
        query: AggregateQuery<'_>,
        window: Window,
    ) -> Result<()> {
        let signal = written.first().map_or(Signal::Logs, |r| r.data.signal());
        let got = self
            .adapter
            .aggregate(Call::new(tenant), signal, query, window)
            .await;
        if !self
            .adapter
            .declarations()
            .aggregates
            .contains(&query.kind())
        {
            return refuses(got, Capability::Aggregate(query.kind()));
        }
        let got = got.with_context(|| format!("{query:?}"))?;
        let want = expected(written, query, window);
        if got != want {
            let message = format!("{query:?}: expected {want:?}, got {got:?}");
            return Err(finding(Cause::WrongAggregate, message));
        }
        Ok(())
    }

    /// Counts, time buckets and quantiles over logical records: repeats once,
    /// conflicting versions each, another tenant's rows never.
    async fn aggregates(&self) -> Result<String> {
        let declared = self.adapter.declarations();
        let sparse = Corpus {
            sparse_fields: true,
            ..Corpus::default()
        };
        let mut cases = Vec::new();
        if declared.signals.contains(&Signal::Logs) {
            cases.push((self.rows(sparse, "a", 40)?, Field::Severity));
        }
        if declared.signals.contains(&Signal::Spans) {
            cases.push((self.spans(sparse, "a", 40)?, Field::Duration));
        }
        for (written, number) in cases {
            let signal = written[0].data.signal();
            let tenant = self.tenant(&format!("agg-{signal:?}"))?;
            let batch = self.batch()?;
            self.write_as(&tenant, &batch, &written).await?;
            self.write_as(&tenant, &batch, &written).await?;
            // The same records again, as a new batch.
            self.write(&tenant, &written[..5]).await?;
            let mut rival = written[1].clone();
            match &mut rival.data {
                Data::Log(log) => log.record.severity_text = "rival".into(),
                Data::Span(span) => span.span.name = "rival".into(),
            }
            self.write(&tenant, std::slice::from_ref(&rival)).await?;
            let other = self.tenant(&format!("agg-other-{signal:?}"))?;
            self.write(&other, &written[..8]).await?;
            self.drain().await;

            let mut logical = written.clone();
            logical.push(rival);
            let everything = self.everything();
            let inside = Window {
                start_ns: written[10].data.time_ns(),
                end_ns: written[30].data.time_ns(),
            };
            let levels: &[u16] = &[1, 250, 500, 950, 990, 1000];
            let queries = [
                AggregateQuery::Count { group_by: number },
                AggregateQuery::Count {
                    group_by: Field::Service,
                },
                AggregateQuery::Count {
                    group_by: Field::Tool,
                },
                AggregateQuery::TimeBuckets { width_ns: 8_000 },
                AggregateQuery::Quantiles {
                    field: number,
                    per_mille: levels,
                },
            ];
            for query in queries {
                for window in [everything, inside] {
                    self.aggregate_is(&tenant, &logical, query, window).await?;
                }
            }
            // A window whose only records lack the field: sparse record 2.
            let at = written[1].data.time_ns();
            let lacking = Window {
                start_ns: at,
                end_ns: at + 1,
            };
            if signal == Signal::Logs {
                let query = AggregateQuery::Quantiles {
                    field: number,
                    per_mille: levels,
                };
                self.aggregate_is(&tenant, &logical, query, lacking).await?;
            }
            let bystander = self.tenant(&format!("agg-none-{signal:?}"))?;
            for query in queries {
                let got = self
                    .adapter
                    .aggregate(Call::new(&bystander), signal, query, everything)
                    .await;
                if declared.aggregates.contains(&query.kind()) {
                    let empty = expected(&[], query, everything);
                    ensure!(got.as_ref() == Ok(&empty), "bystander {query:?}: {got:?}");
                }
            }
            if declared.aggregates.len() == Aggregate::ALL.len() {
                for query in [
                    AggregateQuery::Quantiles {
                        field: Field::Service,
                        per_mille: levels,
                    },
                    AggregateQuery::Quantiles {
                        field: number,
                        per_mille: &[1001],
                    },
                    AggregateQuery::TimeBuckets { width_ns: 0 },
                ] {
                    let got = self
                        .adapter
                        .aggregate(Call::new(&tenant), signal, query, everything)
                        .await;
                    ensure!(
                        matches!(got, Err(StoreError::Invalid(_))),
                        "{query:?} is refused, got {got:?}"
                    );
                }
            }
        }
        Ok(if declared.aggregates.is_empty() {
            "not declared; aggregates are refused".into()
        } else {
            format!(
                "{:?} over repeats, conflicts, absent fields and two tenants",
                declared.aggregates
            )
        })
    }

    /// Delete by tenant and record IDs, and nothing else goes.
    async fn deletion(&self) -> Result<String> {
        let declared = self.adapter.declarations();
        let tenant = self.tenant("delete-a")?;
        let other = self.tenant("delete-b")?;
        let signal = self.signal();
        let written = self.records(Corpus::default(), "a", 8)?;
        let mut rival = written[2].clone();
        diverge(&mut rival);
        self.write(&tenant, &written).await?;
        self.write(&tenant, std::slice::from_ref(&rival)).await?;
        self.write(&other, &written).await?;
        let mut all = written.clone();
        all.push(rival);
        let gone = [
            written[1].id.clone(),
            written[2].id.clone(),
            RecordId::new("absent")?,
        ];
        if declared.deletion.is_none() {
            let refused = self.adapter.delete(Call::new(&tenant), signal, &gone).await;
            refuses(refused, Capability::Deletion)?;
            self.drain().await;
            same(&all, &logical(self.all(&tenant, signal).await?.rows))?;
            return Ok("not declared; deletion is refused".into());
        }
        // A span under one of the doomed IDs, which deleting logs must not touch.
        // With one signal there is no other to spare.
        let spare = if signal == Signal::Logs && declared.signals.contains(&Signal::Spans) {
            let mut span = self.spans(Corpus::default(), "a", 1)?.remove(0);
            span.id = written[1].id.clone();
            self.write(&tenant, std::slice::from_ref(&span)).await?;
            Some(span)
        } else {
            None
        };
        self.adapter
            .delete(Call::new(&tenant), signal, &gone)
            .await
            .context("delete")?;
        self.drain().await;
        let kept: Vec<Row> = all.into_iter().filter(|r| !gone.contains(&r.id)).collect();
        same(&kept, &logical(self.all(&tenant, signal).await?.rows)).context("after delete")?;
        for id in &gone {
            let found = self.by_id(&tenant, signal, id).await?;
            ensure!(found.is_empty(), "{id:?} is still found by ID");
        }
        let traced = self
            .by_trace(&tenant, signal, trace_of(&written[2])?)
            .await?;
        // Spans of one trace share it, so others of the trace remain.
        same(&in_trace(&kept, trace_of(&written[2])?)?, &traced)
            .context("by trace after delete")?;
        let count = AggregateQuery::Count {
            group_by: Field::Service,
        };
        self.aggregate_is(&tenant, &kept, count, self.everything())
            .await?;
        same(&written, &logical(self.all(&other, signal).await?.rows))
            .context("another tenant's records")?;
        if let Some(span) = spare {
            let found = self.by_id(&tenant, Signal::Spans, &span.id).await?;
            same(std::slice::from_ref(&span), &found).context("the other signal")?;
        }
        // Asking again, or for nothing, changes nothing.
        for ids in [&gone[..], &[]] {
            self.adapter
                .delete(Call::new(&tenant), signal, ids)
                .await
                .context("delete again")?;
        }
        same(&kept, &logical(self.all(&tenant, signal).await?.rows))?;
        Ok("every version of the named IDs, in one tenant and signal".into())
    }

    /// Only the claim: `restart` kills a process, which keeps the operating
    /// system's cache, so no check here can tell a synced write from an unsynced
    /// one. The round trip first means a dead store fails instead.
    async fn durability(&self) -> Result<String> {
        let tenant = self.tenant("durable")?;
        let written = self.records(Corpus::default(), "a", 2)?;
        self.write(&tenant, &written).await?;
        same(
            &written,
            &logical(self.all(&tenant, self.signal()).await?.rows),
        )?;
        if self.adapter.declarations().synced_before_ack {
            return Err(finding(
                Cause::Unproven,
                "declares a write synced before the reply; this suite cannot prove it",
            ));
        }
        Ok("no sync before the reply is claimed".into())
    }

    async fn restart<H: Harness>(&self, harness: &mut H) -> Result<String> {
        let tenant = self.tenant("restart")?;
        let mut written = Vec::new();
        if self.declares(Signal::Logs) {
            written.push((Signal::Logs, self.rows(Corpus::default(), "a", 40)?));
        }
        if self.declares(Signal::Spans) {
            written.push((Signal::Spans, self.spans(Corpus::default(), "a", 40)?));
        }
        // Killed straight after the last reply, before any wait to see the rows.
        for (_, rows) in &written {
            self.send(&tenant, rows).await?;
        }
        harness.restart().await?;
        for (signal, rows) in &written {
            self.settle(&tenant, rows).await?;
            let stored = logical(self.all(&tenant, *signal).await?.rows);
            same(rows, &stored)?;
            self.reconcile(Corpus::default(), "a", 40, &stored)?;
        }
        Ok("every acknowledged record survived a killed store process".into())
    }
}

/// Corpus log records `1..=count` of corpus tenant `owner`, decoded from the
/// generator's own OTLP request. Record IDs are the same for every tenant,
/// as trace and span IDs already are.
pub(crate) fn log_rows(
    config: &Config,
    corpus: Corpus,
    owner: &str,
    count: u64,
) -> Result<Vec<Row>> {
    (1..=count)
        .map(|seq| {
            let mut log = record::log_record(corpus, config.seed, owner, seq, RUN);
            record::rebase_log(&mut log, config.time_base_ns);
            let request =
                ExportLogsServiceRequest::decode(wire::encode_logs_request(vec![log]).as_slice())?;
            let mut group = request.resource_logs.into_iter().next().context("group")?;
            let mut scope = group.scope_logs.pop().context("scope")?;
            Ok(Row {
                id: RecordId::new(format!("log-{seq}"))?,
                data: Data::Log(Box::new(LogData {
                    resource: group.resource,
                    scope: scope.scope,
                    resource_schema_url: group.schema_url,
                    scope_schema_url: scope.schema_url,
                    record: scope.log_records.pop().context("record")?,
                })),
            })
        })
        .collect()
}

/// [`log_rows`] for spans. Spans form trees of 8 that share a trace ID.
pub(crate) fn span_rows(
    config: &Config,
    corpus: Corpus,
    owner: &str,
    count: u64,
) -> Result<Vec<Row>> {
    (1..=count)
        .map(|seq| {
            let mut span = record::span(corpus, config.seed, owner, seq, RUN);
            record::rebase_span(&mut span, config.time_base_ns);
            let request = ExportTraceServiceRequest::decode(
                wire::encode_traces_request(vec![span]).as_slice(),
            )?;
            let mut group = request.resource_spans.into_iter().next().context("group")?;
            let mut scope = group.scope_spans.pop().context("scope")?;
            Ok(Row {
                id: RecordId::new(format!("span-{seq}"))?,
                data: Data::Span(Box::new(SpanData {
                    resource: group.resource,
                    scope: scope.scope,
                    resource_schema_url: group.schema_url,
                    scope_schema_url: scope.schema_url,
                    span: scope.spans.pop().context("span")?,
                })),
            })
        })
        .collect()
}

/// Ask the corpus reconciler whether `stored` is exactly `owner`'s records
/// `1..=count`.
pub(crate) fn reconcile_corpus(
    config: &Config,
    corpus: Corpus,
    owner: &str,
    count: u64,
    stored: &[StoredRow],
) -> Result<()> {
    let signal = match stored.first().context("nothing stored")?.data.signal() {
        Signal::Logs => "logs",
        Signal::Spans => "traces",
    };
    let intent = reconcile::Intent {
        tenant: owner.into(),
        signal: signal.into(),
        first_seq: 1,
        last_seq: count,
    };
    let result = reconcile::ResultLine {
        tenant: owner.into(),
        signal: signal.into(),
        first_seq: 1,
        last_seq: count,
        http_status: 200,
        rejected: 0,
        outcome: "success".into(),
    };
    let deliveries = stored
        .iter()
        .map(|row| delivery(owner, row))
        .collect::<Result<Vec<_>>>()?;
    let verdict = reconcile::reconcile_rebased(
        config.time_base_ns,
        config.seed,
        "a0",
        RUN,
        &[intent],
        &[result],
        &deliveries,
        &[],
        corpus,
    );
    for (name, found) in [
        ("missing", &verdict.acked_missing),
        ("corrupt", &verdict.corrupt),
        ("duplicate", &verdict.duplicate_deliveries),
        ("stranded", &verdict.stranded),
        ("foreign run", &verdict.foreign_run),
    ] {
        ensure!(found.is_empty(), "reconcile {name}: {found:?}");
    }
    ensure!(
        verdict.unique_delivered_count == verdict.intent_record_count,
        "reconcile saw {} of {} records",
        verdict.unique_delivered_count,
        verdict.intent_record_count
    );
    Ok(())
}

fn encoded_len(row: &Row) -> usize {
    match &row.data {
        Data::Log(log) => log.record.encoded_len(),
        Data::Span(span) => span.span.encoded_len(),
    }
}

/// The logical rows of a lookup that had room for every match.
fn untruncated(page: Page) -> Result<Vec<StoredRow>> {
    if page.truncated {
        return Err(finding(Cause::Truncation, "unexpectedly truncated"));
    }
    Ok(logical(page.rows))
}

/// A page holding exactly `written`, and saying whether more matched.
fn page_is(page: Page, written: &[Row], truncated: bool) -> Result<()> {
    same(written, &logical(page.rows))?;
    if page.truncated != truncated {
        let message = format!("truncated should be {truncated}");
        return Err(finding(Cause::Truncation, message));
    }
    Ok(())
}

/// Collapse identical repeats of one record. Rows that share an ID but differ are
/// a conflict and are all kept. Expects rows ordered by time, then ID.
pub(crate) fn logical(rows: Vec<StoredRow>) -> Vec<StoredRow> {
    let mut kept: Vec<StoredRow> = Vec::with_capacity(rows.len());
    for row in rows {
        let repeat = kept
            .iter()
            .rev()
            .take_while(|k| (k.time_ns, &k.id) == (row.time_ns, &row.id))
            .any(|k| *k == row);
        if !repeat {
            kept.push(row);
        }
    }
    kept
}

/// `stored` must be exactly `written`, in event time then ID order, with the
/// promoted columns the written records call for. Versions that share a time and
/// ID may come in either order.
pub(crate) fn same(written: &[Row], stored: &[StoredRow]) -> Result<()> {
    let mut expected: Vec<&Row> = written.iter().collect();
    expected.sort_by(|a, b| (a.data.time_ns(), &a.id).cmp(&(b.data.time_ns(), &b.id)));
    let ids = |rows: &mut dyn Iterator<Item = &RecordId>| {
        rows.map(|id| id.as_str().to_owned())
            .collect::<BTreeSet<_>>()
    };
    let want = ids(&mut expected.iter().map(|r| &r.id));
    let got = ids(&mut stored.iter().map(|r| &r.id));
    if stored.len() != expected.len() || want != got {
        let missing: Vec<_> = want.difference(&got).take(5).collect();
        let unexpected: Vec<_> = got.difference(&want).take(5).collect();
        let message = format!(
            "expected {} rows, got {}; missing {missing:?}; unexpected {unexpected:?}",
            expected.len(),
            stored.len(),
        );
        let cause = if missing.is_empty() && stored.len() > expected.len() {
            Cause::ExtraRows
        } else {
            Cause::MissingRows
        };
        return Err(finding(cause, message));
    }
    ensure!(
        stored
            .windows(2)
            .all(|w| (w[0].time_ns, &w[0].id) <= (w[1].time_ns, &w[1].id)),
        "rows are out of order"
    );
    for found in stored {
        let id = found.id.as_str();
        let altered = |what: String| finding(Cause::Altered, format!("{id}: {what}"));
        let at = expected
            .iter()
            .position(|r| r.id == found.id && r.data == found.data)
            .ok_or_else(|| altered("typed record differs".into()))?;
        let row = expected.remove(at);
        if found.time_ns != row.data.time_ns() {
            return Err(altered("time differs".into()));
        }
        if found.promoted != promote(&row.data) {
            return Err(altered(format!(
                "promoted columns differ: {:?}",
                found.promoted
            )));
        }
    }
    Ok(())
}

/// What `query` should answer over `rows`, each a distinct logical record.
fn expected(rows: &[Row], query: AggregateQuery<'_>, window: Window) -> AggregateResult {
    let inside = rows
        .iter()
        .filter(|r| (window.start_ns..window.end_ns).contains(&r.data.time_ns()));
    match query {
        AggregateQuery::Count { group_by } => {
            let mut groups = BTreeMap::new();
            for row in inside {
                *groups
                    .entry(promote(&row.data).values.get(&group_by).cloned())
                    .or_insert(0) += 1;
            }
            AggregateResult::Count(groups.into_iter().collect())
        }
        AggregateQuery::TimeBuckets { width_ns } => {
            let mut buckets = BTreeMap::new();
            for row in inside {
                *buckets
                    .entry(row.data.time_ns() / width_ns * width_ns)
                    .or_insert(0) += 1;
            }
            AggregateResult::TimeBuckets(buckets.into_iter().collect())
        }
        AggregateQuery::Quantiles { field, per_mille } => {
            let mut values: Vec<u64> = inside
                .filter_map(|r| match promote(&r.data).values.get(&field) {
                    Some(Value::Int(n)) => Some(*n),
                    _ => None,
                })
                .collect();
            values.sort_unstable();
            let rank = |q: &u16| (usize::from(*q) * values.len()).div_ceil(1000).max(1) - 1;
            AggregateResult::Quantiles(
                (!values.is_empty()).then(|| per_mille.iter().map(|q| values[rank(q)]).collect()),
            )
        }
    }
}

/// A stored row as the reconciler reads a sink delivery.
fn delivery(owner: &str, row: &StoredRow) -> Result<reconcile::Delivery> {
    let attributes = match &row.data {
        Data::Log(log) => &log.record.attributes,
        Data::Span(span) => &span.span.attributes,
    };
    let attribute = |key: &str| {
        attributes
            .iter()
            .find(|a| a.key == key)
            .and_then(|a| a.value.as_ref())
            .and_then(|v| v.value.as_ref())
    };
    let (Some(Any::IntValue(seq)), Some(Any::StringValue(run))) =
        (attribute(record::SEQ_KEY), attribute(record::RUN_KEY))
    else {
        return Err(anyhow!("{}: not a corpus record", row.id.as_str()));
    };
    let scope_info = |scope: &Option<InstrumentationScope>| {
        let scope = scope.clone().unwrap_or_default();
        record::ScopeInfo {
            name: scope.name,
            version: scope.version,
            attributes: scope.attributes,
        }
    };
    let resource = |resource: &Option<Resource>| resource.clone().unwrap_or_default().attributes;
    let (signal, content) = match &row.data {
        Data::Log(log) => (
            "logs",
            record::canonical_log_content(
                &resource(&log.resource),
                &scope_info(&log.scope),
                &log.resource_schema_url,
                &log.scope_schema_url,
                &log.record,
            ),
        ),
        Data::Span(span) => (
            "traces",
            record::canonical_span_content(
                &resource(&span.resource),
                &scope_info(&span.scope),
                &span.resource_schema_url,
                &span.scope_schema_url,
                &span.span,
            ),
        ),
    };
    Ok(reconcile::Delivery {
        tenant: owner.into(),
        signal: signal.into(),
        seq: u64::try_from(*seq)?,
        run: run.clone(),
        record_id: Some(row.id.as_str().into()),
        content: content.to_string(),
    })
}

fn set_trace(row: &mut Row, trace: TraceId) {
    match &mut row.data {
        Data::Log(log) => log.record.trace_id = trace.0.to_vec(),
        Data::Span(span) => span.span.trace_id = trace.0.to_vec(),
    }
}

/// Make another version of a record: the same ID and time, other content.
fn diverge(row: &mut Row) {
    match &mut row.data {
        Data::Log(log) => log.record.severity_text = "rival".into(),
        Data::Span(span) => span.span.name = "rival".into(),
    }
}

/// The rows of one trace.
fn in_trace(rows: &[Row], trace: TraceId) -> Result<Vec<Row>> {
    let mut found = Vec::new();
    for row in rows {
        if trace_of(row)? == trace {
            found.push(row.clone());
        }
    }
    Ok(found)
}

pub(crate) fn trace_of(row: &Row) -> Result<TraceId> {
    let id = match &row.data {
        Data::Log(log) => &log.record.trace_id,
        Data::Span(span) => &span.span.trace_id,
    };
    Ok(TraceId(id.as_slice().try_into()?))
}

fn refuses<T: std::fmt::Debug>(result: Result<T, StoreError>, wanted: Capability) -> Result<()> {
    match result {
        Err(StoreError::Unsupported(capability)) if capability == wanted => Ok(()),
        other => Err(anyhow!("expected Unsupported({wanted:?}), got {other:?}")),
    }
}

fn attribute(key: &str, value: Any) -> KeyValue {
    KeyValue {
        key: key.into(),
        value: Some(AnyValue { value: Some(value) }),
        key_strindex: 0,
    }
}

fn text(key: &str, value: &str) -> KeyValue {
    attribute(key, Any::StringValue(value.into()))
}

/// Run every check, each on its own tenants. A failure does not stop the rest.
pub async fn run<A: Adapter, H: Harness>(adapter: &A, harness: &mut H, config: &Config) -> Report {
    let suite = Suite {
        adapter,
        config,
        lag: Cell::default(),
        batches: Cell::default(),
    };
    let mut outcomes = Vec::new();
    for check in CHECKS.into_iter().chain([RESTART_CHECK]) {
        harness.set_reply_loss(false);
        let result = match check {
            "round_trip" => suite.round_trip().await,
            "promoted_fields" => suite.promoted_fields().await,
            "replay" => suite.replay().await,
            "lost_reply" => suite.lost_reply(harness).await,
            "identical_records" => suite.identical_records().await,
            "time_range" => suite.time_range().await,
            "large_page" => suite.large_page().await,
            "late_arrival" => suite.late_arrival().await,
            "trace_lookup" => suite.trace_lookup().await,
            "record_lookup" => suite.record_lookup().await,
            "tenant_isolation" => suite.tenant_isolation().await,
            "visibility" => suite.visibility().await,
            "time_limit" => suite.time_limit().await,
            "spans" => suite.span_checks().await,
            "aggregates" => suite.aggregates().await,
            "deletion" => suite.deletion().await,
            "durability" => suite.durability().await,
            RESTART_CHECK => suite.restart(harness).await,
            _ => Err(anyhow!("no such check")),
        };
        let (verdict, cause, detail) = match result {
            Ok(detail) => (Verdict::Pass, None, detail),
            Err(error) => {
                let cause = error.downcast_ref::<Finding>().map(|f| f.cause);
                let verdict = if cause == Some(Cause::Unproven) {
                    Verdict::Unverified
                } else {
                    Verdict::Fail
                };
                (verdict, cause, format!("{error:#}"))
            }
        };
        outcomes.push(Outcome {
            check,
            verdict,
            cause,
            detail,
        });
    }
    Report {
        declarations: adapter.declarations(),
        outcomes,
    }
}
