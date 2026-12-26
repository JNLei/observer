//! Negative controls: adapters broken on purpose. The suite must withhold a pass
//! from each one, at the check written for that fault and for that reason.

use crate::contract::{
    Adapter, AggregateQuery, AggregateResult, BatchId, Call, Capability, Data, Declarations, Page,
    RecordId, Row, Signal, StoreError, TenantId, TraceId, Window,
};
use crate::suite::{Cause, Report};
use std::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    /// Reads return every tenant's rows.
    DropsTenantFilter,
    /// Replies to a write before doing it; the batch is written when the next
    /// one arrives.
    RepliesBeforeWriting,
    /// Leaves the last record of every batch out.
    LosesOneRecord,
    /// Declares a synced write it has no way to back.
    ClaimsSync,
    /// Trace lookups stop at three rows and do not say so.
    CutsTraces,
    /// Record lookups stop at the limit and do not say so.
    HidesRecordTruncation,
    /// Trace lookups look outside the window.
    TraceIgnoresWindow,
    /// Record lookups look outside the window.
    RecordIgnoresWindow,
    /// Keeps one row per time and record ID, as a store that replaces on them
    /// would.
    MergesSameTimeVersions,
    /// Acknowledges deletions and does nothing.
    IgnoresDelete,
    /// Reports one more record in every group and bucket than there is.
    CountsExtra,
    /// Runs writes without the limit asked for.
    IgnoresWriteLimit,
    /// Stores spans without their events.
    DropsSpanEvents,
}

impl Fault {
    pub const ALL: [Fault; 13] = [
        Fault::DropsTenantFilter,
        Fault::RepliesBeforeWriting,
        Fault::LosesOneRecord,
        Fault::ClaimsSync,
        Fault::CutsTraces,
        Fault::HidesRecordTruncation,
        Fault::TraceIgnoresWindow,
        Fault::RecordIgnoresWindow,
        Fault::MergesSameTimeVersions,
        Fault::IgnoresDelete,
        Fault::CountsExtra,
        Fault::IgnoresWriteLimit,
        Fault::DropsSpanEvents,
    ];

    /// Whether the fault changes anything an adapter with these declarations
    /// does. One that already claims synced writes cannot be made to claim them.
    pub fn applies(self, declared: &Declarations) -> bool {
        match self {
            Fault::ClaimsSync => !declared.synced_before_ack,
            Fault::IgnoresDelete => declared.deletion.is_some(),
            Fault::CountsExtra => !declared.aggregates.is_empty(),
            Fault::IgnoresWriteLimit => declared.write_time_limit.is_some(),
            Fault::DropsSpanEvents => declared.signals.contains(&Signal::Spans),
            _ => true,
        }
    }

    /// The check that exists to catch this fault.
    pub fn caught_by(self) -> &'static str {
        match self {
            Fault::DropsTenantFilter => "tenant_isolation",
            Fault::RepliesBeforeWriting => "visibility",
            Fault::LosesOneRecord => "round_trip",
            Fault::ClaimsSync => "durability",
            Fault::CutsTraces | Fault::TraceIgnoresWindow => "trace_lookup",
            Fault::HidesRecordTruncation
            | Fault::RecordIgnoresWindow
            | Fault::MergesSameTimeVersions => "record_lookup",
            Fault::IgnoresDelete => "deletion",
            Fault::CountsExtra => "aggregates",
            Fault::IgnoresWriteLimit => "time_limit",
            Fault::DropsSpanEvents => "spans",
        }
    }

    /// What that check must see. Failing it any other way, as with a store that
    /// is down, is not catching the fault.
    pub fn cause(self) -> Cause {
        match self {
            Fault::DropsTenantFilter
            | Fault::TraceIgnoresWindow
            | Fault::RecordIgnoresWindow
            | Fault::IgnoresDelete => Cause::ExtraRows,
            Fault::LosesOneRecord | Fault::CutsTraces | Fault::MergesSameTimeVersions => {
                Cause::MissingRows
            }
            Fault::CountsExtra => Cause::WrongAggregate,
            Fault::IgnoresWriteLimit => Cause::LimitIgnored,
            Fault::DropsSpanEvents => Cause::Altered,
            Fault::RepliesBeforeWriting => Cause::NotVisible,
            Fault::HidesRecordTruncation => Cause::Truncation,
            Fault::ClaimsSync => Cause::Unproven,
        }
    }

    pub fn caught_in(self, report: &Report) -> bool {
        report
            .outcomes
            .iter()
            .any(|o| o.check == self.caught_by() && o.cause == Some(self.cause()))
    }
}

const WIDER_NS: u64 = 100 * 3_600_000_000_000;

#[derive(Clone, Copy)]
enum Read<'a> {
    Range,
    Trace(TraceId),
    Record(&'a RecordId),
}

pub struct Broken<'a, A> {
    inner: &'a A,
    fault: Fault,
    tenants: Mutex<Vec<TenantId>>,
    pending: Mutex<Option<(TenantId, BatchId, Vec<Row>)>>,
}

impl<'a, A: Adapter> Broken<'a, A> {
    pub fn new(inner: &'a A, fault: Fault) -> Self {
        Broken {
            inner,
            fault,
            tenants: Mutex::default(),
            pending: Mutex::default(),
        }
    }

    async fn read(
        &self,
        call: Call<'_>,
        read: Read<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let mut tenants = vec![call.tenant.clone()];
        if self.fault == Fault::DropsTenantFilter {
            let seen = self.tenants.lock().expect("tenant list");
            tenants.extend(seen.iter().filter(|t| *t != call.tenant).cloned());
        }
        let ignores_window = matches!(
            (self.fault, &read),
            (Fault::TraceIgnoresWindow, Read::Trace(_))
                | (Fault::RecordIgnoresWindow, Read::Record(_))
        );
        let window = if ignores_window {
            // Wider than any window the suite uses, and still one Loki accepts.
            Window {
                start_ns: window.start_ns.saturating_sub(WIDER_NS),
                end_ns: window.end_ns.saturating_add(WIDER_NS),
            }
        } else {
            window
        };
        let mut page = Page::default();
        for tenant in &tenants {
            let call = Call { tenant, ..call };
            let one = match read {
                Read::Range => self.inner.time_range(call, signal, window, limit).await?,
                Read::Trace(trace) => self.inner.trace(call, signal, trace, window, limit).await?,
                Read::Record(id) => self.inner.record(call, signal, id, window, limit).await?,
            };
            page.truncated |= one.truncated;
            page.rows.extend(one.rows);
        }
        page.rows
            .sort_by(|a, b| (a.time_ns, &a.id).cmp(&(b.time_ns, &b.id)));
        match (self.fault, read) {
            (Fault::CutsTraces, Read::Trace(_)) => {
                page.rows.truncate(3);
                page.truncated = false;
            }
            (Fault::HidesRecordTruncation, Read::Record(_)) => page.truncated = false,
            (Fault::MergesSameTimeVersions, _) => page
                .rows
                .dedup_by(|a, b| a.time_ns == b.time_ns && a.id == b.id),
            _ => {}
        }
        Ok(page)
    }
}

/// An adapter seen as one for spans only, so that the suite's core checks, which
/// run on the first declared signal, run on spans. Not a negative control.
pub struct SpansOnly<'a, A>(pub &'a A);

impl<A> SpansOnly<'_, A> {
    fn only_spans(signal: Signal) -> Result<(), StoreError> {
        match signal {
            Signal::Spans => Ok(()),
            logs => Err(StoreError::Unsupported(Capability::Signal(logs))),
        }
    }
}

impl<A: Adapter> Adapter for SpansOnly<'_, A> {
    fn declarations(&self) -> Declarations {
        Declarations {
            signals: &[Signal::Spans],
            ..self.0.declarations()
        }
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        for row in rows {
            Self::only_spans(row.data.signal())?;
        }
        self.0.write(call, batch, rows).await
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        Self::only_spans(signal)?;
        self.0.time_range(call, signal, window, limit).await
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        Self::only_spans(signal)?;
        self.0.trace(call, signal, trace, window, limit).await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        Self::only_spans(signal)?;
        self.0.record(call, signal, id, window, limit).await
    }

    async fn aggregate(
        &self,
        call: Call<'_>,
        signal: Signal,
        query: AggregateQuery<'_>,
        window: Window,
    ) -> Result<AggregateResult, StoreError> {
        Self::only_spans(signal)?;
        self.0.aggregate(call, signal, query, window).await
    }

    async fn delete(
        &self,
        call: Call<'_>,
        signal: Signal,
        ids: &[RecordId],
    ) -> Result<(), StoreError> {
        Self::only_spans(signal)?;
        self.0.delete(call, signal, ids).await
    }
}

impl<A: Adapter> Adapter for Broken<'_, A> {
    fn declarations(&self) -> Declarations {
        let mut declarations = self.inner.declarations();
        if self.fault == Fault::ClaimsSync {
            declarations.synced_before_ack = true;
        }
        declarations
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        match self.fault {
            Fault::DropsTenantFilter => {
                {
                    let mut seen = self.tenants.lock().expect("tenant list");
                    if !seen.contains(call.tenant) {
                        seen.push(call.tenant.clone());
                    }
                }
                self.inner.write(call, batch, rows).await
            }
            Fault::RepliesBeforeWriting => {
                let next = (call.tenant.clone(), batch.clone(), rows.to_vec());
                let previous = self.pending.lock().expect("pending batch").replace(next);
                if let Some((tenant, batch, rows)) = previous {
                    // Its caller already has a success reply.
                    let _ = self.inner.write(Call::new(&tenant), &batch, &rows).await;
                }
                Ok(())
            }
            Fault::LosesOneRecord => {
                let kept = rows.len().saturating_sub(1);
                self.inner.write(call, batch, &rows[..kept]).await
            }
            Fault::IgnoresWriteLimit => {
                let unlimited = Call {
                    time_limit: None,
                    ..call
                };
                self.inner.write(unlimited, batch, rows).await
            }
            Fault::DropsSpanEvents => {
                let mut rows = rows.to_vec();
                for row in &mut rows {
                    if let Data::Span(span) = &mut row.data {
                        span.span.events.clear();
                    }
                }
                self.inner.write(call, batch, &rows).await
            }
            _ => self.inner.write(call, batch, rows).await,
        }
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, Read::Range, signal, window, limit).await
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, Read::Trace(trace), signal, window, limit)
            .await
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, Read::Record(id), signal, window, limit)
            .await
    }

    async fn aggregate(
        &self,
        call: Call<'_>,
        signal: Signal,
        query: AggregateQuery<'_>,
        window: Window,
    ) -> Result<AggregateResult, StoreError> {
        let mut result = self.inner.aggregate(call, signal, query, window).await?;
        if self.fault == Fault::CountsExtra {
            match &mut result {
                AggregateResult::Count(groups) => groups.iter_mut().for_each(|g| g.1 += 1),
                AggregateResult::TimeBuckets(buckets) => buckets.iter_mut().for_each(|b| b.1 += 1),
                AggregateResult::Quantiles(_) => {}
            }
        }
        Ok(result)
    }

    async fn delete(
        &self,
        call: Call<'_>,
        signal: Signal,
        ids: &[RecordId],
    ) -> Result<(), StoreError> {
        if self.fault == Fault::IgnoresDelete {
            return Ok(());
        }
        self.inner.delete(call, signal, ids).await
    }
}
