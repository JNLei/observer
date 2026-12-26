//! Negative controls: adapters broken on purpose. The suite must withhold a pass
//! from each one, at the check written for that fault and for that reason.

use crate::contract::{
    Adapter, Aggregate, Call, Declarations, Page, RecordId, Row, Signal, StoreError, TenantId,
    TraceId, Window,
};
use crate::promote::{Field, Value};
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
}

impl Fault {
    pub const ALL: [Fault; 8] = [
        Fault::DropsTenantFilter,
        Fault::RepliesBeforeWriting,
        Fault::LosesOneRecord,
        Fault::ClaimsSync,
        Fault::CutsTraces,
        Fault::HidesRecordTruncation,
        Fault::TraceIgnoresWindow,
        Fault::RecordIgnoresWindow,
    ];

    /// The check that exists to catch this fault.
    pub fn caught_by(self) -> &'static str {
        match self {
            Fault::DropsTenantFilter => "tenant_isolation",
            Fault::RepliesBeforeWriting => "visibility",
            Fault::LosesOneRecord => "round_trip",
            Fault::ClaimsSync => "durability",
            Fault::CutsTraces | Fault::TraceIgnoresWindow => "trace_lookup",
            Fault::HidesRecordTruncation | Fault::RecordIgnoresWindow => "record_lookup",
        }
    }

    /// What that check must see. Failing it any other way, as with a store that
    /// is down, is not catching the fault.
    pub fn cause(self) -> Cause {
        match self {
            Fault::DropsTenantFilter | Fault::TraceIgnoresWindow | Fault::RecordIgnoresWindow => {
                Cause::ExtraRows
            }
            Fault::LosesOneRecord | Fault::CutsTraces => Cause::MissingRows,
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
    pending: Mutex<Option<(TenantId, Vec<Row>)>>,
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
            _ => {}
        }
        Ok(page)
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

    async fn write(&self, call: Call<'_>, rows: &[Row]) -> Result<(), StoreError> {
        match self.fault {
            Fault::DropsTenantFilter => {
                {
                    let mut seen = self.tenants.lock().expect("tenant list");
                    if !seen.contains(call.tenant) {
                        seen.push(call.tenant.clone());
                    }
                }
                self.inner.write(call, rows).await
            }
            Fault::RepliesBeforeWriting => {
                let next = (call.tenant.clone(), rows.to_vec());
                let previous = self.pending.lock().expect("pending batch").replace(next);
                if let Some((tenant, rows)) = previous {
                    // Its caller already has a success reply.
                    let _ = self.inner.write(Call::new(&tenant), &rows).await;
                }
                Ok(())
            }
            Fault::LosesOneRecord => {
                let kept = rows.len().saturating_sub(1);
                self.inner.write(call, &rows[..kept]).await
            }
            Fault::ClaimsSync
            | Fault::CutsTraces
            | Fault::HidesRecordTruncation
            | Fault::TraceIgnoresWindow
            | Fault::RecordIgnoresWindow => self.inner.write(call, rows).await,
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
        aggregate: Aggregate,
        group_by: Field,
        window: Window,
    ) -> Result<Vec<(Option<Value>, u64)>, StoreError> {
        self.inner
            .aggregate(call, signal, aggregate, group_by, window)
            .await
    }

    async fn delete(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
    ) -> Result<(), StoreError> {
        self.inner.delete(call, signal, id).await
    }
}
