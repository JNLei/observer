//! An in-memory adapter, so the suite and its negative controls run offline. It
//! stores typed values as they are and proves nothing about any store. By
//! default it declares everything, to exercise those checks; [`Memory::minimal`]
//! declares logs only, to exercise the refusals, and either can be told to
//! declare other signals. A batch ID seen before for a tenant is ignored. It can
//! also make writes visible late.

use crate::contract::{
    Adapter, Aggregate, AggregateQuery, AggregateResult, BatchId, Call, Capability, Declarations,
    Page, RecordId, Row, Signal, StoreError, StoredRow, TenantId, TraceId, Window,
};
use crate::promote::{promote, Field, Value, LOG_FIELDS, SPAN_FIELDS};
use crate::suite::Harness;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DECLARATIONS: Declarations = Declarations {
    adapter: "memory",
    signals: &[Signal::Logs, Signal::Spans],
    visible_on_success: true,
    batch_dedup: true,
    batch_dedup_window: None,
    synced_before_ack: false,
    durability: "none",
    query_time_limit: Some(Duration::from_secs(2)),
    write_time_limit: Some(Duration::from_secs(2)),
    aggregates: &Aggregate::ALL,
    deletion: Some("removed at once"),
    native_queries: &[],
    limits: &[],
};

const TOO_SHORT: Duration = Duration::from_millis(1);

#[derive(Default)]
pub struct Memory {
    rows: Mutex<Vec<(TenantId, Instant, StoredRow)>>,
    batches: Mutex<Vec<(TenantId, BatchId)>>,
    lose_reply: Arc<AtomicBool>,
    /// How long after a write its rows stay out of queries.
    lag: Duration,
    /// The same for a write whose reply was lost, which promises nothing.
    lost_lag: Duration,
    minimal: bool,
    signals: Option<&'static [Signal]>,
}

/// "Restarting" keeps the data, as a durable store would.
pub struct MemoryHarness(Arc<AtomicBool>);

impl Memory {
    pub fn lagging(lag: Duration) -> Self {
        Memory {
            lag,
            ..Memory::default()
        }
    }

    /// Logs, query limits and nothing else.
    pub fn minimal() -> Self {
        Memory {
            minimal: true,
            ..Memory::default()
        }
    }

    pub fn harness(&self) -> MemoryHarness {
        MemoryHarness(self.lose_reply.clone())
    }

    fn holds(&self, signal: Signal) -> Result<(), StoreError> {
        if self.declarations().signals.contains(&signal) {
            Ok(())
        } else {
            Err(StoreError::Unsupported(Capability::Signal(signal)))
        }
    }

    /// The visible rows of a tenant, signal and window, identical repeats once.
    fn matching(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
    ) -> Result<Vec<StoredRow>, StoreError> {
        self.holds(signal)?;
        if window.start_ns >= window.end_ns {
            return Err(StoreError::Invalid("time window"));
        }
        if call.time_limit.is_some_and(|limit| limit <= TOO_SHORT) {
            return Err(StoreError::TimedOut);
        }
        let stored = self.rows.lock().expect("rows");
        let mut rows: Vec<StoredRow> = Vec::new();
        for (tenant, visible, row) in stored.iter() {
            if tenant == call.tenant
                && *visible <= Instant::now()
                && row.data.signal() == signal
                && (window.start_ns..window.end_ns).contains(&row.time_ns)
                && !rows.contains(row)
            {
                rows.push(row.clone());
            }
        }
        rows.sort_by(|a, b| (a.time_ns, &a.id).cmp(&(b.time_ns, &b.id)));
        Ok(rows)
    }

    fn read(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
        matches: impl Fn(&StoredRow) -> bool,
    ) -> Result<Page, StoreError> {
        let mut rows = self.matching(call, signal, window)?;
        rows.retain(matches);
        let truncated = rows.len() > limit;
        rows.truncate(limit);
        Ok(Page { rows, truncated })
    }
}

impl Harness for MemoryHarness {
    async fn restart(&mut self) -> anyhow::Result<()> {
        Ok(())
    }

    fn set_reply_loss(&mut self, on: bool) {
        self.0.store(on, Ordering::SeqCst);
    }
}

impl Adapter for Memory {
    fn declarations(&self) -> Declarations {
        let full = Declarations {
            visible_on_success: self.lag.is_zero(),
            ..DECLARATIONS
        };
        let declared = if self.minimal {
            Declarations {
                signals: &[Signal::Logs],
                write_time_limit: None,
                aggregates: &[],
                deletion: None,
                ..full
            }
        } else {
            full
        };
        Declarations {
            signals: self.signals.unwrap_or(declared.signals),
            ..declared
        }
    }

    async fn write(&self, call: Call<'_>, batch: &BatchId, rows: &[Row]) -> Result<(), StoreError> {
        for row in rows {
            self.holds(row.data.signal())?;
        }
        if rows
            .windows(2)
            .any(|w| w[0].data.signal() != w[1].data.signal())
        {
            return Err(StoreError::Invalid("a batch holds one signal"));
        }
        if let Some(limit) = call.time_limit {
            if self.declarations().write_time_limit.is_none() {
                return Err(StoreError::Unsupported(Capability::WriteTimeLimit));
            }
            if limit <= TOO_SHORT {
                return Err(StoreError::TimedOut);
            }
        }
        let lost = self.lose_reply.swap(false, Ordering::SeqCst);
        let lag = if lost { self.lost_lag } else { self.lag };
        let batch = (call.tenant.clone(), batch.clone());
        let mut batches = self.batches.lock().expect("batches");
        if !batches.contains(&batch) {
            batches.push(batch);
            let visible = Instant::now() + lag;
            let new = rows.iter().map(|row| {
                let stored = StoredRow {
                    id: row.id.clone(),
                    time_ns: row.data.time_ns(),
                    promoted: promote(&row.data),
                    data: row.data.clone(),
                };
                (call.tenant.clone(), visible, stored)
            });
            self.rows.lock().expect("rows").extend(new);
        }
        if lost {
            return Err(StoreError::Indeterminate("reply lost".into()));
        }
        Ok(())
    }

    async fn time_range(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, signal, window, limit, |_| true)
    }

    async fn trace(
        &self,
        call: Call<'_>,
        signal: Signal,
        trace: TraceId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        let hex = Value::Text(trace.0.iter().map(|b| format!("{b:02x}")).collect());
        self.read(call, signal, window, limit, |row| {
            row.promoted.values.get(&Field::TraceId) == Some(&hex)
        })
    }

    async fn record(
        &self,
        call: Call<'_>,
        signal: Signal,
        id: &RecordId,
        window: Window,
        limit: usize,
    ) -> Result<Page, StoreError> {
        self.read(call, signal, window, limit, |row| row.id == *id)
    }

    async fn aggregate(
        &self,
        call: Call<'_>,
        signal: Signal,
        query: AggregateQuery<'_>,
        window: Window,
    ) -> Result<AggregateResult, StoreError> {
        if !self.declarations().aggregates.contains(&query.kind()) {
            return Err(StoreError::Unsupported(Capability::Aggregate(query.kind())));
        }
        let fields: &[Field] = match signal {
            Signal::Logs => &LOG_FIELDS,
            Signal::Spans => &SPAN_FIELDS,
        };
        let known = |field| {
            fields
                .contains(&field)
                .then_some(())
                .ok_or(StoreError::Invalid("field"))
        };
        let rows = self.matching(call, signal, window)?;
        let value = |row: &StoredRow, field| row.promoted.values.get(&field).cloned();
        Ok(match query {
            AggregateQuery::Count { group_by } => {
                known(group_by)?;
                let mut groups = BTreeMap::new();
                for row in &rows {
                    *groups.entry(value(row, group_by)).or_insert(0) += 1;
                }
                AggregateResult::Count(groups.into_iter().collect())
            }
            AggregateQuery::TimeBuckets { width_ns } => {
                if width_ns == 0 {
                    return Err(StoreError::Invalid("bucket width"));
                }
                let mut buckets = BTreeMap::new();
                for row in &rows {
                    *buckets
                        .entry(row.time_ns - row.time_ns % width_ns)
                        .or_insert(0) += 1;
                }
                AggregateResult::TimeBuckets(buckets.into_iter().collect())
            }
            AggregateQuery::Quantiles { field, per_mille } => {
                known(field)?;
                if !field.is_int() || per_mille.iter().any(|q| !(1..=1000).contains(q)) {
                    return Err(StoreError::Invalid("quantiles"));
                }
                let mut values: Vec<u64> = rows
                    .iter()
                    .filter_map(|row| match value(row, field) {
                        Some(Value::Int(n)) => Some(n),
                        _ => None,
                    })
                    .collect();
                values.sort_unstable();
                // The first value with enough of the values at or below it.
                let at = |q: &u16| {
                    let enough = |i: &usize| (i + 1) * 1000 >= usize::from(*q) * values.len();
                    values[(0..values.len()).find(enough).unwrap_or(0)]
                };
                AggregateResult::Quantiles(
                    (!values.is_empty()).then(|| per_mille.iter().map(at).collect()),
                )
            }
        })
    }

    async fn delete(
        &self,
        call: Call<'_>,
        signal: Signal,
        ids: &[RecordId],
    ) -> Result<(), StoreError> {
        if self.declarations().deletion.is_none() {
            return Err(StoreError::Unsupported(Capability::Deletion));
        }
        self.holds(signal)?;
        self.rows.lock().expect("rows").retain(|(tenant, _, row)| {
            tenant != call.tenant || row.data.signal() != signal || !ids.contains(&row.id)
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controls::{Broken, Fault, SpansOnly};
    use crate::suite::{self, Config, Verdict, CHECKS, RESTART_CHECK};

    fn config() -> Config {
        Config {
            namespace: "offline".into(),
            seed: 42,
            time_base_ns: 1_700_000_000_000_000_000,
            settle_wait: Duration::from_secs(30),
        }
    }

    #[tokio::test]
    async fn the_reference_adapter_passes_every_check() {
        let memory = Memory::default();
        let report = suite::run(&memory, &mut memory.harness(), &config()).await;
        assert!(report.passed(), "{:#?}", report.outcomes);
        let run: Vec<_> = report.outcomes.iter().map(|o| o.check).collect();
        assert_eq!(run, [&CHECKS[..], &[RESTART_CHECK]].concat());
    }

    #[tokio::test]
    async fn an_honest_late_adapter_passes() {
        let memory = Memory::lagging(Duration::from_millis(200));
        let report = suite::run(&memory, &mut memory.harness(), &config()).await;
        assert!(report.passed(), "{:#?}", report.outcomes);
    }

    #[tokio::test]
    async fn an_adapter_declaring_less_passes_by_refusing() {
        let memory = Memory::minimal();
        let report = suite::run(&memory, &mut memory.harness(), &config()).await;
        assert!(report.passed(), "{:#?}", report.outcomes);
    }

    /// An honest adapter that answers before its rows show passes, and one that
    /// never shows them is caught for that.
    #[tokio::test]
    async fn a_late_adapter_that_drops_a_write_is_not_visible() {
        let memory = Memory::lagging(Duration::from_millis(50));
        let broken = Broken::new(&memory, Fault::RepliesBeforeWriting);
        let config = Config {
            settle_wait: Duration::from_millis(500),
            ..config()
        };
        let report = suite::run(&broken, &mut memory.harness(), &config).await;
        assert!(
            Fault::RepliesBeforeWriting.caught_in(&report),
            "{:#?}",
            report.outcomes
        );
    }

    #[tokio::test]
    async fn every_negative_control_is_caught_for_its_reason() {
        for fault in Fault::ALL {
            let memory = Memory::default();
            assert!(fault.applies(&memory.declarations()), "{fault:?}");
            let broken = Broken::new(&memory, fault);
            let report = suite::run(&broken, &mut memory.harness(), &config()).await;
            assert!(!report.passed(), "{fault:?}");
            assert!(
                fault.caught_in(&report),
                "{fault:?}: {:#?}",
                report.outcomes
            );
        }
    }

    #[tokio::test]
    async fn a_false_durability_claim_is_unverified_not_passed() {
        let memory = Memory::default();
        let broken = Broken::new(&memory, Fault::ClaimsSync);
        let report = suite::run(&broken, &mut memory.harness(), &config()).await;
        let not_passed: Vec<_> = report
            .outcomes
            .iter()
            .filter(|o| o.verdict != Verdict::Pass)
            .map(|o| (o.check, o.verdict))
            .collect();
        assert_eq!(not_passed, [("durability", Verdict::Unverified)]);
        assert!(!report.passed() && report.accepted());
    }

    /// Declarations with spans and no logs, with every capability and with
    /// none.
    fn spans_only() -> [fn() -> Memory; 2] {
        const SPANS: Option<&[Signal]> = Some(&[Signal::Spans]);
        [
            || Memory {
                signals: SPANS,
                ..Memory::default()
            },
            || Memory {
                signals: SPANS,
                ..Memory::minimal()
            },
        ]
    }

    #[tokio::test]
    async fn an_adapter_with_only_spans_passes() {
        for make in spans_only() {
            let memory = make();
            let report = suite::run(&memory, &mut memory.harness(), &config()).await;
            assert!(report.passed(), "{:#?}", report.outcomes);
        }
    }

    /// What `bench-storage.sh` does to run the core checks on ClickHouse spans.
    #[tokio::test]
    async fn an_adapter_of_both_signals_passes_seen_as_spans_only() {
        let memory = Memory::default();
        let spans = SpansOnly(&memory);
        let report = suite::run(&spans, &mut memory.harness(), &config()).await;
        assert!(report.passed(), "{:#?}", report.outcomes);
    }

    /// Moving the checks to spans must not stop any of them catching its fault.
    #[tokio::test]
    async fn every_negative_control_is_caught_on_spans_alone() {
        let [make, _] = spans_only();
        for fault in Fault::ALL {
            let memory = make();
            assert!(fault.applies(&memory.declarations()), "{fault:?}");
            let broken = Broken::new(&memory, fault);
            let report = suite::run(&broken, &mut memory.harness(), &config()).await;
            assert!(
                fault.caught_in(&report),
                "{fault:?}: {:#?}",
                report.outcomes
            );
        }
    }

    /// Visible on success says nothing about a write whose reply was lost.
    #[tokio::test]
    async fn a_lost_write_may_show_late() {
        let memory = Memory {
            lost_lag: Duration::from_millis(200),
            ..Memory::default()
        };
        let report = suite::run(&memory, &mut memory.harness(), &config()).await;
        assert!(report.passed(), "{:#?}", report.outcomes);
    }

    /// A store that is down fails checks, which must not read as catching a
    /// fault.
    #[tokio::test]
    async fn a_dead_store_catches_no_control() {
        for fault in Fault::ALL {
            let memory = Memory::default();
            let dead = Dead(&memory);
            let broken = Broken::new(&dead, fault);
            let report = suite::run(&broken, &mut memory.harness(), &config()).await;
            assert!(!fault.caught_in(&report), "{fault:?}");
            assert!(!report.accepted(), "{fault:?}");
        }
    }

    struct Dead<'a>(&'a Memory);

    fn down<T>() -> Result<T, StoreError> {
        Err(StoreError::Unavailable("connection refused".into()))
    }

    impl Adapter for Dead<'_> {
        fn declarations(&self) -> Declarations {
            self.0.declarations()
        }

        async fn write(&self, _: Call<'_>, _: &BatchId, _: &[Row]) -> Result<(), StoreError> {
            down()
        }

        async fn time_range(
            &self,
            _: Call<'_>,
            _: Signal,
            _: Window,
            _: usize,
        ) -> Result<Page, StoreError> {
            down()
        }

        async fn trace(
            &self,
            _: Call<'_>,
            _: Signal,
            _: TraceId,
            _: Window,
            _: usize,
        ) -> Result<Page, StoreError> {
            down()
        }

        async fn record(
            &self,
            _: Call<'_>,
            _: Signal,
            _: &RecordId,
            _: Window,
            _: usize,
        ) -> Result<Page, StoreError> {
            down()
        }

        async fn aggregate(
            &self,
            _: Call<'_>,
            _: Signal,
            _: AggregateQuery<'_>,
            _: Window,
        ) -> Result<AggregateResult, StoreError> {
            down()
        }

        async fn delete(&self, _: Call<'_>, _: Signal, _: &[RecordId]) -> Result<(), StoreError> {
            down()
        }
    }
}
