//! An in-memory adapter, so the suite and its negative controls run offline. It
//! stores typed values as they are and proves nothing about any store. It
//! declares batch dedup, which Loki does not, to exercise that branch: a batch
//! written before is ignored, and rows within one batch are kept as sent. It can
//! also make writes visible late, and say so.

use crate::contract::{
    Adapter, Call, Capability, Declarations, Page, RecordId, Row, Signal, StoreError, StoredRow,
    TenantId, TraceId, Window,
};
use crate::promote::{promote, Field, Value};
use crate::suite::Harness;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DECLARATIONS: Declarations = Declarations {
    adapter: "memory",
    signals: &[Signal::Logs],
    visible_on_success: true,
    batch_dedup: true,
    synced_before_ack: false,
    query_time_limit: Some(Duration::from_secs(2)),
    write_time_limit: None,
    aggregates: &[],
    deletion: None,
    native_queries: &[],
};

#[derive(Default)]
pub struct Memory {
    rows: Mutex<Vec<(TenantId, Instant, StoredRow)>>,
    batches: Mutex<Vec<(TenantId, Vec<Row>)>>,
    lose_reply: Arc<AtomicBool>,
    /// How long after a write its rows stay out of queries.
    lag: Duration,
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

    pub fn harness(&self) -> MemoryHarness {
        MemoryHarness(self.lose_reply.clone())
    }

    fn read(
        &self,
        call: Call<'_>,
        signal: Signal,
        window: Window,
        limit: usize,
        matches: impl Fn(&StoredRow) -> bool,
    ) -> Result<Page, StoreError> {
        if signal != Signal::Logs {
            return Err(StoreError::Unsupported(Capability::Signal(signal)));
        }
        if window.start_ns >= window.end_ns {
            return Err(StoreError::Invalid("time window"));
        }
        let short = Duration::from_millis(1);
        if call.time_limit.is_some_and(|limit| limit <= short) {
            return Err(StoreError::TimedOut);
        }
        let mut rows: Vec<StoredRow> = self
            .rows
            .lock()
            .expect("rows")
            .iter()
            .filter(|(tenant, visible, row)| {
                tenant == call.tenant
                    && *visible <= Instant::now()
                    && (window.start_ns..window.end_ns).contains(&row.time_ns)
                    && matches(row)
            })
            .map(|(_, _, row)| row.clone())
            .collect();
        rows.sort_by(|a, b| (a.time_ns, &a.id).cmp(&(b.time_ns, &b.id)));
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
        Declarations {
            visible_on_success: self.lag.is_zero(),
            ..DECLARATIONS
        }
    }

    async fn write(&self, call: Call<'_>, rows: &[Row]) -> Result<(), StoreError> {
        if call.time_limit.is_some() {
            return Err(StoreError::Unsupported(Capability::WriteTimeLimit));
        }
        if let Some(row) = rows.iter().find(|r| r.data.signal() != Signal::Logs) {
            return Err(StoreError::Unsupported(Capability::Signal(
                row.data.signal(),
            )));
        }
        let batch = (call.tenant.clone(), rows.to_vec());
        let mut batches = self.batches.lock().expect("batches");
        if !batches.contains(&batch) {
            batches.push(batch);
            let visible = Instant::now() + self.lag;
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
        if self.lose_reply.swap(false, Ordering::SeqCst) {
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
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::controls::{Broken, Fault};
    use crate::suite::{self, Config, Verdict, CHECKS, RESTART_CHECK};

    fn config() -> Config {
        Config {
            namespace: "offline".into(),
            seed: 42,
            time_base_ns: 1_700_000_000_000_000_000,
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
    async fn every_negative_control_is_caught_for_its_reason() {
        for fault in Fault::ALL {
            let memory = Memory::default();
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

        async fn write(&self, _: Call<'_>, _: &[Row]) -> Result<(), StoreError> {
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
    }
}
