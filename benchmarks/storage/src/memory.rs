//! An in-memory adapter, so the suite and its negative controls run offline. It
//! stores typed values as they are and proves nothing about any store. It
//! declares batch dedup, which Loki does not, to exercise that branch.

use crate::contract::{
    Adapter, Call, Capability, Declarations, Page, RecordId, Row, Signal, StoreError, StoredRow,
    TenantId, TraceId, Window,
};
use crate::promote::{promote, Field, Value};
use crate::suite::Harness;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
    rows: Mutex<Vec<(TenantId, StoredRow)>>,
    lose_reply: Arc<AtomicBool>,
}

/// "Restarting" keeps the data, as a durable store would.
pub struct MemoryHarness(Arc<AtomicBool>);

impl Memory {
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
            .filter(|(tenant, row)| {
                tenant == call.tenant
                    && (window.start_ns..window.end_ns).contains(&row.time_ns)
                    && matches(row)
            })
            .map(|(_, row)| row.clone())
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
        DECLARATIONS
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
        let mut stored = self.rows.lock().expect("rows");
        for row in rows {
            let new = (
                call.tenant.clone(),
                StoredRow {
                    id: row.id.clone(),
                    time_ns: row.data.time_ns(),
                    promoted: promote(&row.data),
                    data: row.data.clone(),
                },
            );
            if !stored.contains(&new) {
                stored.push(new);
            }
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
    use crate::suite::{self, Config, CHECKS, RESTART_CHECK};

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
        assert!(report.failed().is_empty(), "{:#?}", report.outcomes);
        let run: Vec<_> = report.outcomes.iter().map(|o| o.check).collect();
        assert_eq!(run, [&CHECKS[..], &[RESTART_CHECK]].concat());
    }

    #[tokio::test]
    async fn every_negative_control_fails_its_check() {
        for fault in Fault::ALL {
            let memory = Memory::default();
            let broken = Broken::new(&memory, fault);
            let report = suite::run(&broken, &mut memory.harness(), &config()).await;
            assert!(
                report.failed().contains(&fault.caught_by()),
                "{fault:?}: {:#?}",
                report.outcomes
            );
        }
    }
}
