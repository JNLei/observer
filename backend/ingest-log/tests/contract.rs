//! Trait-level contract tests for the ingest log.
//!
//! These tests exercise only the [`IngestLog`] trait surface so a segment-file
//! (or replicated) implementation can replace the SQLite one behind the same
//! seam. The same suite runs against [`SqliteLog`] and an in-memory reference
//! implementation to prove the contract is not SQLite-coupled.

mod common;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

use sha2::{Digest, Sha256};

use observer_ingest_log::{
    test_payload, Appended, AttemptId, AttemptIntent, AttemptMode, Batch, BatchState,
    DurabilityClass, Error, ErrorKind, IngestLog, Outcome, Position, RegistryBinding, Result,
    Settled, Settlement, Stats, StoredAttempt, StoredBatch, TenantId, TenantSeq, TenantStats,
    TenantStatus, FLAG_AMBIGUOUS_ATTEMPT, FLAG_INVALID_PARTIAL, FLAG_POSSIBLY_IN_SINK,
};

// ---------------------------------------------------------------------------
// In-memory reference implementation (contract double only; not durable).
// ---------------------------------------------------------------------------

struct MemState {
    next_pos: i64,
    batches: Vec<StoredBatch>,
    checkpoints: HashMap<String, Position>,
    tenant_seq: HashMap<TenantId, TenantSeq>,
    tenant_bytes: HashMap<TenantId, u64>,
    attempts: HashMap<Position, AttemptIntent>,
    registry: Option<[u8; 16]>,
    attempt_mode: Option<AttemptMode>,
    syncs: u64,
    faulted: bool,
}

struct MemLog {
    inner: Mutex<MemState>,
}

impl Default for MemState {
    fn default() -> Self {
        Self {
            next_pos: 1,
            batches: Vec::new(),
            checkpoints: HashMap::new(),
            tenant_seq: HashMap::new(),
            tenant_bytes: HashMap::new(),
            attempts: HashMap::new(),
            registry: None,
            attempt_mode: None,
            syncs: 0,
            faulted: false,
        }
    }
}

impl MemLog {
    fn new() -> Self {
        Self {
            inner: Mutex::new(MemState::default()),
        }
    }
}

impl IngestLog for MemLog {
    fn append(&self, batch: Batch) -> Result<Appended> {
        let mut s = self.inner.lock().unwrap();
        if s.faulted {
            return Err(Error::new(ErrorKind::Faulted, "faulted"));
        }
        let pos = s.next_pos;
        s.next_pos += 1;
        let seq = s.tenant_seq.entry(batch.tenant).or_insert(0);
        *seq += 1;
        let tenant_seq = *seq;
        *s.tenant_bytes.entry(batch.tenant).or_insert(0) += batch.payload.len() as u64;
        let mut batch_id = [0u8; 16];
        batch_id[0..8].copy_from_slice(&pos.to_be_bytes());
        let sha256: [u8; 32] = Sha256::digest(&batch.payload).into();
        s.batches.push(StoredBatch {
            position: pos,
            tenant: batch.tenant,
            tenant_seq,
            batch_id,
            credential: batch.credential,
            policy_version: batch.policy_version,
            ingested_ns: 0,
            n: batch.n,
            sha256,
            state: BatchState::Pending,
            auth_hold: false,
            outcome: None,
            rejected_count: None,
            http_status: None,
            flags: 0,
            payload: batch.payload,
        });
        s.syncs += 1;
        Ok(Appended {
            position: pos,
            tenant_seq,
            batch_id,
        })
    }

    fn read(&self, from: Position, max_bytes: usize) -> Result<Vec<StoredBatch>> {
        let s = self.inner.lock().unwrap();
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for b in &s.batches {
            if b.position >= from {
                bytes += b.payload.len();
                out.push(b.clone());
                if bytes >= max_bytes {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn checkpoint(&self, consumer: &str, position: Position) -> Result<()> {
        let mut s = self.inner.lock().unwrap();
        let e = s.checkpoints.entry(consumer.to_string()).or_insert(0);
        *e = (*e).max(position);
        Ok(())
    }

    fn retire(&self, position: Position) -> Result<u64> {
        let mut s = self.inner.lock().unwrap();
        let before = s.batches.len();
        s.batches.retain(|b| {
            b.position > position
                || b.state == BatchState::Held
                || b.auth_hold
                || b.outcome.is_some()
        });
        Ok((before - s.batches.len()) as u64)
    }

    fn settle(
        &self,
        position: Position,
        batch_id: &[u8; 16],
        settlement: Settlement,
    ) -> Result<Settled> {
        let mut s = self.inner.lock().unwrap();
        let Some(idx) = s
            .batches
            .iter()
            .position(|b| b.position == position && &b.batch_id == batch_id)
        else {
            return Ok(Settled::Absent);
        };
        if s.batches[idx].outcome.is_some() {
            return Ok(Settled::AlreadySettled);
        }
        let mut flags = settlement.flags;
        if settlement.outcome == Outcome::Partial {
            if let Some(r) = settlement.rejected_count {
                if r > s.batches[idx].n {
                    flags |= FLAG_INVALID_PARTIAL;
                }
            }
        }
        let accepted = settlement.outcome == Outcome::Accepted && !s.batches[idx].auth_hold;
        {
            let b = &mut s.batches[idx];
            b.outcome = Some(settlement.outcome);
            b.rejected_count = settlement.rejected_count;
            b.http_status = settlement.http_status;
            b.flags = flags;
        }
        if accepted {
            let b = s.batches.remove(idx);
            let bytes = b.payload.len() as u64;
            let e = s.tenant_bytes.entry(b.tenant).or_insert(0);
            *e = e.saturating_sub(bytes);
            Ok(Settled::Deleted)
        } else {
            Ok(Settled::Recorded)
        }
    }

    fn mark_flags(&self, position: Position, batch_id: &[u8; 16], flags: u32) -> Result<Settled> {
        let mut s = self.inner.lock().unwrap();
        let Some(idx) = s
            .batches
            .iter()
            .position(|b| b.position == position && &b.batch_id == batch_id)
        else {
            return Ok(Settled::Absent);
        };
        if s.batches[idx].outcome.is_some() {
            return Ok(Settled::AlreadySettled);
        }
        s.batches[idx].flags |= flags;
        Ok(Settled::Recorded)
    }

    fn hold_authority(&self, tenant: TenantId, credential: u64) -> Result<u64> {
        let mut s = self.inner.lock().unwrap();
        let mut n = 0u64;
        for b in &mut s.batches {
            if b.tenant == tenant && b.credential == credential && !b.auth_hold {
                b.auth_hold = true;
                b.state = BatchState::Held;
                n += 1;
            }
        }
        Ok(n)
    }

    fn begin_attempts(&self, intents: &[AttemptIntent], max_outstanding: usize) -> Result<()> {
        let mut s = self.inner.lock().unwrap();
        if s.attempts.len() + intents.len() > max_outstanding {
            return Err(Error::new(ErrorKind::AttemptBudget, "attempt budget"));
        }
        for intent in intents {
            let Some(b) = s.batches.iter().find(|b| b.position == intent.position) else {
                return Err(Error::new(ErrorKind::Conflict, "no row"));
            };
            if b.batch_id != intent.batch_id
                || b.tenant != intent.tenant
                || b.outcome.is_some()
                || b.auth_hold
                || s.attempts.contains_key(&intent.position)
                || s.attempts.values().any(|x| x.attempt == intent.attempt)
            {
                return Err(Error::new(ErrorKind::Conflict, "intent conflict"));
            }
        }
        for intent in intents {
            s.attempts.insert(intent.position, *intent);
        }
        Ok(())
    }

    fn end_attempts(&self, attempts: &[AttemptId]) -> Result<u64> {
        let mut s = self.inner.lock().unwrap();
        let mut n = 0u64;
        for a in attempts {
            if let Some(pos) = s
                .attempts
                .iter()
                .find(|(_, v)| v.attempt == *a)
                .map(|(k, _)| *k)
            {
                s.attempts.remove(&pos);
                n += 1;
            }
        }
        Ok(n)
    }

    fn attempts(&self) -> Result<Vec<StoredAttempt>> {
        let s = self.inner.lock().unwrap();
        let mut out: Vec<StoredAttempt> = s
            .attempts
            .values()
            .map(|i| StoredAttempt {
                attempt: i.attempt,
                position: i.position,
                batch_id: i.batch_id,
                tenant: i.tenant,
                started_ns: 0,
            })
            .collect();
        out.sort_by_key(|a| a.position);
        Ok(out)
    }

    fn bind_attempt_registry(&self, id: [u8; 16]) -> Result<RegistryBinding> {
        let mut s = self.inner.lock().unwrap();
        match s.registry {
            None => {
                s.registry = Some(id);
                Ok(RegistryBinding::Bound)
            }
            Some(existing) if existing == id => Ok(RegistryBinding::Matches),
            Some(_) => Ok(RegistryBinding::Mismatch),
        }
    }

    fn attempt_mode(&self) -> Result<Option<AttemptMode>> {
        Ok(self.inner.lock().unwrap().attempt_mode)
    }

    fn set_attempt_mode(&self, mode: Option<AttemptMode>) -> Result<()> {
        self.inner.lock().unwrap().attempt_mode = mode;
        Ok(())
    }

    fn attempt_registry(&self) -> Result<Option<[u8; 16]>> {
        Ok(self.inner.lock().unwrap().registry)
    }

    fn read_open(
        &self,
        tenant: TenantId,
        after_seq: TenantSeq,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Vec<StoredBatch>> {
        let s = self.inner.lock().unwrap();
        let mut out = Vec::new();
        let mut bytes = 0usize;
        for b in &s.batches {
            if b.tenant == tenant && b.tenant_seq > after_seq && b.outcome.is_none() && !b.auth_hold
            {
                if out.len() >= limit {
                    break;
                }
                bytes += b.payload.len();
                out.push(b.clone());
                if bytes >= max_bytes {
                    break;
                }
            }
        }
        Ok(out)
    }

    fn open_tenants(&self) -> Result<Vec<TenantId>> {
        let s = self.inner.lock().unwrap();
        let mut tenants: Vec<TenantId> = s
            .batches
            .iter()
            .filter(|b| b.outcome.is_none() && !b.auth_hold)
            .map(|b| b.tenant)
            .collect();
        tenants.sort_unstable();
        tenants.dedup();
        Ok(tenants)
    }

    fn stats(&self) -> Stats {
        let s = self.inner.lock().unwrap();
        let committed = s.batches.iter().map(|b| b.position).max().unwrap_or(0);
        let oldest = s.batches.iter().map(|b| b.position).min().unwrap_or(0);
        let bytes = s.batches.iter().map(|b| b.payload.len() as u64).sum();
        Stats {
            committed,
            oldest_retained: oldest,
            bytes,
            batches: s.batches.len() as u64,
            syncs: s.syncs,
            faulted: s.faulted,
            wal_bytes: 0,
        }
    }

    fn tenant_stats(&self, tenant: TenantId) -> Result<TenantStats> {
        let s = self.inner.lock().unwrap();
        Ok(TenantStats {
            tenant_seq: s.tenant_seq.get(&tenant).copied().unwrap_or(0),
            bytes: s.tenant_bytes.get(&tenant).copied().unwrap_or(0),
            batches: s.batches.iter().filter(|b| b.tenant == tenant).count() as u64,
            // Contract double only: the `retired` counter is not modeled here
            // (no test asserts it on the memory double).
            retired: 0,
        })
    }

    fn tenant_status(&self, tenant: TenantId, now_ns: i64) -> Result<TenantStatus> {
        let s = self.inner.lock().unwrap();
        let committed = s.tenant_seq.get(&tenant).copied().unwrap_or(0);
        let rows: Vec<&StoredBatch> = s.batches.iter().filter(|b| b.tenant == tenant).collect();
        let min_open = rows
            .iter()
            .filter(|b| b.outcome.is_none() && !b.auth_hold)
            .map(|b| b.tenant_seq)
            .min();
        let indexed = min_open.map_or(committed, |m| m - 1);
        let age_s = |ns: i64| (now_ns.saturating_sub(ns).max(0) / 1_000_000_000) as u64;

        let mut st = TenantStatus {
            committed,
            indexed,
            faulted: s.faulted,
            attempts_outstanding: s.attempts.values().filter(|a| a.tenant == tenant).count() as u64,
            attempt_mode: s.attempt_mode,
            ..Default::default()
        };
        let mut oldest_held_ns: Option<i64> = None;
        let mut oldest_unindexed_ns: Option<i64> = None;
        for b in &rows {
            match b.outcome {
                Some(Outcome::Partial) => st.partial += 1,
                Some(Outcome::Rejected) => st.rejected += 1,
                Some(Outcome::Corrupt) => st.corrupt += 1,
                Some(Outcome::RetryExhausted) => st.retry_exhausted += 1,
                Some(Outcome::LegacyUnresolved) => st.legacy += 1,
                Some(Outcome::Accepted) | None => {}
            }
            if b.outcome.is_some() && b.outcome != Some(Outcome::Accepted) {
                st.quarantined += 1;
                if b.tenant_seq <= indexed {
                    st.complete = false;
                }
            }
            if b.auth_hold {
                st.held += 1;
                st.held_bytes += b.payload.len() as u64;
                oldest_held_ns =
                    Some(oldest_held_ns.map_or(b.ingested_ns, |m| m.min(b.ingested_ns)));
                if b.outcome.is_some() && b.outcome != Some(Outcome::LegacyUnresolved) {
                    st.held_known_outcome += 1;
                }
                if b.flags & FLAG_POSSIBLY_IN_SINK != 0 {
                    st.held_possibly_in_sink += 1;
                }
                if (b.outcome.is_none() || b.outcome == Some(Outcome::LegacyUnresolved))
                    && b.flags & FLAG_POSSIBLY_IN_SINK == 0
                {
                    st.held_attempt_unknown += 1;
                }
                if b.tenant_seq <= indexed {
                    st.complete = false;
                }
            }
            if b.flags & FLAG_POSSIBLY_IN_SINK != 0 {
                st.possibly_in_sink += 1;
            }
            if b.flags & FLAG_AMBIGUOUS_ATTEMPT != 0 {
                st.ambiguous += 1;
            }
            if b.outcome.is_none() && !b.auth_hold {
                st.backlog_bytes += b.payload.len() as u64;
                oldest_unindexed_ns =
                    Some(oldest_unindexed_ns.map_or(b.ingested_ns, |m| m.min(b.ingested_ns)));
            }
        }
        st.oldest_held_age_s = oldest_held_ns.map(age_s);
        st.oldest_unindexed_age_s = oldest_unindexed_ns.map(age_s);
        // The double does not model hold timestamps: treat holds as of known
        // time (contract tests do not assert this field).
        st.held_since_unknown = false;
        Ok(st)
    }

    fn durability_class(&self) -> DurabilityClass {
        DurabilityClass::LocalSync
    }
}

// ---------------------------------------------------------------------------
// Generic contract checks.
// ---------------------------------------------------------------------------

fn roundtrip(log: &dyn IngestLog) {
    let payloads: Vec<Vec<u8>> = (0..8).map(|i| test_payload(11, i)).collect();
    let mut appended = Vec::new();
    for (i, p) in payloads.iter().enumerate() {
        appended.push(
            log.append(common::batch((i % 2) as u64, p.clone()))
                .unwrap(),
        );
    }
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), payloads.len());
    for (i, b) in got.iter().enumerate() {
        assert_eq!(b.payload, payloads[i], "payload {i} not byte-exact");
        assert_eq!(b.position, appended[i].position);
        assert_eq!(b.tenant_seq, appended[i].tenant_seq);
        assert_eq!(b.batch_id, appended[i].batch_id, "stable batch id {i}");
        assert_eq!(b.n, 1);
        assert_eq!(
            b.sha256.to_vec(),
            Sha256::digest(&payloads[i]).to_vec(),
            "sha256 {i}"
        );
        assert_ne!(b.batch_id, [0u8; 16], "batch_id must not be all-zero");
    }
}

fn positions_monotonic(log: &dyn IngestLog) {
    let mut last = 0i64;
    for i in 0..20 {
        let a = log.append(common::batch(0, test_payload(1, i))).unwrap();
        assert!(a.position > last, "position went backwards");
        assert_eq!(a.tenant_seq, (i + 1) as i64, "gap-free tenant seq");
        last = a.position;
    }
}

fn tenant_sequence_gap_free(log: &dyn IngestLog) {
    let mut next = [1i64, 1i64];
    for i in 0..20 {
        let t = i % 2;
        let a = log.append(common::batch(t, test_payload(2, i))).unwrap();
        assert_eq!(a.tenant_seq, next[t as usize], "tenant {t} not gap-free");
        next[t as usize] += 1;
    }
    for t in 0..2u64 {
        let ts = log.tenant_stats(t).unwrap();
        assert_eq!(ts.tenant_seq, 10, "tenant {t} last seq");
        assert_eq!(ts.batches, 10, "tenant {t} batch count");
    }
}

fn checkpoint_and_retire(log: &dyn IngestLog) {
    for i in 0..5 {
        log.append(common::batch(0, test_payload(3, i))).unwrap();
    }
    log.checkpoint("consumer-a", 3).unwrap();
    log.checkpoint("consumer-a", 2).unwrap();
    log.checkpoint("consumer-a", 4).unwrap();
    log.checkpoint("consumer-b", 5).unwrap();

    let n = log.retire(2).unwrap();
    assert_eq!(n, 2);
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got.len(), 3, "retire left wrong set");
    assert_eq!(got[0].position, 3);

    // Positions never repeat after retire.
    let a = log.append(common::batch(0, test_payload(3, 100))).unwrap();
    assert!(
        a.position > 5,
        "position reused after retire: {}",
        a.position
    );
}

fn stats_and_class(log: &dyn IngestLog) {
    assert_eq!(log.durability_class(), DurabilityClass::LocalSync);
    for i in 0..5 {
        log.append(common::batch(0, test_payload(4, i))).unwrap();
    }
    let s = log.stats();
    assert_eq!(s.committed, 5);
    assert_eq!(s.batches, 5);
    assert_eq!(s.oldest_retained, 1);
    let expect: u64 = (0..5).map(|i| test_payload(4, i).len() as u64).sum();
    assert_eq!(s.bytes, expect);
    assert_eq!(s.syncs, 5, "one commit per append in this sequential test");
}

/// S4b scoped idempotence (B5): `mark_flags` ORs onto the single unsettled row
/// keyed by `(position, batch_id)`, never changes a settled row, and marks a
/// held-but-unsettled row too (the authority-hold value is irrelevant).
fn mark_flags_scoped(log: &dyn IngestLog) {
    let a = log.append(common::batch(1, vec![7u8; 8])).unwrap();
    let wrong = [0xAAu8; 16];
    // Wrong identity: Absent, nothing written.
    assert_eq!(
        log.mark_flags(a.position, &wrong, FLAG_AMBIGUOUS_ATTEMPT)
            .unwrap(),
        Settled::Absent
    );
    // Unsettled row: Recorded, flags OR'd (idempotent across calls).
    assert_eq!(
        log.mark_flags(a.position, &a.batch_id, FLAG_AMBIGUOUS_ATTEMPT)
            .unwrap(),
        Settled::Recorded
    );
    assert_eq!(
        log.mark_flags(a.position, &a.batch_id, FLAG_POSSIBLY_IN_SINK)
            .unwrap(),
        Settled::Recorded
    );
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(got[0].flags, FLAG_AMBIGUOUS_ATTEMPT | FLAG_POSSIBLY_IN_SINK);

    // A settled row is never changed by mark_flags.
    log.settle(
        a.position,
        &a.batch_id,
        Settlement::retry_exhausted(None, FLAG_POSSIBLY_IN_SINK),
    )
    .unwrap();
    assert_eq!(
        log.mark_flags(a.position, &a.batch_id, FLAG_INVALID_PARTIAL)
            .unwrap(),
        Settled::AlreadySettled
    );
    let got = log.read(0, usize::MAX).unwrap();
    assert_eq!(
        got[0].flags & FLAG_INVALID_PARTIAL,
        0,
        "mark never rewrites a settled row"
    );

    // A held-but-unsettled row is still marked (auth_hold is irrelevant).
    let b = log.append(common::batch(1, vec![8u8; 8])).unwrap();
    log.hold_authority(1, 1).unwrap();
    assert_eq!(
        log.mark_flags(b.position, &b.batch_id, FLAG_AMBIGUOUS_ATTEMPT)
            .unwrap(),
        Settled::Recorded
    );
    let got = log.read(0, usize::MAX).unwrap();
    assert!(got
        .iter()
        .any(|x| { x.position == b.position && x.auth_hold && x.flags == FLAG_AMBIGUOUS_ATTEMPT }));
}

fn run_contract(make: &dyn Fn() -> Box<dyn IngestLog>) {
    roundtrip(&*make());
    positions_monotonic(&*make());
    tenant_sequence_gap_free(&*make());
    checkpoint_and_retire(&*make());
    stats_and_class(&*make());
    mark_flags_scoped(&*make());
}

// ---------------------------------------------------------------------------
// Suite drivers.
// ---------------------------------------------------------------------------

#[test]
fn contract_suite_sqlite() {
    let dir = common::temp_dir("contract-sqlite");
    let n = AtomicU64::new(0);
    let cleanup = dir.clone();
    run_contract(&|| {
        let i = n.fetch_add(1, Ordering::SeqCst);
        Box::new(common::open(&dir, &format!("c{i}"))) as Box<dyn IngestLog>
    });
    common::cleanup(&cleanup);
}

#[test]
fn contract_suite_memory() {
    run_contract(&|| Box::new(MemLog::new()) as Box<dyn IngestLog>);
}
