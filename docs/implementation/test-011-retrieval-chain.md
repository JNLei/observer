# TEST-011 preparation: time range, trace, record

**Status: offline tests only. No live store has been run. This is a surrogate,
and TEST-011 stays qualified and not met.** The spec's TEST-011 is backend
substitution without modifying the agent orchestration core; no such core is
exercised. No engine is selected.

## What it does

[`trace_record.rs`](../../benchmarks/storage/src/trace_record.rs) uses only the
benchmark adapter contract. For each signal an adapter declares, it writes seeded
corpus rows for two tenants whose record and trace IDs collide, then:

1. reads a bounded time range;
2. looks up one trace seen in that reply;
3. looks up one record seen in that trace.

The seed picks the trace and the record. Each reply is compared, typed, with what
was written, and must not be truncated. A time base too large for the fixture's
times is refused before any store starts.

A log's trace holds one row, because the corpus gives each log its own trace ID,
so the log trace-to-record step narrows nothing; a span's trace holds eight. The
window here holds every row written. Exclusion of rows outside a window is shown
by the original suite's `time_range` check, not by this fixture. The report lists IDs, times and a digest
of each whole record, with a digest of the input, so reports from runs with the
same seed and time base can be compared. Time limits, response caps and native
queries stay inside each adapter.

Cross-tenant denial here means tenant scoping in the adapter: the caller gets an
empty page for a trace and a record only the other tenant holds, after that
tenant has read them, and a tenant with no rows gets an empty page at each step.
It is not authentication or authorization (TEST-006).

## Evidence

```sh
cargo test --offline --locked -p storage-bench --lib trace_record::
```

This runs on the in-memory adapter declared as logs and spans, logs only, spans
only, and late to show writes. They are stand-ins for the adapter choices and
say nothing about any store. A control that drops the tenant filter fails.

## Live modes: NOT RUN

```sh
./scripts/bench-storage.sh --retrieval
```

It uses only pinned binaries already in `benchmarks/ingest/bin/` and downloads
nothing. A store without its pin is reported NOT RUN and the script exits
nonzero.

| Adapter | Signals | Live chain |
| --- | --- | --- |
| Loki | logs | NOT RUN |
| ClickHouse | logs, spans | NOT RUN |
| VictoriaTraces (with its trial-only barrier) | spans | NOT RUN |

No script compares the reports; compare `chains` by signal by hand.

## Gaps

- **Sync: UNVERIFIED.** Both required sync assertions remain unverified. The
  pinned ClickHouse tracing source could not establish that a sync is attributed
  to a request, without loss, before its HTTP success. No sync tracing harness is
  implemented, and no durability requirement is waived. The limit rests on the
  pinned
  [ClickHouse source](https://github.com/ClickHouse/ClickHouse/blob/v26.12.7.8-stable/src/Storages/MergeTree/MergeTreeSink.cpp#L133-L140)
  and, since that pin is macOS only, on the scope of Apple's
  [file system calls guidance](https://developer.apple.com/library/archive/documentation/Performance/Conceptual/FileSystem/Articles/FileSystemCalls.html).
- No restart, replay, retry, late data, concurrency, load or performance.
- No metrics adapter.
- Rows are few and fit every limit; the suite covers truncation.
