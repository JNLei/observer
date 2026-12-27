# P2 process-crash trial (Item 13)

**Status: NOT RUN.** The harness and its offline controls exist. No pinned
binary was present in the worktree where it was written, so there is no store
result. It selects no engine, closes no gate and changes no G2 evidence.

Scope: spec 27.5 (failure behaviour), TEST-011 (partial evidence only).

## What one run does

`sh scripts/bench-crash.sh` runs three rounds of four arms, one server at a time,
each round in a new store: ClickHouse logs, Loki logs, ClickHouse spans, and
VictoriaTraces spans through the flush-and-snapshot barrier adapter only.

Each round writes four 20-row batches of the TEST-062 corpus (seed 42),
alternating between two tenants that share record and trace IDs. It sends SIGKILL
right after the fourth success, restarts over the same data, and reads every
tenant's time range, every trace and every record ID. All 80 rows must come back
typed and equal, in the right tenant. Nothing is retried or written after the
kill and before the reads.

Bounds: at most 12 kills and 960 records; 10 minutes for the rounds, server
starts included (build time is extra). A round the budget does not reach makes
the run fail.

SIGTERM or SIGINT to the runner drops the round in progress, which kills and
reaps that round's store; its data directory stays. SIGKILL of the runner cannot
be handled and can leave the store running.

## Reading the report

- `recovery_passed` is the recovery result. Latency is per arm: the write call,
  which for VictoriaTraces includes its barrier, and kill to ready.
- `settings_evidence_observed` and each trial's `evidence` are separate:
  ClickHouse's table settings, both writers' `async_insert` and one insert's sync
  events; Loki's effective WAL block; VictoriaTraces' flags. Loki and
  VictoriaTraces sync events are not observed. These are read after the recovery
  reads.

A killed process keeps the operating system's cache. A pass says nothing about
power loss, kernel or disk failure, or whether a write was synced before its
reply. Four small serial batches are not a performance comparison.

## Prerequisites

macOS arm64 and these files, placed by the operator. The script fetches nothing.
The pins are those in `benchmarks/ingest/otlp/fetch_tools.py`.

| File under `benchmarks/ingest/bin/` | Verified by |
| --- | --- |
| `loki-darwin-arm64.zip` (v3.7.10; or `LOKI_ARCHIVE=<path>`) | archive SHA-256 `e991ddbd…5059` |
| `loki` | equal to the archive's `loki-darwin-arm64` member; version |
| `clickhouse` (26.12.7.8, already self-extracted) | executable SHA-256 `dc713c36…0100`; version |
| `victoria-traces` (0.13.0) | executable SHA-256 `ac8c3ee4…7e05`; version |

Run it when no other resource-heavy trial is running on the machine.

## Offline controls

`cargo test --offline --locked -p storage-bench` drives the same write, kill and
read sequence against the in-memory adapter: a sound store passes, and lost,
altered or missing rows and cross-tenant range, trace and ID reads each fail.
These prove the oracle, not any store.
