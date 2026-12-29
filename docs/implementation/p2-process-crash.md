# P2 process-crash trial (Item 13)

**Status: run once on 2026-12-27; all 12 rounds recovered.** This is
process-crash evidence for four small workloads. It selects no engine, closes no
gate, leaves TEST-011 qualified and does not edit the
[G2 evidence pack](p2-g2-evidence.md).

Scope: spec 27.5 (failure behaviour), TEST-011 (partial evidence only); REQ-026
and REQ-041 context; ADR-020 stays PROPOSED.

## Decision brief

**Observed.** After SIGKILL of the store process right after the last
acknowledgement, every acknowledged row was returned, typed and equal, in the
right tenant, before any retry: 12 kills, 960 of 960 rows.

**Not shown.** Power loss, kernel or disk failure; sync before the reply; a kill
during a write, merge, flush or compaction; concurrency, volume or backlog;
tenant authorization in the store (only the adapters' reads were checked, and
VictoriaTraces authenticates nobody); any performance ranking.

**Decision.** None is asked for here. The G2 choices and follow-ups in the
evidence pack stand. In particular F4 (a durability bar before selection) is not
met by this run: a killed process keeps the operating system's cache.

The follow-on [durability and license decision brief](p2-durability-license.md)
puts the open choices to the owner.

## Result of the run

| Arm | Rounds recovered | Kills | Rows acknowledged / verified | Trace / ID reads | Write call ms, min / median / max | Kill to ready ms, median |
| --- | --- | --- | --- | --- | --- | --- |
| ClickHouse logs | 3 of 3 | 3 | 240 / 240 | 240 / 240 | 1.9 / 2.3 / 6.3 | 116 |
| Loki logs | 3 of 3 | 3 | 240 / 240 | 240 / 240 | 3.0 / 5.0 / 12.9 | 10353 |
| ClickHouse spans | 3 of 3 | 3 | 240 / 240 | 30 / 240 | 1.9 / 2.1 / 3.5 | 115 |
| VictoriaTraces spans, barrier | 3 of 3 | 3 | 240 / 240 | 30 / 240 | 140 / 181 / 229 | 58 |

A kill is counted when the harness sent SIGKILL to the store child and reaped
it. The child's exit status is not recorded, so the count does not show that the
signal is what ended the process.

Each latency figure has 12 write samples (3 for kill to ready). The arms differ
in what a write does, so the figures are not a comparison.

- **Isolation.** The two tenants share record and trace IDs. All 24 range reads,
  540 trace reads and 960 ID reads returned exactly that tenant's rows. Range
  reads returned 80 raw rows per round, so no repeats were collapsed. This rests
  on the harness's checks: `report.json` holds counts, not the returned rows, and
  each passing round's store data and logs were deleted.
- **ClickHouse, per writer.** In each of the six ClickHouse rounds, for both the
  logs and the spans writer: the table had `fsync_after_insert`,
  `fsync_part_directory`, `min_rows_to_fsync_after_merge` and
  `min_compressed_bytes_to_fsync_after_merge` set to 1; the writer's effective
  `async_insert` was false (server default 1); one probe insert recorded 11 file
  and 3 directory syncs. The probe is a separate insert made after the recovery
  reads, not one of the trial's writes, and sync events do not show durability on
  media.
- **Loki WAL**, effective: `enabled: true`, `checkpoint_duration: 5m0s`,
  `flush_on_shutdown: false`, `replay_memory_ceiling: 128MB`,
  `disk_full_threshold: 0.9`. No sync setting or sync event was observed.
- **VictoriaTraces.** The evidence is a filtered view of `/flags`: the harness
  keeps only lines naming retention, flush, inmemory, fsync or storage. What it
  kept is `-retentionPeriod="7d"` and `-storageDataPath`. The harness also passes
  `-search.maxQueryDuration` and `GOMAXPROCS=2`
  ([server](../../benchmarks/storage/src/victoriatraces_server.rs)). Every write
  was followed by the trial-only barrier (flush, a snapshot of each written day,
  snapshot removal, read-back), which its write latency includes. The result says
  nothing about a plain insert. Sync events were not observed.
- **Duration and limits.** Rounds took 68.7 s of the 600 s budget; the whole
  script took 98 s including a 26 s release build. 12 of at most 12 kills, 960
  of at most 960 records. No round failed, timed out or was rerun.
- **Environment.** Mac mini (Mac16,10, Apple M4), macOS (Darwin 24.6.0 arm64),
  10 CPUs, 16 GiB. The console records load averages of 1.86 before and 2.47
  after. The host was not isolated. Operator's observations, not recorded in the
  artifacts: the IDE was running, the coordinator reported M3 heavy tests
  inactive, and a process listing before the run showed no other store, cargo or
  rustc process.

## Artifacts

In [p2-process-crash/](p2-process-crash/):
[report.json](p2-process-crash/report.json) is byte for byte as written;
[provenance.txt](p2-process-crash/provenance.txt) and
[console.log](p2-process-crash/console.log) have the checkout's path replaced by
`<repo>` and are otherwise unchanged. The run was made at commit
`d13766a9e2c7a2afe638de735138ddc0c52f3cc7` with a clean tree. To reproduce,
check out that commit, place the prerequisites below and run
`sh scripts/bench-crash.sh`; timings will differ.

## Prior research context

Relayed by the project's earlier research for this design. The sources were not
fetched again or checked in this run. These are identifiers and statements in
tagged sources, **not a license review**; deployment and edition questions remain
open.

| Store | License identifier at the tag | Durability statement |
| --- | --- | --- |
| ClickHouse v26.12.7.8-stable | [Apache-2.0](https://raw.githubusercontent.com/ClickHouse/ClickHouse/v26.12.7.8-stable/LICENSE) | [MergeTree settings](https://raw.githubusercontent.com/ClickHouse/ClickHouse/v26.12.7.8-stable/src/Storages/MergeTree/MergeTreeSettings.cpp): `fsync_after_insert = 1` for durability at acknowledgement; off by default |
| Loki v3.7.10 | [AGPL v3](https://raw.githubusercontent.com/grafana/loki/v3.7.10/LICENSE); "only" or "or later" unresolved | [WAL](https://raw.githubusercontent.com/grafana/loki/v3.7.10/docs/sources/operations/storage/wal.md): recovery from a process crash with the WAL enabled on retained storage, replayed before ready |
| VictoriaTraces v0.13.0 | [Apache-2.0](https://raw.githubusercontent.com/VictoriaMetrics/VictoriaTraces/v0.13.0/LICENSE) | No upstream persistence-at-acknowledgement contract verified; earlier probes lost acknowledged IDs; the snapshot barrier is for the trial only |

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
reaps that round's store; its data directory stays. No other signal is handled:
SIGHUP (such as from a closing terminal) or SIGKILL ends the runner without this
cleanup and can leave the store running.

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
