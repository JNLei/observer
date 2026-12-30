# P2 slice 8: G2 evidence pack

Date: 2026-12-26. **G2 is open. No engine is selected, ranked or recommended.**
This pack summarizes published P2 evidence for the owner. It adds no new
research, runs or measurements. The draft decision record is
[ADR-025](../adr/ADR-025-g2-engine-decision.md) (PROPOSED);
[ADR-020](../adr/ADR-020-storage-candidate-gate.md) stays PROPOSED.

**Update 2026-12-30:** the owner approved splitting the gate (Item 19, approval
event e1806; [ADR-025](../adr/ADR-025-g2-engine-decision.md)). G2 now covers logs
and spans (P2); G2-M is the metrics engine decision at P4 entry. No evidence
below changed.

Scope: REQ-026, REQ-041; ADR-007, ADR-013, ADR-A8 (engine deferred), ADR-019,
ADR-020, ADR-022; spec [§28 and §30–31](../architecture/AI_Native_Observability_Architecture_Spec_v0.6.md#28-typed-signals-and-storage-roles--target-engine-deferred);
[roadmap](roadmap.md#v06-revision--phases-requirements-and-tests);
[issue #18](https://github.com/JNLei/observer/issues/18).

## Sources

| Ref | Report | Merged in |
| --- | --- | --- |
| [S] | Adapter [contract](../../benchmarks/storage/src/contract.rs), [shared suite](../../benchmarks/storage/src/suite.rs); slices 1–3 | [#46](https://github.com/JNLei/observer/pull/46), [#47](https://github.com/JNLei/observer/pull/47), [#48](https://github.com/JNLei/observer/pull/48) |
| [T] | [TEST-064 ClickHouse layouts](test-064-clickhouse-layouts.md), [raw results](test-064/) | [#49](https://github.com/JNLei/observer/pull/49) |
| [R] | [Real-store recovery](p2-real-store-recovery.md), including the shared-suite table | [#50](https://github.com/JNLei/observer/pull/50) |
| [P] | [Unscored OpenObserve peer run](p2-openobserve-peer.md), [raw reports](peer-openobserve/) | [#51](https://github.com/JNLei/observer/pull/51) |

The shared-suite JSON and the recovery JSON are in an ignored local folder.
The published record of them is [R].

## Versions and licenses

| Store | Pinned version | License as recorded here | How it was obtained |
| --- | --- | --- | --- |
| ClickHouse | [v26.12.7.8-stable](https://github.com/ClickHouse/ClickHouse/releases/tag/v26.12.7.8-stable) (`9c9f736`) | Apache 2.0 ([R], [#18](https://github.com/JNLei/observer/issues/18)) | release binary, checksum checked |
| Loki | [3.7.10](https://github.com/grafana/loki/releases/tag/v3.7.10) | **not recorded** | release archive, checksum checked |
| VictoriaTraces | [0.13.0](https://github.com/VictoriaMetrics/VictoriaTraces/releases/tag/v0.13.0) | **not recorded** | release archive, checksum checked |
| OpenObserve OSS (peer only) | [v1.3.0](https://github.com/openobserve/openobserve/releases/tag/v1.3.0) (`ca08098`) | AGPL-3.0 ([P]) | workflow artifact, expires 2027-03-23 |

Pins and digests: [fetch_tools.py](../../benchmarks/ingest/otlp/fetch_tools.py).
All runs were on macOS arm64 (Apple M4, 16 GB). Linux was not tested.

G2 includes a license review, and **none has been done**. This table records
facts found in the repository and draws no legal conclusion. The project's own
license is also deferred (ADR-015).

## Logs

| | ClickHouse (adapter) | Loki (adapter) | OpenObserve (peer only) |
| --- | --- | --- | --- |
| Shared suite [R] | 17 pass, durability **unverified**; 12/12 controls caught | 18 pass; 9/9 applicable controls caught | no adapter; suite not run |
| Visible on success | declared, checked | declared, checked | searchable in sampled polls [P] |
| Replayed batch | stored again, collapsed on read | logical records unchanged; batch dedup **not declared**, no claim on stored copies | not tested |
| Server time limit, query / write | 2 s / 10 s | 2 s / none | not tested |
| Aggregates | count, time buckets, quantiles | none (refused) | not tested |
| Deletion | lightweight delete; bytes remain until merges | none (refused) | not tested |
| Durability | sync configured, unproven on macOS | no sync before reply configured | peer's sync arm: source reading, not traced |
| Process-kill recovery [R] | passed | passed | not run |

A "pass" for a capability an adapter does not declare means it refused the call
correctly. It does not mean the capability exists.

Risks and limits:

- **ClickHouse:** store batch dedup is off because a kill lost acknowledged
  rows with insert tokens (#47). Anything computed inside the store, such as a
  rollup, would count replays twice. One server process serves both signals, so
  memory, merges and disk are shared although databases, pools and users are
  separate. Tenant separation is the adapter's; a reader user can read every
  tenant of its signal. Collapsing replays on read adds query cost (see
  TEST-064 below).
- **Loki scope:** logs only. Unpromoted attributes cannot be searched in this
  layout; a line over 256 KiB (about 190 KB of record) is refused while the
  rest of its batch is stored; a page over about 16 MiB fails
  ([adapter](../../benchmarks/storage/src/loki.rs)). Flushed-chunk queries were
  untested in slice 1 (#46). Entries older than the trial's 48 h limit are
  refused ([config](../../benchmarks/storage/loki.yaml)).
- **Unknown for both:** power loss, node loss, replication, sustained load,
  retention, Linux.

## Spans

| | ClickHouse (adapter) | VictoriaTraces (adapter) | OpenObserve (peer only) |
| --- | --- | --- | --- |
| Shared suite [R] | 17 pass, durability **unverified** | 18 pass, **only with the trial barrier**; 10/10 controls caught | no adapter |
| Visible on success | declared, checked | with the barrier; not with a plain insert | searchable in sampled polls [P] |
| Replayed batch | stored again, collapsed on read | stored again, collapsed on read | not tested |
| Server time limit, query / write | 2 s / 10 s | 2 s / none | not tested |
| Aggregates / deletion | yes / lightweight delete | none / none (refused) | not tested |
| Process-kill recovery [R] | passed | passed with the barrier | not run |

Risks and limits:

- **VictoriaTraces barrier:** a plain 200 reply did not survive a kill (74,457
  of 74,457 acknowledged spans missing over 30 kills, 12 writers). The adapter
  forces a flush and takes per-day snapshots through administration endpoints.
  A one-span write had a 427 ms median against 0.1 ms plain (#48). **This is not
  viable for real ingestion, and no viable durable write path has been shown.**
  No fsync guarantee is claimed. The server authenticates nobody.
- **VictoriaTraces scope:** spans without a valid trace ID or start time are
  refused; the store can reply 200 to rows it drops, which the read-back turns
  into a refusal.
- **ClickHouse:** as for logs.

## Cross-day (partial) writes

A batch is not atomic under ClickHouse daily partitions. Killed midnight-crossing
inserts left only one day stored in 7 of 383 unacknowledged batches (logs, L3)
and 10 of 390 (spans, L3); none under unpartitioned L1. All acknowledged batches
were whole and retry made every batch exact [T §6]. Half-stored batches are
visible until retried, and stay if nobody retries. The kill runs covered L1 and
L3, not L2 or L4. VictoriaTraces also writes day partitions; **no repository
check covers its multi-day batches under a kill** (#48).

## TEST-064: ClickHouse layouts only

This compares layouts inside one candidate. It says nothing about ClickHouse
against another engine. L1: `(tenant, service, time)` plus a trace-ID lookup.
L2: the same order with Bloom indexes. L3: daily partitions, operation or
severity before time, plus the lookup.

32M rows, after a full merge, single run, warm cache, concurrency 4. Values are
**logs / spans**. p99 in ms.

| Measure | L1 | L2 | L3 |
| --- | --- | --- | --- |
| **Server memory cap** | **4 GiB** | **4 GiB** | **10 GiB (failed at 4 GiB)** |
| Newest 100 of a service | 16 / 14 | 17 / 12 | 154 / 144 |
| 24 h error counts by bucket | 170 / 100 | 168 / 101 | 18 / 126 |
| Present trace | 15 / 15 | 21 / 19 | 21 / 31 |
| Absent trace | 1.8 / 1.7 | 11.8 / 12.1 | 1.7 / 1.5 |
| Run ID over 7 days | 106 / 99 | 46 / 41 | 176 / 360 |
| All-service errors, 1 h | 81 / 69 | 81 / 69 | 77 / 1,142 (unsteady tail) |
| Index size, MiB (each signal) | 116 | 20 | 116 |
| Rows table, MiB | 4,053 / 2,773 | 4,073 / 2,793 | 4,179 / 3,382 |
| 20-row inserts, thousand rows/s | 9.7 / 9.5 | 17.5 / 17.1 | 9.1 / 9.1 |
| Write amplification, 20-row | 8.9 / 8.6 | 5.1 / 4.8 | 9.2 / 8.9 |
| Write amplification, bulk | 4.30 / 4.57 | 4.28 / 4.48 | 3.88 / 4.31 |

- **The memory caps are unmatched.** L3's 32M figures are not comparable with
  L1 and L2 on equal resources, and no layout's minimum memory was measured.
- L4 (L1 with daily partitions) has published results only at 4M rows. [T]
  also cites one unpublished independent-review run of L4 spans at 32M (300
  queries, not in `test-064/`); it is not used here.
- The table omits bytes scanned, one of TEST-064's named measures. [T §5] has
  it as uncompressed bytes from the query log, not disk traffic.
- Every timed query collapses replayed copies on read, which has a cost. Under
  L1 at 32M, logs 24 h error counts took 170 ms with the collapse and 6 ms
  without; newest 100 took 16 and 7 ms; spans p95 by operation 69 and 11 ms
  [T §1].
- The full report adds: L3's newest-100 gap is smaller as loaded (about 2.8 to
  4.3 times L1) than after the full merge; compression depends on part size.
- No cold reads, concurrent ingest, late data, deletion or retention.
- **The layouts are not the adapter.** The
  [adapter's table](../../benchmarks/storage/src/clickhouse_server.rs) is
  ordered by `(tenant, service, time_ns)`, unpartitioned, with no lookup and no
  Bloom index. The suite, recovery and peer results are for that table, and no
  TEST-064 layout has passed the suite or recovery as an adapter.

## TEST-011: at least two adapters pass the same tests

| Signal | Adapter-level evidence | Qualification |
| --- | --- | --- |
| Logs | ClickHouse, Loki | ClickHouse durability unverified; Loki has no sync before reply and no aggregates or deletion |
| Spans | ClickHouse, VictoriaTraces | ClickHouse durability unverified; VictoriaTraces only with the trial-only barrier |
| Metrics | **none** | evidence gap |

The spec's TEST-011 text is backend substitution "without modifying agent
orchestration core". That substitution is **untested**. The issue's TEST-011
exit stays unchecked; whether the qualified evidence is enough is an owner
choice.

## Recovery evidence is bounded

[R] shows, for four store/signal cases, that Observer held its indexed position
during a store outage, and that rows matched after restart and explicit same-ID
replay. It used two-record batches, small quotas, process SIGKILL and a single
node. It did not cover power loss, node loss, Observer or shim restart (the
probe ledger is in memory), quota exhaustion, sustained weighted recovery or
arbitrary reordering. Remote work can continue after a local deadline. It does
not establish zero data loss.

## Peer run: what it can and cannot show

[P] is **unscored** and is not TEST-067. It compares Observer's intake, log,
consumer and the ClickHouse adapter against OpenObserve called directly, so it
is not a store-to-store comparison. No N0 control was run. Loki and
VictoriaTraces were not in it.

At 500 records/s for 60 s every arm accepted all 30,000 records per signal.
p99 ms over three trials (60 search samples each, so p99 is the maximum):

| Arm | Reply, logs / spans | Send to searchable, logs / spans |
| --- | --- | --- |
| Observer + ClickHouse | 20.0–21.0 / 18.9–19.9 | 59.3–62.6 / 61.4–72.5 |
| OpenObserve, sync | 8.0–8.2 / 12.8–13.1 | 20.1–80.5 / 24.0–42.2 |
| OpenObserve, default | 3.1 / 4.0–4.1 | 13.6–20.1 / 16.0–41.5 |

- **Not comparable:** replies mean different things; durability is unmatched;
  in the 8,000-record burst Observer refused 25–62 of 400 requests; disk and
  resource figures are not storage or ingestion cost. No rate search,
  compaction cycle or paired statistics.
- **Mapping:** OpenObserve's default OTLP mapping, with no stream or pipeline
  configuration, lost, changed or retyped fields (for example observed time,
  trace state, scope name; byte attributes that are not valid UTF-8). A
  configured mapping was not tested. The corpus removed planted secrets and did
  not exercise some fields.
- **Re-verification:** independent review checked the executable digest,
  embedded source commit and OSS build type. It did **not** re-verify the
  artifact or tarball digests, workflow metadata, sign-in requirement or expiry.
  After 2027-03-23 reproduction needs a saved copy or a new pin.

## Metrics: evidence gap

P2 has no metrics adapter, candidate version, license record, layout test,
recovery case or peer run. §28.2 names only a role: an existing
Prometheus-compatible engine compared with a columnar store. Metrics evidence
(TEST-045, TEST-062 metrics, scored peer run) is planned in P4. ADR-022 expects
a metrics peer to be chosen at G2-M; this pack gives no basis for that choice.

## Gates that stay open

| Item | State |
| --- | --- |
| G2 (logs, spans; P2) | open; owner decision |
| G2-M (metrics; P4 entry) | open; owner decision |
| ADR-020 | PROPOSED |
| TEST-064 | run and published, with the limits above |
| TEST-011 | qualified; not marked met |
| TEST-038 (Rust/Go gate) | **NOT RUN; open.** Now a P6 exit, not a P2 exit (e1814, [ADR-024](../adr/ADR-024-p1-exit-criteria.md#amendment-test-038-moves-to-p6)) |
| TEST-067 | NOT RUN; G4 precedes the first scored peer run |
| M3 authorization | **required before production integration**; all adapters are trial code |
| Owned ingest log | kept provisionally by the project manager, not the owner ([ADR-024](../adr/ADR-024-p1-exit-criteria.md) Part 2), to be revisited when a real store exists in P2; not revisited here. ADR-017 stays PROPOSED; G1a and G1b stay open |

## Choices for the owner

All are unanswered except F1 and F2 (e1806). Engine decisions come first; the
follow-ups below them are separate and none of them decides an engine.

### Engine decisions (G2: logs, spans; G2-M: metrics)

Choose exactly one option per signal. The recommended default is **select none**
for all three.

| ID | Signal | Options (exactly one) | Recommended default and why |
| --- | --- | --- | --- |
| G2-L | Logs | select none now; select ClickHouse; select Loki; select OpenObserve (no adapter evidence) | **select none**: no license review, durability unverified or absent, no matched comparison |
| G2-S | Spans | select none now; select ClickHouse; select VictoriaTraces; select OpenObserve (no adapter evidence) | **select none**: same gaps, and VictoriaTraces has no viable durable write path shown |
| G2-M | Metrics | select none now; select an existing Prometheus-compatible engine (to be named); select a columnar store | **select none**: there is no evidence |

Selecting an engine now would accept the gaps in this pack. ADR-020's candidates
remain trial candidates under any "select none".

### What "select none" means

- **It defers the decision. G2 stays open.** It does not satisfy issue #18's
  exit "G2 decided by the owner and recorded in an ADR", so under the current
  scope P2 does not complete.
- **Metrics no longer holds P2.** G2-M is decided at P4 entry (spec §31.3);
  metrics evidence (TEST-045, TEST-062 metrics) is still planned in P4.
  Unscored exploratory metrics candidate and license evidence may be collected
  before G2-M; it is outside the P2 and P4 exits and does not require G4.
  Production metrics implementation follows engine selection, and scored peer
  work still requires G4.

### Follow-ups

F1 and F2 are answered by the approved gate split (e1806). The other follow-ups
change no phase scope or exit criterion here.

| ID | Kind | Question | Options | Recommended default and why |
| --- | --- | --- | --- | --- |
| F1 | Process | How to handle metrics within the P2 exit? | answered (e1806) | Split by signal: G2 for logs and spans in P2; G2-M at P4 entry |
| F2 | Peer | When is the metrics peer named? | answered with F1 (e1806) | At G2-M, P4 entry; G4 still precedes any scored run |
| F3 | Peer | OpenObserve artifact expiry (2027-03-23) | (a) keep a verified copy; (b) re-pin at G4 | (b) if this run need not be reproduced, otherwise (a) |
| F4 | Evidence | Durability bar before a selection | (a) require demonstrated sync-before-ack and a declared failure scope; (b) accept "configured, unverified" with the scope written down | (a): no store's power-loss behaviour is known |
| F5 | Evidence | Next ClickHouse layout evidence | (a) put L1 and L2, each with and without daily partitions, in the adapter and run suite, recovery and matched-memory timings; (b) a narrower set; (c) none yet | (a): joins the layout and adapter evidence; retention needs decide whether partitions matter |
| F6 | Process | Does qualified TEST-011 satisfy the P2 exit? | (a) no; (b) yes for logs only; (c) yes for logs and spans, recording the barrier and durability limits | (a) until a non-trial spans write path or another spans adapter passes, and the meaning of TEST-011 is settled |
| F7 | License | Scope of the license review | (a) record Loki and VictoriaTraces licenses and review all candidates before any selection; (b) review only a shortlist | (a): G2 names license review, and two licenses are unrecorded |
