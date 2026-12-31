# M1 Rust/Go workload charter, revision 1

This charter precedes the first OTLP trial. The owner approved an OpenTelemetry
Collector persistent source sending queue and a single-node Grafana Loki trial.
An eligible export succeeds at the receiver only after Loki acknowledges the
write. A separate authorized time-range query establishes visibility. These
are benchmark dependencies. Product store, replication, language selection,
capture defaults and numerical acceptance criteria remain open.

## First executable profile

Use generated OTLP/HTTP binary protobuf log messages, identity or gzip, on
`POST /v1/logs`. Use a real Collector and the same Loki build, Unix HTTP socket,
schema, single ingester, enabled WAL and filesystem data directory for both
variants. Start each run with empty private data directories on a trusted,
single-user host. Bind development TCP endpoints to numeric loopback. Issue
fresh credentials for each run. Derive the tenant and producer from the
authenticated credential. Accept only generated fixtures.

| Dimension | Provisional functional workload |
| --- | --- |
| Record shape | One deterministic integer `bench.seq` attribute per record. Cycle string body sizes of 32, 256 and 1,024 bytes by sequence number. Preserve event and observed timestamps, severity and valid trace/span IDs. Produce the stored line from the sequence number. Replace resource identity with the configured producer and discard all free text and other attributes before forwarding. |
| Batches | Exercise empty, single, mixed valid/invalid and multirecord requests. Cap wire and inflated payloads at 65,536 bytes each and batches at 256 records. No per-record test ID becomes a metric label. |
| Admission | Maximum 12 active HTTP connections, 3 admitted writes per tenant including 1 active downstream write, and 1 independent read per tenant. Use two principals. Close client connections after each response. Bound body-read and store-call time. Return explicit overloads. |
| Historical load | Model 24 hourly batches of 4 records, with original timestamps covering the previous 24 hours. Bring the receiver offline before submitting. Confirm queue acceptance, kill and restart the source Collector on the same disk, then reconnect. |
| Live load | A separate persistent source queue and exporter consumer feed the same tenant/stream during replay. Offer 24 one-record exports at 10/s, from scheduled wall-clock offsets using a monotonic timer. Probe visibility while both classes are eligible. |
| Queries | Fixed service selector, authenticated tenant, bounded event-time range and result limit. Compare expected (event time, line, correlation) and multiplicity against the independent read, including a second tenant. Run reads during recovery and after a Loki process restart. |
| Fault scope | Local process kill/restart on intact disks. The single-node trial excludes node loss, power loss, replication, full disk and retry expiry. An independent deterministic sink supplies slow, failed and ambiguous downstream responses for conformance. |

Use a finite Collector file storage queue per lane, one consumer per lane,
fsync enabled, retry with backoff and jitter, and no retry expiry for this
small restart trial. Separate queue identities survive source restart. Queue
overflow can reject new submissions. Source admission can precede store
acknowledgement. Terminal rejection/partial acceptance is an explicit
disposition. A timeout or unexpected downstream response can hide a write.
Retry can create physical duplicates. No write or queue-empty counter proves
query visibility. Loki documents a full-disk exception to WAL durability.
[Collector queue](https://github.com/open-telemetry/opentelemetry-collector/blob/v0.165.0/exporter/exporterhelper/README.md)
and [Loki WAL](https://grafana.com/docs/loki/latest/operations/storage/wal/).

## Subsequent representative profiles

The following values are **proposed fixture parameters**, pending owner input
on anonymized production distributions, SLOs and cost. Keep the original
[synthetic forwarder smoke](benchmark.md) as its own historical baseline.

| Dimension | Reproducible proposal for a scored charter |
| --- | --- |
| Signal corpus | Run logs, metrics and traces separately, then interleave one batch per signal in rotation. Use binary OTLP, both identity and gzip. Cycle batches of 1, 16 and 64 records, payload padding of 32 B, 256 B, 1 KiB and 8 KiB, and record measured serialized/compressed size histograms. Include conventional spans and depth-8/width-16 agent trees with stable parents and links. Keep metric fixtures as gauge, counter delta/cumulative and histogram streams with golden writer/start/reset timelines. |
| Arrivals | Open-loop fixed schedule per signal for 10 minutes at 100 records/s, 60 seconds at 4×, then return to steady load. Record intended arrivals even when the generator is saturated. Precompute identities with seed 1. Also inject a 3-second stall. Calibrate against a reference sink before scoring. |
| Outage | Short disconnect, prolonged disconnect, independent source/receiver/store restart, receipt loss, full spool and retry expiry. Save produced IDs, class, tenant, event times, expected values and checksums. Exercise duplicate, conflicting, unordered and late inputs. Preserve timestamps and label unsupported dispositions. |
| REC-REF-24 | After the simulated fixture, run a full 24 **wall-clock** hours disconnected with continuing production at the declared live rate. Reconnect with live, queries, alerts, compaction and projections enabled. Define 16 as application processing workers for the reference run and record actual OS/runtime threads and CPU quota separately. Report a second resource-scaled profile. The owner's approximate one-hour catch-up is contextual. |
| Scheduling and isolation | Compare fixed bounded per-tenant/per-lane admission against a bounded adaptive controller. Record fresh and backlog progress by tenant and class, including a noisy tenant. Preserve per-writer metric ordering across retries and resets. Use fixed event-time query windows with narrow and broad selectivity. Exercise read pressure and protected alert/ingest capacity. |
| Resource envelope | Proposed isolated Linux profile per receiver: 4 vCPU, 1 GiB RAM. Give source and store separate explicit cgroups, each initially 2 vCPU/2 GiB, 20 GiB disk, 50 MiB/s disk and 100 Mbit/s network. Scale CPU/memory together for a second profile. Preflight spool capacity against the corpus and report any overflow. Freeze machine, filesystem, kernel, quotas, topology, sidecar apportionment and prices before scoring. Native functional runs have no enforced host resource quotas. |

## Accounting and comparison procedure

Reconcile scheduled against sent, unsent and pending source demand. Count
transport attempts, source enqueue successes, accepted records, durable boundary
observations, store acknowledgements, queryable unique IDs, visible duplicate
rows, conflicting values, policy rejects, known drops and unknown outcomes
separately. A Loki query can hide identical physical duplicates. Record that
limit. Confirm original event-time ranges and values, not just row counts.
Keep optional projection/evaluation processed counts and lag separate.

For each phase, tenant and lane report offered/admitted/durable/queryable
records and bytes per second, P50/P95/P99 from intended arrival and attempt
start, generator wait, successful query latency, and lost/censored observations.
Time reconnect, first fresh visibility, full eligible backlog visibility and
post-recovery settling separately with monotonic clocks. Polling yields upper
bounds. Report CPU time, process RSS/peak, allocations and Go GC, storage/network
I/O, backlog bytes/oldest age, storage amplification and cost. For Linux use
cgroup current/peak, anon/file/kernel memory, pressure, writeback and OOMs.

Freeze the corpus, versions, release flags, auth/redaction, durability, query
mix, source retry settings and quotas for both languages. Record build hashes,
seed, revision, dirty tree, OS, CPU, memory, GOMAXPROCS/GC and Rust worker limits.
Propose five trials per variant/profile with seeded randomized paired order,
separate cold/warm data/cache starts and equal tuning time. Publish raw results,
failures, unknowns and variability along with implementation and maintenance
cost. Run security, integrity and resource gates before scoring. Release
thresholds, tolerable loss/duplicates, fairness, maximum lag and cost require
owner approval. Full TEST-038 also requires a reviewed decision record.

Traceability includes REQ-008, 025–029, 035–039, ADR-I1/I2/I4/I5,
ADR-REC-01–06, ADR-LANG-01, ADR-BENCH-01, TEST-029–030, 032–038, 043–045,
051, 054–055 and architecture §§23–26.

## Revision 2 (proposed): peer comparison

This addendum is **proposed** and does not edit the M1 text above. It records the
v0.6 peer-throughput gate procedure (architecture Section 30, TEST-067) as a
workload extension for the scored charter. Direction is CONFIRMED by the task;
numbers and the predeclared latency objectives are PROPOSED and nothing has been
run.

Match the selected peer's sustained throughput on a matched profile with
comparable tail latency, durability and fidelity (REQ-041). Same machine type,
total resources, corpus, retention, query mix and typed fields for both stacks;
count every Observer process and its store. Matched durability (peer sync
enabled, peer defaults reported and labelled). Highest rate with stable backlog
through at least one full compaction cycle. Count unique, correct, searchable
records or complete LLM runs per second, not accepted requests. At least five
paired runs in random order plus peer-against-itself noise runs.

Proposed pass condition: lower 95% bound of the paired throughput ratio at least
1.00 and median at least 1.00; a lower bound below 1.00 is fail or inconclusive,
never pass. Peer-against-itself noise is used only to choose the number of pairs,
never as a discount. Matched latency objectives (ACK, first search and full
reconstruction at p50/p95/p99) are derived from the pinned peer's measured
p50/p95/p99 at the same offered load, predeclared before any scored run, and met;
there is no approved tail tolerance. No unexplained loss
and no lost field. Full ingest throughput parity is required; no weakening via
tolerances. No approved margin exists.

Peers: OpenObserve for logs and spans, Langfuse for LLM runs, a metrics engine
chosen at G2-M (P4 entry); plus N0 (Collector direct to the same store) to expose Observer's
own overhead. For OpenObserve use the reported run totals (about 95k/s) only as
context; do not combine the storage run and the speed run for a rate.

Traceability adds REQ-041, REQ-042, ADR-022 and TEST-067.
