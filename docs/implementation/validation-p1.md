# P1 evidence

The direct Collector comparison (TEST-059), the
[outage, isolation and duplicate scenarios](#outage-isolation-and-duplicates),
and records for [commit truth](#commit-truth-test-056),
[throughput](#throughput-by-batch-size-and-tenant-count-test-057),
[fidelity](#fidelity-for-logs-and-spans-test-062) and
[crash coverage](#crash-and-failure-injection-coverage).
Neither marks P1 complete. The owner approved changes to the P1 exit criteria on
2026-12-25, and the project manager decided, provisionally and not as an owner
approval, to keep the owned log. Both are recorded, with their limits, in
[ADR-024](../adr/ADR-024-p1-exit-criteria.md).

## Direct Collector against Observer (TEST-059)

This compares Collector arm A3 with Observer as shipped on one laptop (v0.6
§27.1, ADR-017). There is no pass threshold, no parity claim and no decision
here on keeping or dropping the owned log.

The results come from a clean tree at
`feb051170904b6fc4e90fb6177b5094256f52d54` (tree
`26feccf4e2366b372c73153165a6e043ed33f59a`), run on 2026-12-25 with
`scripts/bench-compare.sh`. It ran 57 trials: none errored, none was marked
invalid, and every healthy trial reconciled with no loss, corruption or
cross-tenant record.

## What the evidence shows

In this setup, on this machine:

* **Latency:** Observer's ACK and time to sink commit (p50, p95 and max) were
  lower than A3's in all five pairs at both loads.
* **Resources:** Observer used about 14 MB of memory against about 220 MB, and
  1.5 full disk syncs per batch against 6.0. It used **more CPU** (2.7 times at
  200 records/s, 1.6 times at 500) and **more disk while healthy** (16 MB
  against 0.8 MB). With a 24,000-record backlog it used less disk (59 MB against
  84 MB).
* **Same observed outcome:** SIGKILL with the sink blocked, a lost reply, and a
  wrong tenant claim.
* **Different:** a nested secret (A3 as run stored it on disk and delivered it;
  Observer did not), full-queue behaviour, what each reports about a backlog,
  how long live traffic waits behind a backlog, and the largest span batch
  accepted. Median live sink commit behind a backlog was about 0.2 s for Observer
  and 15 s for A3; Observer's slower live batches depend on
  [when the sink recovers](#backlog-timing).

The plan's decision rule asks for equal guarantees at equal or lower cost. The
nested-secret difference is a configuration choice: one more built-in A3
processor [removes the leak](#nested-secret), but changes the attribute
structure. The remaining difference in that test is that Observer redacts while
keeping the nested structure. A3 as run cost less on CPU and healthy-state disk,
and more on latency, memory and disk syncs. The changed configuration's cost was
not measured.

## Headline figures

Healthy sink, paced load, 30 s of traffic. A3 and Observer are medians of five
trials in alternating order; A1 (no redaction, no tenants) ran once as a cost
floor. "max" is the median of the per-trial maxima. Every trial is listed under
[Raw results](#raw-results).

| | 200 A3 | 200 Observer | 200 A1 | 500 A3 | 500 Observer | 500 A1 |
|---|---|---|---|---|---|---|
| ACK p50/p95/max, ms | 20.6/27.5/43.7 | 15.7/19.5/22.6 | 23.2/50.9/56.5 | 20.8/28.4/42.0 | 14.7/17.8/26.5 | 22.8/48.3/66.8 |
| Sink commit p50/p95/max, ms | 64.4/94.2/113.5 | 51.5/80.2/97.7 | 73.3/108.6/125.7 | 63.9/92.9/108.3 | 47.9/76.4/98.7 | 66.4/97.7/121.9 |
| Records/s | 202 | 202 | 202 | 501 | 502 | 501 |
| Input MB/s | 0.35 | 0.35 | 0.35 | 0.87 | 0.87 | 0.87 |
| CPU seconds | 1.63 | 4.34 | 1.56 | 3.98 | 6.44 | 3.81 |
| Peak memory, MB | 220 | 14 | 211 | 222 | 14 | 214 |
| Peak disk, MB | 0.8 | 16.1 | 0.8 | 0.8 | 16.2 | 0.8 |
| Full syncs per batch | 6.0 | 1.5 | 6.0 | 6.0 | 1.5 | 6.0 |
| Lost / duplicated | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

Latency is measured from each request's scheduled send time. CPU is that of the
system under test from the start of load until drained. Input MB/s is
uncompressed OTLP protobuf; it travels gzipped.

Sink blocked while accepting 24,000 records (41.6 MB of input), then unblocked.
Medians of three trials; A1 once. Here the generators run closed-loop and ACK
latency is measured from the actual send.

The workload was sized to Observer's limits. It decodes at most four requests at
once and returns 503 beyond that (`backend/observe/src/lib.rs:234`,
`ingest.rs:413-417`), and it refused 50-span batches, hence batches of 20. "ACK
capacity" is therefore the rate with four requests in flight, not a maximum for
either arm. The times measured from the unblock depend on its timing (see
[below](#backlog-timing)).

| | A3 | Observer | A1 |
|---|---|---|---|
| ACK capacity, records/s (MB/s) | 3,654 (6.33) | 5,180 (9.00) | 2,477 (4.29) |
| ACK p50/p95/max, ms | 17.8/28.0/57.7 | 14.3/16.9/58.8 | 29.9/39.0/60.9 |
| Full syncs per batch while accepting | 2.0 | 0.5 | 2.0 |
| Peak disk, MB | 84 | 59 | 67 |
| Unblock to first sink commit, s | 1.7 | 0.4 | 1.5 |
| Unblock to backlog delivered, s | 25.3 | 14.8 | 28.1 |
| Drain, records/s | 1,017 | 1,671 | 903 |

Backlog of 24,000 records, then 200 records/s of live traffic from the moment
the sink was unblocked. Medians of three pairs.

| | A3 | Observer |
|---|---|---|
| Live ACK p50/p95/max, ms | 27.8/60.0/81.2 | 18.7/42.6/57.1 |
| Live sink commit p50/p95/max, s | 15.3 / 26.2 / 28.1 | 0.19 / 0.29 / 17.9 |
| Unblock to backlog delivered, s | 28.1 | 17.9 |
| Full syncs per batch | 4.4 | 1.1 |
| CPU seconds | 6.4 | 8.1 |
| Peak disk, MB | 84 | 60 |

In this configuration A3 has one FIFO queue with one consumer per tenant and
signal, so live records wait behind the backlog. Observer schedules old and live
batches separately, but only live data arriving **after its first successful
delivery** is live: data arriving before recovery waits with the backlog.

### Backlog timing

Observer's figures above depend on when the sink was unblocked. A blocked sink
holds each request until the client's 5 s timeout. Observer took about 4.6 s to
accept the backlog, so the unblock came about 0.4 s before that timeout. A
reviewer reran the Observer trial twice at `fb083677` with the unblock 1.2 s
later (an independent review of this work). These two reruns are **not part of
the published run**:

| Observer | Published, 3 trials | Reviewer's 2 reruns |
|---|---|---|
| Unblock to first sink commit, s | 0.40-0.49 | 4.34, 4.34 |
| Live sink commit p50, s | 0.19-0.20 | 0.21, 0.21 |
| Live sink commit p95, s | 0.27-0.30 | **19.2, 19.6** |
| Unblock to backlog delivered, s | 17.5-18.1 | 21.5, 21.7 |

In the second rerun, 44 of 300 live batches waited more than 10 s. So the low
median held, but the published p95 and 0.4 s to first commit do not hold in
general. A3's first-commit and drain times also include retry waits (its streams
resumed 0.4 to 6.0 s after the unblock); A3 was not rerun with a later unblock.

## Guarantees by test

| Test | A3 | Observer |
|---|---|---|
| SIGKILL with the sink blocked (20 batches) | All acknowledged, 0 lost, 0 duplicated | Same |
| Reply lost after the sink committed | 0 lost, stable record IDs; redelivered after 4.2 s, 1 extra copy per record | 0 lost, stable record IDs; redelivered after 0.07 s, 2 extra copies per record |
| Records claim tenant `b`, sent with `a`'s credential | Stored under `a`, claim kept as data; unknown token 401 | Same |
| Secret in a map inside a record attribute | **On disk while blocked (80 matches) and in all 40 delivered records** | Not on disk, not delivered |
| Secret in body, attribute, event and resource | Not on disk, not delivered (match replaced) | Not on disk, not delivered (whole string replaced) |
| One tenant's queue full, 1,600 batches of 20 offered | 1,000 batches accepted, then **503 without `Retry-After`** | 1,195 batches accepted (64 MiB quota), then **429 with `Retry-After: 1`** |
| …other tenant meanwhile | 5 of 5 accepted | 5 of 5 accepted |
| …after unblocking | No acknowledged record lost, no refused record delivered | Same |
| Backlog visibility | Unauthenticated `/metrics`: queued requests per exporter (here, per tenant and signal) for all tenants | `GET /v1/status`: own tenant only; bytes, committed and indexed positions, oldest age; 401 without a credential |
| 50 spans in one request (separate check) | Accepted | **413** under default decode limits |

The 50-span row comes from a separate one-off check. It is not in `result.json`
or the runner. Both arms accepted batches of 50 log records.

The queue limits differ in kind: A3 counts requests per queue and Observer
counts bytes per tenant and signal, so the accepted counts depend on batch size.
Observer's global quota was not exercised.

The disk scan reads the queue or state directory for the synthetic secret. It
found both kinds of secret in the two unredacted controls (A1, and Observer with
`OBSERVE_NO_REDACT`), so a zero is meaningful for both storage formats. It does
not cover process memory, logs or deleted files.

Planted loss was caught: deleting one delivered record from a copy of the sink
database gave `acked_missing = 1` in both arms. The reconciler and runner rules
also have unit tests.

### Nested secret

The reviewer's check at `fb083677`, also not part of the published run, added the
built-in `transform` processor with `flatten(attributes)` before `redaction` to
a temporary copy of A3. The nested secret was then absent from disk (0 matches)
and from all 40 delivered records. Nested maps became flat keys, so the
reconciler marked all 40 records as changed.

## The sink was the limit, and was fixed first

The sink marked each reply with one transaction per record. It now uses one per
request. Four closed-loop streams straight into the sink, batches of 20:

| Sink | Records/s, three runs |
|---|---|
| Before (`p1-bench` built from `17dc3cf`) | 235, 237, 239 |
| After | 2,378, 2,316, 2,309 (2,506 in the full run) |

The old rate was below every arm's closed-loop rate here (700 to 1,389), so it
would have capped all of them. The paced loads are at most 22% of the new rate.
The closed-loop and drain figures are less clear of it: the sink still needs two
full syncs per request, against Observer's about one and A3's four while
draining. Treat Observer's 1,389 and 1,671 records/s, in particular, as possibly
held down by the sink.

## Configuration

Host: Apple M4, 10 logical CPUs, 16 GiB, macOS 15.6, APFS. Generator, system
under test and sink shared it over loopback. Load average was 1.6 to 3.9 during
the run. Rust 1.100.0 release builds, Python 3.9.6, `otelcol-contrib` 0.165.0.
Seed 42.

| File | SHA-256 |
|---|---|
| `otelcol-contrib` | `b19bcb7c192c77126ba530fed7bf361183d125b8a9decdec265cbb68b856cc2b` |
| `observer-observe` | `2db013d8eb8c3f6bd03577464643956ef38584a752c571f7ecba0300c283c7e1` |
| `p1-bench` | `15456275928833ccde9ee946854e92fac4236c8d760ba33fe1a266defd43ca17` |
| `collector/a3.yaml` | `6698ff81fc712c7b962a4c0b4257b556dfcf10c37936e063f77d3d8e20c92a1a` |
| `collector/a1.yaml` (before the change below) | `2e028752ccee3c2c312f718826a6b572c47e6227ac653e5a5d41d9429acb64ea` |
| `compare.py` | `b76f4570110d1aaac8dbd4609b41b633943198bce88b74d487c1c590be4c4de5` |
| `synccount.c` | `b1855cc04b6c8886d293b0e168f9fbbed4bd1969a267344eaef003098174fa6d` |

**Matched:** redaction on; full capture; four streams (two tenants by logs and
traces), one request in flight each, batches of 20, same schedule; up to four
requests in flight to the sink; the same sink; records stamped with a trusted
tenant and a record ID; a full disk sync per commit of the queue (A3) or ingest
log (Observer).

* **Sink concurrency.** `a3.yaml` is unchanged. Its `num_consumers: 1` applies to
  each of four queues (tenant by signal), and Observer allows one batch in
  flight per tenant and signal, so both reach four. The sink measured a peak of
  four for both (three in most of A3's paced trials).
* **Disk syncs.** `synccount.c` counts sync calls inside the process under
  test. Both arms issued `F_FULLFSYNC`; the Collector issued no plain `fsync`
  (`file_storage` has `fsync: true`). Observer's plain `fsync` calls happen at
  setup, outside the measured windows: their count was 30 in every trial. They
  fit its authority database (tenants, credentials, revocations), which does not
  set `fullfsync`; on macOS that is a weaker sync than the ingest log's.
* **A1** runs with `num_consumers: 2` on its two queues, to have four in flight.

**Not matched:**

* First retry delay: A3 5 s (maximum 30 s), Observer 50 ms (maximum 30 s).
* Queue limits, as in the full-queue test. A3 also has a 256 MiB memory limiter.
* A3 adds `redaction.*` summary attributes to each record, and replaces only the
  matched text. Observer replaces the whole string.
* Both processes ran with their default parallelism. Unlike `run.py`, this
  runner does not set `GOMAXPROCS=2`.

**Observer** is the release binary with default limits, redaction and consumer
settings, plus the opt-ins `OBSERVE_STAMP_IDENTITY` (A3 also stamps) and
`OBSERVE_SYNTHETIC_SPANS` (the fixture's timestamps), and capture `full`.

**Workload.** Log bodies cycle through 32, 256, 1,024 and 8,192 bytes; spans
carry events, links and typed attributes. In the capacity, calibration, load,
backlog and full-queue trials the log body holds **no secret**
(`--plain-body`), while attributes, events and resources still do. With a secret
in every body, Observer would replace each whole body and store far less than
A3: in the nested-secret test, which keeps the secret in bodies, the same 40
records were 80,656 bytes from Observer and 142,581 from A3.

## Calibration and validity

Recorded before the paced trials. The loads are 25% and 60% of the slower arm's
median closed-loop end-to-end rate (A3: 861, 858, 838; Observer: 1,389, 1,389,
1,359 records/s), rounded to 100: **200 and 500 records/s**.

A paced trial is invalid if any stream's send lag has p95 above 50 ms or a
maximum above 1,000 ms. None was; the largest lag in any paced trial was 14.2 ms.
No trial was dropped or rerun within the full run.

## Verification

Run serially on the source that was committed as `feb0511`.

| Command | Result | Time |
|---|---|---|
| `scripts/check.sh` | exit 0: 699 Rust tests passed, 2 ignored (the opt-in `d1_open_loop_measurement`, twice); 104 Python tests | 263 s |
| `scripts/bench-p1.sh` | exit 0: 12 smoke and 10 fault trials as expected | 182 s |
| `scripts/bench-b.sh` | exit 0: 5 trials | 9 s |
| `scripts/bench-compare.sh --smoke` | exit 0: no failed or invalid trial | 285 s |
| `scripts/bench-compare.sh` | exit 0: 57 trials | 1,548 s |

## Limits and open risks

* One shared laptop, loopback, a synthetic SQLite sink, one seed, 30 s paced
  trials. These give a direction, not a capacity figure. No soak run.
* **macOS only. These results neither explain nor clear the Linux D1 latency
  failures (#28).** D1's test, workload and limit are unchanged, and it remains
  an open risk. A Linux comparison also needs a pinned Linux Collector digest.
* Process crash only. Power loss, node loss and disk loss are untested.
* Not compared: revocation of accepted data, handling of rejected or partial
  batches, one tenant's sink failing, a second kill during recovery.
* The CPU difference was not profiled. It was 2.3 to 2.7 s at both loads.
* The sink database is deleted after a passing trial, so per-batch commit times
  are not retained. Ledgers, verdicts and the summary are.
* `scripts/bench-b-scenarios.sh` and `scripts/bench-b-negative.sh` were not run
  for this comparison. They were run later, on other source; see
  [below](#outage-isolation-and-duplicates).

## Raw results

The full file is `benchmarks/ingest/results/compare.NoCukC/result.json`
(git-ignored), SHA-256
`ba7978ee774d9938cf460d46c0371ffc7be32b7e5fc3ee9b161cf8a89d841acd`.
The tables below are its generated summary.

### Every calibrate trial

| arm | records/s | ACK p50/p95/max ms | commit p50/p95/max ms | CPU s | full syncs/batch | lost | dup | in flight | problems |
|---|---|---|---|---|---|---|---|---|---|
| a3 | 861.0 | 21.9/61.9/83.5 | 11620.8/17004.7/17875.9 | 7.30 | 6.0 | 0 | 0 | 4 | {} |
| observer | 1389.2 | 22.0/36.8/118.8 | 5999.0/8819.7/9440.4 | 7.78 | 1.6 | 0 | 0 | 4 | {} |
| observer | 1388.6 | 22.7/38.2/111.9 | 5964.6/8890.5/9498.6 | 7.69 | 1.5 | 0 | 0 | 4 | {} |
| a3 | 858.3 | 20.9/59.0/80.0 | 11685.1/17723.3/18800.8 | 7.41 | 6.0 | 0 | 0 | 4 | {} |
| a3 | 837.8 | 20.8/61.0/80.8 | 12054.6/18171.0/19208.3 | 7.40 | 6.0 | 0 | 0 | 4 | {} |
| observer | 1359.1 | 22.7/39.0/117.1 | 6226.6/9156.8/9508.7 | 7.87 | 1.6 | 0 | 0 | 4 | {} |
| a1 | 700.1 | 53.9/75.1/94.1 | 13455.7/17152.6/17731.3 | 7.15 | 6.0 | 0 | 0 | 4 | {} |

### Every capacity trial

| arm | ACK records/s | ACK MB/s | ACK p50/p95/max ms | accept syncs/batch | accept CPU s | unblock to first commit s | stream resume s | unblock to done s | drain records/s | drain syncs/batch | peak disk MB | in flight | lost | dup | problems |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| a3 | 3653.9 | 6.33 | 17.8/28.0/68.7 | 2.0 | 2.99 | 2.2 | 6.0 5.9 3.9 2.2 | 26.4 | 989.6 | 4.0 | 84.0 | 4 | 0 | 0 | {} |
| observer | 5180.3 | 9.00 | 14.8/16.2/58.8 | 0.5 | 3.08 | 0.4 | 0.5 0.4 0.5 0.5 | 14.8 | 1670.9 | 1.0 | 59.0 | 4 | 0 | 0 | {} |
| observer | 5198.6 | 9.04 | 14.3/16.9/60.6 | 0.5 | 3.03 | 0.5 | 0.5 0.5 0.5 0.5 | 14.7 | 1690.4 | 1.0 | 60.0 | 4 | 0 | 0 | {} |
| a3 | 3218.9 | 5.58 | 20.1/28.7/55.7 | 2.0 | 2.93 | 0.4 | 4.0 0.4 2.0 2.8 | 23.9 | 1019.9 | 4.0 | 84.1 | 4 | 0 | 0 | {} |
| a3 | 3774.8 | 6.54 | 17.0/25.1/57.7 | 2.0 | 3.02 | 1.7 | 1.7 5.3 2.5 2.4 | 25.3 | 1016.8 | 4.0 | 84.0 | 4 | 0 | 0 | {} |
| observer | 5152.2 | 8.96 | 14.0/16.9/58.6 | 0.5 | 3.06 | 0.4 | 0.4 0.4 0.5 0.4 | 14.9 | 1659.9 | 1.0 | 59.0 | 4 | 0 | 0 | {} |
| a1 | 2477.3 | 4.29 | 29.9/39.0/60.9 | 2.0 | 2.92 | 1.5 | 1.5 7.4 1.5 7.4 | 28.0 | 902.8 | 4.0 | 67.2 | 4 | 0 | 0 | {} |

### Every load trial

| load | arm | trial | ACK p50/p95/max ms | commit p50/p95/max ms | records/s | MB/s | CPU s | RSS MB | disk MB | syncs/batch | lag p95/max ms | invalid | lost | dup | in flight | problems |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 200 | a3 | 1 | 19.1/26.1/39.1 | 59.0/87.1/104.1 | 202.1 | 0.35 | 1.63 | 221.9 | 0.8 | 6.0 | 7.0/9.3 | no | 0 | 0 | 3 | {} |
| 200 | observer | 1 | 15.8/19.5/22.2 | 51.5/78.5/99.5 | 202.3 | 0.35 | 4.32 | 13.7 | 16.1 | 1.5 | 4.2/4.3 | no | 0 | 0 | 4 | {} |
| 200 | observer | 2 | 15.3/19.3/22.6 | 52.2/81.0/97.4 | 202.3 | 0.35 | 4.25 | 13.9 | 16.1 | 1.5 | 3.7/4.0 | no | 0 | 0 | 4 | {} |
| 200 | a3 | 2 | 22.7/29.1/39.8 | 66.8/94.3/113.5 | 202.0 | 0.35 | 1.67 | 220.6 | 0.8 | 6.0 | 8.8/11.6 | no | 0 | 0 | 3 | {} |
| 200 | a3 | 3 | 21.7/28.9/43.7 | 66.3/94.2/116.6 | 202.1 | 0.35 | 1.65 | 218.3 | 0.8 | 6.0 | 8.9/9.9 | no | 0 | 0 | 3 | {} |
| 200 | observer | 3 | 15.3/19.3/26.7 | 53.3/84.0/98.7 | 202.2 | 0.35 | 4.36 | 13.8 | 16.1 | 1.5 | 4.0/4.1 | no | 0 | 0 | 4 | {} |
| 200 | observer | 4 | 15.7/19.8/22.3 | 51.5/80.2/97.7 | 202.2 | 0.35 | 4.34 | 13.9 | 16.1 | 1.5 | 4.2/4.3 | no | 0 | 0 | 4 | {} |
| 200 | a3 | 4 | 20.6/27.2/47.6 | 64.4/97.4/115.1 | 202.0 | 0.35 | 1.62 | 220.5 | 0.8 | 6.0 | 7.2/8.7 | no | 0 | 0 | 3 | {} |
| 200 | a3 | 5 | 19.9/27.5/44.1 | 63.1/93.6/105.1 | 202.0 | 0.35 | 1.60 | 216.4 | 0.8 | 6.0 | 8.3/8.8 | no | 0 | 0 | 3 | {} |
| 200 | observer | 5 | 15.9/20.6/23.3 | 51.1/79.9/97.6 | 202.2 | 0.35 | 4.34 | 13.7 | 16.1 | 1.5 | 4.2/4.4 | no | 0 | 0 | 4 | {} |
| 200 | a1 | 1 | 23.2/50.9/56.5 | 73.3/108.6/125.7 | 202.0 | 0.35 | 1.56 | 211.4 | 0.8 | 6.0 | 6.7/7.8 | no | 0 | 0 | 3 | {} |
| 500 | a3 | 1 | 21.7/29.0/39.9 | 65.5/94.7/108.3 | 501.0 | 0.87 | 4.06 | 219.7 | 0.8 | 6.0 | 9.0/10.7 | no | 0 | 0 | 3 | {} |
| 500 | observer | 1 | 14.2/17.7/29.0 | 47.4/77.0/98.8 | 501.6 | 0.87 | 6.39 | 14.0 | 16.2 | 1.5 | 6.3/7.7 | no | 0 | 0 | 4 | {} |
| 500 | observer | 2 | 14.7/18.6/26.5 | 47.9/77.9/106.1 | 501.3 | 0.87 | 6.44 | 14.1 | 16.2 | 1.5 | 5.0/6.1 | no | 0 | 0 | 4 | {} |
| 500 | a3 | 2 | 19.7/27.8/45.9 | 61.6/92.5/114.9 | 501.0 | 0.87 | 4.00 | 221.6 | 0.8 | 6.0 | 8.4/9.9 | no | 0 | 0 | 3 | {} |
| 500 | a3 | 3 | 20.8/28.4/39.3 | 63.9/92.9/107.5 | 501.1 | 0.87 | 3.93 | 220.9 | 0.8 | 6.0 | 8.8/10.1 | no | 0 | 0 | 3 | {} |
| 500 | observer | 3 | 14.2/17.7/24.1 | 47.3/75.6/93.6 | 501.6 | 0.87 | 6.45 | 14.0 | 16.2 | 1.5 | 5.5/6.2 | no | 0 | 0 | 4 | {} |
| 500 | observer | 4 | 15.0/17.8/23.9 | 48.1/76.4/97.6 | 501.5 | 0.87 | 6.40 | 14.2 | 16.2 | 1.5 | 4.0/6.8 | no | 0 | 0 | 4 | {} |
| 500 | a3 | 4 | 22.8/29.4/46.5 | 68.8/97.6/116.2 | 500.9 | 0.87 | 3.98 | 223.0 | 0.8 | 6.0 | 8.9/10.0 | no | 0 | 0 | 4 | {} |
| 500 | a3 | 5 | 18.9/27.3/42.0 | 60.3/89.8/105.3 | 500.9 | 0.87 | 3.97 | 222.1 | 0.8 | 6.0 | 7.6/11.9 | no | 0 | 0 | 3 | {} |
| 500 | observer | 5 | 15.1/17.9/29.0 | 48.6/76.0/98.7 | 501.4 | 0.87 | 6.44 | 14.0 | 16.2 | 1.5 | 6.6/7.9 | no | 0 | 0 | 4 | {} |
| 500 | a1 | 1 | 22.8/48.3/66.8 | 66.4/97.7/121.9 | 501.1 | 0.87 | 3.81 | 213.9 | 0.8 | 6.0 | 6.6/8.0 | no | 0 | 0 | 3 | {} |

### Every backlog trial

| arm | trial | live ACK p50/p95/max ms | live commit p50/p95/max ms | first commit s | backlog done s | syncs/batch | CPU s | disk MB | lag p95/max ms | invalid | lost | dup | problems |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| a3 | 1 | 27.1/59.1/81.2 | 14222.9/25415.8/27051.0 | 2.6 | 27.0 | 4.4 | 6.38 | 84.0 | 9.8/14.0 | no | 0 | 0 | {} |
| observer | 1 | 19.1/44.3/68.5 | 196.6/295.3/18074.3 | 0.5 | 18.1 | 1.2 | 8.20 | 60.0 | 6.4/8.6 | no | 0 | 0 | {} |
| observer | 2 | 18.5/42.6/57.1 | 187.5/270.2/17507.1 | 0.4 | 17.5 | 1.1 | 8.13 | 59.0 | 7.0/8.7 | no | 0 | 0 | {} |
| a3 | 2 | 27.8/60.0/84.2 | 15413.3/27885.3/29912.8 | 3.0 | 29.9 | 4.4 | 6.43 | 84.0 | 9.7/13.8 | no | 0 | 0 | {} |
| a3 | 3 | 28.3/62.3/76.3 | 15311.2/26159.2/28109.2 | 3.0 | 28.1 | 4.4 | 6.35 | 84.0 | 11.4/14.2 | no | 0 | 0 | {} |
| observer | 3 | 18.7/40.6/51.6 | 193.1/286.6/17907.6 | 0.5 | 17.9 | 1.1 | 8.10 | 61.1 | 6.2/9.0 | no | 0 | 0 | {} |

### Sink alone, guarantee tests and errors

```json
{"arm": "none", "kind": "sink", "load_average": 2.56591796875, "pair": null, "records": 16000, "records_per_s": 2505.8162344003154, "reply_ms": {"max": 127.937, "n": 800, "p50": 27.459, "p95": 52.879}, "requests_per_s": 125.29081172001577, "test": "sink_only"}
```
```json
{"acked_batches": 20, "arm": "a3", "batches": 20, "drained": true, "duplicates": 0, "findings": {}, "kind": "guarantee", "load_average": 2.06689453125, "lost": 0, "pair": null, "planted_loss": {"caught": true, "problems": {"acked_missing": 1, "unique_delivered_count": 399}}, "problems": {}, "test": "g_sigkill"}
```
```json
{"arm": "a3", "drained": true, "duplicates": 20, "extra_copies": 20, "findings": {"duplicate_deliveries": 20}, "kind": "guarantee", "load_average": 1.9013671875, "lost": 0, "pair": null, "problems": {}, "record_id_unstable": 0, "records": 20, "redelivery_after_s": 4.199391, "test": "g_lost_reply"}
```
```json
{"arm": "a3", "claim_kept_as_data": ["b"], "drained": true, "kind": "guarantee", "load_average": 1.9013671875, "pair": null, "problems": {}, "sent": {"success:200": 1}, "stored_records": 20, "stored_under_tenants": ["a"], "test": "g_wrong_claim", "unknown_token_status": 401}
```
```json
{"arm": "a3", "drained": true, "findings": {}, "kind": "guarantee", "load_average": 1.7490234375, "on_disk_while_blocked": {"nested": 80, "other": 0}, "pair": null, "problems": {}, "sent": {"success:200": 2}, "sink_content_bytes": 142581, "sink_records": 40, "sink_records_with_nested_secret": 40, "sink_records_with_other_secret": 0, "test": "g_nested"}
```
```json
{"after_drain": {"queues": [{"data_type": "logs", "exporter": "otlp_http/a", "requests": 0.0}, {"data_type": "logs", "exporter": "otlp_http/b", "requests": 0.0}, {"data_type": "traces", "exporter": "otlp_http/a", "requests": 0.0}, {"data_type": "traces", "exporter": "otlp_http/b", "requests": 0.0}], "source": "unauthenticated /metrics; unit is requests"}, "arm": "a3", "backlog_batches": {"a": 6, "b": 2}, "blocked": {"queues": [{"data_type": "logs", "exporter": "otlp_http/a", "requests": 6.0}, {"data_type": "logs", "exporter": "otlp_http/b", "requests": 2.0}, {"data_type": "traces", "exporter": "otlp_http/a", "requests": 0.0}, {"data_type": "traces", "exporter": "otlp_http/b", "requests": 0.0}], "source": "unauthenticated /metrics; unit is requests"}, "drained": true, "findings": {}, "kind": "guarantee", "load_average": 1.7138671875, "pair": null, "problems": {}, "test": "g_visibility"}
```
```json
{"accepted_batches": 1000, "arm": "a3", "disk_when_full_mb": 68.56704, "drained": true, "duplicates": 0, "input_mb_per_batch": 0.056327048125, "kind": "guarantee", "load_average": 3.0732421875, "lost": 0, "offered_batches": 1600, "other_tenant": {"success:200": 5}, "pair": null, "problems": {}, "refused": {"unknown:503": 600}, "refused_records_delivered": 0, "retry_after": ["none"], "test": "g_full_queue"}
```
```json
{"acked_batches": 20, "arm": "observer", "batches": 20, "drained": true, "duplicates": 0, "findings": {}, "kind": "guarantee", "load_average": 2.90673828125, "lost": 0, "pair": null, "planted_loss": {"caught": true, "problems": {"acked_missing": 1, "unique_delivered_count": 399}}, "problems": {}, "test": "g_sigkill"}
```
```json
{"arm": "observer", "drained": true, "duplicates": 20, "extra_copies": 40, "findings": {"duplicate_deliveries": 20}, "kind": "guarantee", "load_average": 2.833984375, "lost": 0, "pair": null, "problems": {}, "record_id_unstable": 0, "records": 20, "redelivery_after_s": 0.066878, "test": "g_lost_reply"}
```
```json
{"arm": "observer", "claim_kept_as_data": ["b"], "drained": true, "kind": "guarantee", "load_average": 2.833984375, "pair": null, "problems": {}, "sent": {"success:200": 1}, "stored_records": 20, "stored_under_tenants": ["a"], "test": "g_wrong_claim", "unknown_token_status": 401}
```
```json
{"arm": "observer", "drained": true, "findings": {}, "kind": "guarantee", "load_average": 2.68701171875, "on_disk_while_blocked": {"nested": 0, "other": 0}, "pair": null, "problems": {}, "sent": {"success:200": 2}, "sink_content_bytes": 80656, "sink_records": 40, "sink_records_with_nested_secret": 0, "sink_records_with_other_secret": 0, "test": "g_nested"}
```
```json
{"after_drain": {"no_credential_status": 401, "source": "authenticated GET /v1/status; one tenant per credential", "tenant_a": {"logs": {"backlog_bytes": 0, "committed": 6, "completeness": "complete", "indexed": 6, "oldest_unindexed_age_s": null}, "spans": {"backlog_bytes": 0, "committed": 0, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": null}}, "tenant_b": {"logs": {"backlog_bytes": 0, "committed": 2, "completeness": "complete", "indexed": 2, "oldest_unindexed_age_s": null}, "spans": {"backlog_bytes": 0, "committed": 0, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": null}}}, "arm": "observer", "backlog_batches": {"a": 6, "b": 2}, "blocked": {"no_credential_status": 401, "source": "authenticated GET /v1/status; one tenant per credential", "tenant_a": {"logs": {"backlog_bytes": 52379, "committed": 6, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": 1}, "spans": {"backlog_bytes": 0, "committed": 0, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": null}}, "tenant_b": {"logs": {"backlog_bytes": 17443, "committed": 2, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": 1}, "spans": {"backlog_bytes": 0, "committed": 0, "completeness": "complete", "indexed": 0, "oldest_unindexed_age_s": null}}}, "drained": true, "findings": {}, "kind": "guarantee", "load_average": 2.7119140625, "pair": null, "problems": {}, "test": "g_visibility"}
```
```json
{"accepted_batches": 1195, "arm": "observer", "disk_when_full_mb": 72.617984, "drained": true, "duplicates": 0, "input_mb_per_batch": 0.056447048125, "kind": "guarantee", "load_average": 2.341796875, "lost": 0, "offered_batches": 1600, "other_tenant": {"success:200": 5}, "pair": null, "problems": {}, "refused": {"unknown:429": 405}, "refused_records_delivered": 0, "retry_after": ["1"], "test": "g_full_queue"}
```
```json
{"arm": "a1-unredacted-control", "drained": true, "kind": "guarantee", "load_average": 2.341796875, "on_disk_while_blocked": {"nested": 80, "other": 164}, "pair": null, "problems": {}, "sent": {"success:200": 2}, "sink_content_bytes": 124021, "sink_records": 40, "sink_records_with_nested_secret": 40, "sink_records_with_other_secret": 40, "test": "g_nested"}
```
```json
{"arm": "observer-unredacted-control", "drained": true, "kind": "guarantee", "load_average": 2.341796875, "on_disk_while_blocked": {"nested": 40, "other": 82}, "pair": null, "problems": {}, "sent": {"success:200": 2}, "sink_content_bytes": 130281, "sink_records": 40, "sink_records_with_nested_secret": 40, "sink_records_with_other_secret": 40, "test": "g_nested"}
```

## Outage, isolation and duplicates

Three scenarios on the S7d1 runner (`scripts/bench-b-scenarios.sh`), run on one
laptop (Apple M4, macOS), loopback, synthetic fixtures and the synthetic SQLite
sink, seed 42. These are functional results, not performance results. The
scenario code is commit `05df121bff3fad21b8a83db8fb00e42c59734a8a`; no file under
`backend/` differs from the TEST-059 head.

| Scenario | Binary | What passed |
|---|---|---|
| `outage` (TEST-058, 060) | `p1-observe`, legacy accounting, lowered byte quotas | The sink answered 503 to logs delivery. Tenant a's 7th and 8th batches got 429, tenant b's 5th and 6th got 503, and none of the four was committed. Traces of both tenants were accepted and delivered meanwhile. After the sink recovered, both tenants' live logs batches were accepted while the old backlog was still standing, and all 110 acknowledged records were stored once |
| `isolation` (TEST-058) | shipped `observer-observe` | The sink answered 503 for tenant a only. Tenant b drained both signals while tenant a had nothing indexed; a then drained. 200 records stored once |
| `lost-reply`, shipped (TEST-061) | shipped `observer-observe` | One committed logs batch and one committed traces batch lost their replies. Both were sent again: 10 records delivered twice, each with the same record ID |
| `lost-reply`, probe (TEST-061, 066) | `p1-observe`, probe accounting | The same fault. The probe learned of the commit: no record delivered twice, and the sampled attempts were released |

For each trial the oracle checks every status sample taken during it: positions
never go back, stay within what was acknowledged or delivered, and belong to the
asking tenant.

**Five consecutive runs** of the whole script were clean: each had 6 passing
trials (these four and two runner baselines) and all 5 controls rejected. No run
was dropped.

**No-fault controls.** Each scenario also runs with its expectations kept and
its fault removed, and must be `invalid`: `outage` for
`class_count_mismatch`, `fault_not_observed` and `outage_not_observed`;
`isolation` for `fault_not_observed` and `outage_not_observed`; `lost-reply` for
`fault_not_observed` and `lost_reply_disagreement`, plus `duplicate_mismatch` in
shipped mode.

**Revocation control.** `scripts/bench-b-negative.sh` had gone stale: with the
two safeguards it removed, the `auth_hold` filter of the delivery reads still
kept the revoked data back. It now removes that filter too, and passes only when
the revoke trial alone fails because tenant `a` was delivered (100 records in
the run). The revoke trial now also waits 10 s for tenant a after tenant b has
drained: a batch already sent into the blocked sink is retried only after the
5 s request timeout, so the earlier check could end before a leak showed.

### Limits of these scenarios

* The 429 and 503 come from byte quotas of 90,000 and 147,500 bytes, set through
  the benchmark driver. The shipped binary's defaults (64 MiB per tenant,
  256 MiB together) were not filled. Spec TEST-058 words the refusal as 503;
  a tenant at its own quota gets 429.
* The outage is a sink answering 503. A killed or unreachable sink, and a kill
  of Observer during an outage, were not run.
* The outage trial caps retry backoff at 200 ms (default 30 s), and delays the
  recovering sink by 300 ms per request so that live batches arrive behind a
  backlog. It says nothing about recovery time.
* The plan declares that each 429 and 503 committed nothing, so that positions
  stay checkable. A commit behind such a reply is then a violation.
* `lost-reply` loses one reply per signal. It does not repeat lost replies or
  hang a request, so it adds little to the in-process TEST-066 evidence, and the
  shipped default still frees a slot on timeout.
* TEST-061 is partial: `possible_retry` and its experiment do not exist, and
  identical genuine logs were not part of these scenarios. The owner accepted it
  as partial; the marker moves to P3.
* The crash matrix and real-store visibility are not covered. The owner accepted
  TEST-058, 060 and query visibility without every crash combination and on a
  test destination (ADR-024, g); a real store comes in P2. P1 closes without the
  [deferred crash work](#crash-and-failure-injection-coverage) (ADR-024, i),
  which is not done. D1 (#28) stays open.

## Commit truth (TEST-056)

Recorded 2026-12-25. All of these run in `scripts/check.sh`.

| Evidence | What it shows |
| --- | --- |
| `backend/ingest-log/tests/crash.rs`, `sigkill_crash_recovery` (`failpoints`) | 200 SIGKILLs, 40 seeds at each of five pause points: before insert, after insert, before commit, after commit before the reply, and during checkpoint. Every acknowledged position is recovered byte-exact and no partial request is visible |
| `backend/ingest-log/tests/fault.rs` (`failpoints`) | Injected commit and sync errors: no success is returned, and after a sync error the batch can be durable but unacknowledged |
| `backend/observe/tests/durability.rs` | HTTP 200, then SIGKILL, then reopen recovers the logs and spans batches byte-exact; empty or rejected requests commit nothing |

**Moved clause:** the kill between a detached payload write and the referencing
commit, and dangling payload references, move with TEST-063 (ADR-024, a).
Detached payloads are not implemented.

**Limits:** the kills are pause points, not interruption inside a sync call; the
receiver-side test kills only after the 200; power and disk loss are untested.

## Throughput by batch size and tenant count (TEST-057)

Recorded with no pass or fail line (ADR-024, d). One serial run on 2026-12-25,
373 s, not repeated. These are short closed-loop bursts, **not sustained rates**,
and support no capacity or parity claim.

**P1 exit decision (owner, 2026-12-25, ADR-024, j):** these labelled bursts, of
1.6 to 9.2 seconds, are accepted as P1 evidence for TEST-057. The spec row says
"sustained": no sustained rate was measured, and that wording is not passed.

**Configuration.** Source `b9b85913267eb0f84aab60ddadc183943ec19ae7` (no product
code differs from `ccf5660`). Apple M4, 10 CPUs, 16 GiB, macOS 15.6, loopback,
load average 1.8 to 2.5. Rust 1.100.0 release builds, Python 3.9.6.
`observer-observe` SHA-256 `2db013d8eb8c3f6bd03577464643956ef38584a752c571f7ecba0300c283c7e1`,
`p1-bench` `15456275928833ccde9ee946854e92fac4236c8d760ba33fe1a266defd43ca17`.
Default limits, redaction on, full capture, identity stamps, synthetic span
window, synthetic SQLite sink, seed 42, `--plain-body=true`, gzip. Four requests
in flight in total, split evenly over the tenants. 2,000 records at batch 1,
otherwise 8,000, divided over the tenants; one signal per cell.

**How to run it.** `benchmarks/ingest/p1/matrix.py` chooses the batch size and
tenant names (by setting `compare.TENANTS`) and calls the committed binaries and
`compare.py` functions:

```sh
cargo build --release --locked -p p1-bench -p observer-observe
OUT=$(mktemp -d "$PWD/benchmarks/ingest/results/t057.XXXXXX")
cc -dynamiclib -O2 -Wall -Werror -o "$OUT/synccount.dylib" benchmarks/ingest/p1/synccount.c
python3 -I benchmarks/ingest/p1/matrix.py "$PWD" "$OUT"
```

The full-sync column is not in `result.json`: it is the first native-endian
64-bit integer of each cell's `syncs.bin`. Those files were not kept with the
result, so the column below cannot be checked against the original run.

The table was measured with the driver before it was committed (SHA-256
`27752cb257bc305dd3352a8aa531957a8a8a443edeac95fd428904ee95ca7915`). The
committed file differs only in its docstring. The run was not repeated, and
`p1-bench` has since gained the opt-in sparse corpus, which this matrix does not
use. The measured `result.json`, SHA-256
`539a49d8e0932819705566fa6854083e325124818ef9d9a2cac8a75cf4db682f`, is kept
git-ignored in `benchmarks/ingest/results/t057.szxbOW/`.

Rates count acknowledged records from first send to last reply; MB/s is
uncompressed OTLP protobuf. Full syncs are for the whole Observer process,
including setup, settlement and maintenance.

| signal | batch | tenants | requests | records/s | MB/s | ACK p50/p95/p99/max, ms | burst, s | full syncs |
|---|---|---|---|---|---|---|---|---|
| logs | 1 | 1 | 2000 | 264 | 0.77 | 14.2/16.6/18.2/38.5 | 7.59 | 2538 |
| logs | 1 | 2 | 2000 | 241 | 0.71 | 14.8/23.5/29.6/47.8 | 8.29 | 2557 |
| logs | 1 | 4 | 2000 | 222 | 0.65 | 15.8/26.7/35.2/55.4 | 9.02 | 2554 |
| logs | 20 | 1 | 400 | 4,254 | 11.98 | 16.9/22.0/60.4/63.6 | 1.88 | 535 |
| logs | 20 | 2 | 400 | 3,678 | 10.36 | 19.5/31.9/62.0/63.9 | 2.17 | 541 |
| logs | 20 | 4 | 400 | 3,492 | 9.84 | 19.8/29.4/65.5/74.6 | 2.29 | 540 |
| logs | 100 | 1 | 80 | refused, all 413 | - | - | - | 14 |
| logs | 100 | 2 | 80 | refused, all 413 | - | - | - | 14 |
| logs | 100 | 4 | 80 | refused, all 413 | - | - | - | 14 |
| traces | 1 | 1 | 2000 | 270 | 0.21 | 13.8/16.5/21.2/36.6 | 7.41 | 2536 |
| traces | 1 | 2 | 2000 | 245 | 0.19 | 14.7/23.5/27.7/41.7 | 8.18 | 2549 |
| traces | 1 | 4 | 2000 | 217 | 0.17 | 15.8/27.9/36.0/45.2 | 9.22 | 2551 |
| traces | 10 | 1 | 800 | 2,622 | 1.75 | 14.5/17.5/19.2/41.6 | 3.05 | 1029 |
| traces | 10 | 2 | 800 | 2,248 | 1.50 | 15.7/26.6/29.4/50.7 | 3.56 | 1046 |
| traces | 10 | 4 | 800 | 2,056 | 1.37 | 16.6/29.2/37.3/43.3 | 3.89 | 1048 |
| traces | 20 | 1 | 400 | 5,005 | 3.30 | 15.3/18.7/21.5/39.7 | 1.6 | 520 |
| traces | 20 | 2 | 400 | 4,276 | 2.82 | 16.1/28.1/31.1/46.5 | 1.87 | 531 |
| traces | 20 | 4 | 400 | 4,033 | 2.65 | 16.8/28.3/39.4/56.8 | 1.98 | 527 |

Every accepted cell drained to the sink and reconciled with no findings. Log
batches of 100 were refused with 413 under the default decode limits, so no rate
exists for them. A 413 cell commits nothing and shows 14 full syncs, the setup
baseline.

**Not covered:** sustained load with a stable backlog, more than four tenants,
mixed signals, compaction, repeats, and Linux.

## Fidelity for logs and spans (TEST-062)

One run of `scripts/bench-b.sh` on 2026-12-25 at
`dd5ee08102af1041ef77cf93c5be1cfdc30e1928` (clean tree, seed 42, 100 records per
tenant and signal, batches of 20; no file under `backend/` differs from
`ccf5660`): exit 0. `observer-observe` SHA-256
`2db013d8eb8c3f6bd03577464643956ef38584a752c571f7ecba0300c283c7e1`, `p1-bench`
`2b2e336a27233f343de85d0fcd36f9288f93537a3807a910f49f90a82ed4a9c9`,
`result.json` `0eeef76eb13cd37c48fb6ed4a086a9b5e10904e9677e82306eeedc18c37adff4`
(`benchmarks/ingest/results/b.mNrAbQ/`, git-ignored).

The logs, spans and mixed trials delivered 200, 200 and 400 records, the
sparse-field trial 400 and the blocked-sink trial 100, each compared field by
field with the generated record and clean. The revoke trial passed by
withholding the revoked tenant's 100 records.

The base fixture covers string, boolean, integer, double, bytes, array and map
values, trace and span IDs, 32-bit flags, events including exceptions, links,
status, trace state and parents. The sparse-field trial (`--sparse-fields=true`)
adds:

* nonzero dropped attribute counts on logs, spans, events and links, and nonzero
  dropped event and link counts;
* logs with no body, severity or event name, and logs with no trace or span ID,
  flags or observed time;
* spans with no status or trace state, and spans with no events, links or flags.

**Negative control.** The same trial edits ten records in a copy of the sink
database, losing a nonzero count or inventing an absent value, and requires the
reconciler to flag exactly those ten. It did. A unit test
(`a_lost_or_invented_sparse_field_is_corruption`) repeats the check in
`scripts/check.sh`; `bench-b.sh` itself is not part of that script.

**Not covered:**

* Resource and scope dropped counts, and absent resource or scope: the fixture
  sends neither variation and the comparison omits those counts.
* Proto3 scalar fields that are unset cannot be told from zero values.
* Redaction was off (`OBSERVE_NO_REDACT`), so this is full-capture fidelity.
* Metric buckets, resets and exemplars, which are P4.

## Crash and failure-injection coverage

For the restart and recovery paths in #16. Recorded from existing tests.

**Covered in-process or with owned child processes** (in `scripts/check.sh`):

* ingest log: the SIGKILLs above, plus seeded kills during out-of-order
  settlement and attempt-intent writes (`crash.rs`), crash during schema
  migration (`migration.rs`), and injected commit and sync faults (`fault.rs`);
* consumer: real kills after intent before send, after send, after commit before
  settle, and during reconciliation, plus sink restart and settle faults
  (`attempt_restart.rs`); outage, revocation and restart replay (`consumer.rs`).

**Covered across processes, with the real Observer binary:**

* in `scripts/check.sh`: SIGKILL mid-drain with a sparse backlog
  (`d2_intra_tenant_sparse_sigkill_reopens_and_reconciles` in `consumer.rs`) and
  SIGKILL after the 200 (`durability.rs`);
* outside it: SIGKILL with the sink blocked (`bench-b.sh`, `bench-compare.sh`).

**Deferred, not run:** the scenario runner's SIGKILL, sink-restart and failpoint
trials with crash-image capture (S7d2), and the closeout plan's full fault matrix
and live cross-process mutants (S7g, S7h). The runner's remaining controls, sink
routes and outage actions are also not done. Disk-full on a real filesystem, power loss and node loss are
untested.

**What the approvals cover:** item g of ADR-024 accepts missing crash
combinations for TEST-058, TEST-060 and query visibility. No other test-specific
approval covers the rest of this matrix, apart from item i below.

**P1 exit decision (owner, 2026-12-25, ADR-024, i):** P1 closes without
crash-state (crash-image) capture, exhaustive failure combinations and
cross-process faults. The three remain deferred and not done. The evidence above
shows recovery at the listed kill and fault points only, not for every
combination, not from captured crash images and not under the deferred
cross-process faults.
