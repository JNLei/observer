# P2 slice 7: exploratory OpenObserve OSS peer run

**Unscored.** The same synthetic logs and spans went to Observer with the
ClickHouse candidate behind it and to OpenObserve OSS directly. This run is not
TEST-067: it has no rate search, no compaction cycle, no paired statistics, no
matched latency objective and unmatched durability. It shows no parity, no
throughput ratio and no production guarantee, and it selects nothing (G2 stays
open, ADR-020).

Related: spec §28 and §30.2, REQ-041, ADR-019, ADR-020, ADR-022,
[evaluation plan §1](evaluation-plan.md). TEST-067 and TEST-038 are NOT RUN.

## Peer artifact

The v1.3.0 GitHub release attaches only `openapi.json`, no binary. The binary
used is the `darwin-arm64` artifact of the project's own `Release` workflow.

| Item | Value |
| --- | --- |
| Source | tag `v1.3.0`, commit `ca080989783d8b70f85b97529e874ba632ecc5e2` (AGPL-3.0) |
| Workflow run | `openobserve/openobserve` run `51263552727`, attempt 1, tag push, head SHA as above, success |
| Build | `cargo build --features mimalloc --profile release-prod`, so no `enterprise` or `cloud` feature |
| Artifact | ID `17635608001`, SHA-256 `506d9eea61bed782ab7d4155ae6536d5a554c825cda1db0c0fbe7e9be0f8a075` (GitHub's record) |
| Tarball | SHA-256 `0368e5efa11d44f42187697009150ea467126a994e3a2640d9758f208295bbed` (matches the workflow's `.sha256sum` artifact) |
| Executable | SHA-256 `0f47073b4623108da65bb78516227dbce8e63868dfcd660e945feab97cbd9bae`, reports `openobserve v1.3.0`, ad-hoc signed |

`benchmarks/ingest/otlp/fetch_tools.py --only openobserve` downloads it with
`gh` and checks all three digests before making it executable. **The artifact
expires on 2027-03-23**, and downloading it needs a signed-in GitHub account.
After that date this run is reproducible only from a saved copy or a new pin.
The build was not reproduced independently. The binary ran unmodified as a
separate process and no OpenObserve code was copied.

An independent review (Claude Opus 5.6) recomputed the executable digest, found
the source commit embedded in the binary, and confirmed the OSS build type from
the running server's `/config`. It did **not** independently re-verify the
artifact or tarball digests, the workflow metadata (run, GitHub's digest record,
the `.sha256sum` artifact and cargo flags), the sign-in requirement or the expiry
date. Those rest on the implementer's record.

### Settings and their defaults

Read from the source at the pinned commit:

| Setting | Default | Used here | Observed |
| --- | --- | --- | --- |
| `ZO_WAL_FSYNC_DISABLED` | `true` | `false` in the sync arm, default otherwise | reply latency differs; fsync calls not traced |
| `ZO_INGEST_ALLOWED_UPTO` | 5 hours | default | a 4-hour-old record was accepted and a 6-hour-old one rejected in a 200 reply |
| `ZO_BLOOM_FILTER_ENABLED` | `true` | default | not observed |
| `ZO_BLOOM_FILTER_DEFAULT_FIELDS` | empty | default | not observed |
| `ZO_WAL_WRITE_QUEUE_ENABLED` | `false` | default | not observed |
| `ZO_TELEMETRY` | `true` | **`false`** | |
| `ZO_MMDB_DISABLE_DOWNLOAD` | `false` | **`true`** | |

OpenObserve also tried to fetch a model-pricing file from GitHub at startup. A
`sandbox-exec` profile refused every non-loopback connection, so it failed.
It listened on `127.0.0.1` only.

## Workload and method

- **Corpus:** the P1 generator's records (seed 42), plain log bodies of 32, 256,
  1,024 and 8,192 bytes, mixed attribute types, spans with events, links and
  status. The three planted secrets (`p1.secret`, `evt.secret`,
  `resource.canary`) were removed. Observer redacts them and OpenObserve does
  not, so keeping them would have compared different stored bytes.
- **Shape:** 2 tenants with alternating batches of 20 records. Logs, then spans.
  Each signal: 500 records/s for 60 s (30,000), then 8,000 records sent as fast as
  8 requests in flight allow. Nothing is retried. Event times are the scheduled
  send times.
- **Arms,** one at a time, fresh data directory each, order rotated over three
  trials: `observer-clickhouse` (Observer intake and ingest log, its consumer, a
  loopback sink, the P2 ClickHouse adapter, ClickHouse 26.12.7.8),
  `openobserve-sync` and `openobserve-default` (OTLP/HTTP direct, one
  organisation per tenant).
- **Correctness:** every row of each tenant is read back and compared field by
  field with what was sent.
- **Time to search:** every 25th steady batch (60 per signal per trial) is polled
  by the trace ID of its first record, 20 ms between polls, measured from send.
- **Resources:** `ps` CPU time per phase and peak resident memory sampled twice a
  second; `du` of each arm's directory at the end.
- **Machine:** Apple M4 (4 performance and 6 efficiency cores), 16 GiB,
  macOS 15.6, AC power. No CPU or memory caps, except the trial ClickHouse
  server's 4 GiB memory limit. Load average before each arm was 1.6–3.2 (1 min).

Commit measured: `ce07073413059f3043498be50ed6f604e2427211`, clean tree.
Command: `./scripts/bench-peer.sh benchmarks/ingest/results/p2-slice7/run-1`.
All nine arm runs completed. Raw reports and machine record:
[peer-openobserve/](peer-openobserve/).

## Results

Ranges are the lowest and highest of the three trials.

### Steady part, 500 records/s

All arms accepted all 30,000 records of each signal. No request was refused or
failed, and every sampled batch was found.

| Signal, arm | Reply p50 / p95 / p99, ms | Send to searchable p50 / p95 / p99, ms |
| --- | --- | --- |
| Logs, observer-clickhouse | 14.8–15.0 / 18.0–18.1 / 20.0–21.0 | 48.7–51.5 / 56.4–57.5 / 59.3–62.6 |
| Logs, openobserve-sync | 6.1–6.2 / 7.8–7.9 / 8.0–8.2 | 15.1–16.0 / 17.2–17.8 / 20.1–80.5 |
| Logs, openobserve-default | 2.6 / 2.8–2.9 / 3.1 | 11.7–11.8 / 12.4–12.6 / 13.6–20.1 |
| Spans, observer-clickhouse | 14.2–14.8 / 17.5–17.9 / 18.9–19.9 | 52.1–52.8 / 57.3–61.6 / 61.4–72.5 |
| Spans, openobserve-sync | 10.3–10.9 / 12.0–12.1 / 12.8–13.1 | 21.6–21.9 / 23.4–24.1 / 24.0–42.2 |
| Spans, openobserve-default | 3.2 / 3.5–3.6 / 4.0–4.1 | 14.0–14.5 / 15.2–15.5 / 16.0–41.5 |

With 60 samples, a trial's p99 is its maximum. The replies do not mean the same
thing: Observer replies after its log commit, before the record is searchable.

### 8,000-record burst

| Signal, arm | Records accepted | Requests refused (503) of 400 | Reply p50 / p99, ms (accepted) | First send to all accepted searchable, s |
| --- | --- | --- | --- | --- |
| Logs, observer-clickhouse | 7,400–7,500 | 25–30 | 16.9–17.9 / 39–42 | 5.46–5.67 |
| Logs, openobserve-sync | 8,000 | 0 | 15.9–16.0 / 32–36 | 0.87–0.90 |
| Logs, openobserve-default | 8,000 | 0 | 0.5 / 1.1–1.3 | 0.03 |
| Spans, observer-clickhouse | 6,760–7,020 | 49–62 | 15.0–16.1 / 25–34 | 4.92–5.31 |
| Spans, openobserve-sync | 8,000 | 0 | 31.7–35.0 / 73–78 | 1.77–1.90 |
| Spans, openobserve-default | 8,000 | 0 | 0.5 / 1.1–1.4 | 0.03–0.04 |

The Observer arm refused requests, so **its burst times cover fewer records and
are not comparable**. The sender held 8 requests in flight and Observer's default
`max_decoders` is 4, the only default intake limit below 8. That this caused the
503s is read from the code, not traced. The consumer sends one batch at a time
per tenant to the sink, which is consistent with the 5 s drain; this was not
profiled.

### Correctness

| Arm | Accepted but not searchable | Duplicate rows | Cross-tenant rows | Records identical in every field, type and precision |
| --- | --- | --- | --- | --- |
| observer-clickhouse | 0 | 0 | 0 | all accepted |
| openobserve-sync | 0 | 0 | 0 | none |
| openobserve-default | 0 | 0 | 0 | none |

The ClickHouse adapter returns its one lossless copy of each record, so its row
shows that the copy survived. It does not show that every promoted column is
typed correctly; the adapter suite checks that separately.

The Observer arm's read query also deduplicates, with
`LIMIT 1 BY time_ns, record_id, payload`, so its zero duplicate rows cannot by
itself rule out identical repeats in the table. The sink's count does that
separately: across both signals it wrote 74,520, 74,180 and 74,360 records in the
three trials, equal to the rows returned, with no sink errors.

OpenObserve's differences were the same in all trials and in both its arms:

| Signal | Lost (absent) | Changed | Same value, other type or lower precision |
| --- | --- | --- | --- |
| Logs | observed time, event name, flags, resource schema URL | none | log time cut to µs; arrays and bytes as JSON text |
| Spans | trace state, scope name and version, resource schema URL | flags returned as `1` (every value sent had low byte 1); byte attributes that are not valid UTF-8 returned as `""` (37,672 of 38,000 per trial) | numbers and booleans as text in attributes, events and `kind`; arrays as JSON text; duration cut to µs |

These are the results of OpenObserve's default OTLP mapping with no stream or
pipeline configuration. OTLP log records have no trace state. In this corpus
dropped counts were zero, link trace state was empty, link flags were 0, the
scope schema URL was empty and scopes had no attributes, so their handling was
not tested.

### Resources

CPU seconds and peak resident MiB of the server processes, steady part
(about 60 s):

| Signal, arm | CPU s | Peak MiB |
| --- | --- | --- |
| Logs, Observer + ClickHouse | 7.3–7.4 + 24.1–24.3 | 14 + 968–983 |
| Logs, openobserve-sync | 5.1 | 419–427 |
| Logs, openobserve-default | 4.5–4.6 | 419–424 |
| Spans, Observer + ClickHouse | 7.1–7.2 + 22.4–22.6 | 22–23 + 963–1,031 |
| Spans, openobserve-sync | 6.3–6.4 | 815–875 |
| Spans, openobserve-default | 5.5–5.6 | 880–906 |

The figures include answering the search probes. Idle CPU was not measured, so
none of it can be assigned to ingestion alone. The Observer process includes the
loopback sink and the adapter.

Disk at the end of an arm (both signals): observer-clickhouse 1,309–1,348 MiB,
both OpenObserve arms 36 MiB. **These are not live data sizes and must not be
compared as compression or storage cost.** A sample from the third run below
([disk-sample.txt](peer-openobserve/disk-sample.txt)) puts 663 MiB and 573 MiB in
ClickHouse's two record tables, 83 MiB in its query and part logs and 25 MiB in
Observer's state. Each table took about 1,800 inserts of 20 rows, and the run is
shorter than ClickHouse's default 8-minute retention of merged-away parts, so
those are probably most of it; active and inactive parts were not counted.
OpenObserve's default 10-minute file retention is also longer than an arm, so its
data was probably not yet rewritten into its long-term form. Neither was verified.

## Durability is not matched

| Arm | What precedes the reply | Evidence |
| --- | --- | --- |
| observer-clickhouse | Observer log commit with `synchronous=FULL` and `fullfsync` | enforced at log startup (P1) |
| then ClickHouse | `fsync_after_insert` and related settings, `async_insert=0` | configured, **unproven** on macOS |
| openobserve-sync | WAL flush and `sync_data`, which Rust maps to `F_FULLFSYNC` on macOS | source reading; not traced |
| openobserve-default | WAL write through a 16 KiB user-space buffer, not flushed or synced | source reading; kill behaviour not tested |

No process was killed and no power was cut in this run. Later OpenObserve file
writes were not examined.

## Limits

- One laptop, loopback, no resource isolation, one 60 s rate, warm caches.
- No compaction cycle, retention, query mix, aggregate or cold read.
- The rate is far below any stack's ceiling and was not searched for.
- The load generator, search probes and, in the Observer arm, the ClickHouse
  harness share the machine with the servers.
- The sender is this runner's own, not the P1 `gen` command that the design named,
  which sends only bearer credentials. It uses the same record generator.
- The ClickHouse adapter and sink are trial code. Nothing is wired into
  production Observer; M3 authorization remains a prerequisite for integration.
- OpenObserve ran with its root account for both tenants. Organisation separation
  held for these reads, which is not an authorization test.

Two further runs at the same commit were made to sample disk use. Neither is in
the tables, and their reports are only in the ignored results folder.

- **Second run,** one full three-arm trial. Many figures fall within the ranges
  above and others fall outside, mostly by less than 10%. The larger departures
  are OpenObserve default burst reply p99 (2.64 ms for logs against 1.1–1.3, and
  4.23 ms for spans against 1.1–1.4), Observer log search p99 (76.9 ms against
  59.3–62.6) and OpenObserve default spans time to all searchable (0.041 s
  against 0.035).
- **Third run,** Observer arm only: the runner was stopped once that arm's report
  was written. The disk sample comes from it.
