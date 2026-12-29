# P2 logs and spans: durability and license decision brief

Date: 2026-12-29. **Two choices for the owner; neither is answered.** No engine
is selected, ADR-020 and [ADR-025](../adr/ADR-025-g2-engine-decision.md) stay
PROPOSED, and G2 and P2 stay open. This brief changes no gate, exit or roadmap
item, and records no new run. It is not legal advice or license clearance.

Scope: P2 Item 14, [issue #18](https://github.com/JNLei/observer/issues/18);
REQ-026, REQ-029, REQ-041; spec §27.4 (PROPOSED); TEST-011 (partial). It adds to
follow-ups F4 and F7 of the
[G2 evidence pack](p2-g2-evidence.md#follow-ups).

## What the process-crash trial showed

This section covers the 12-round trial alone, which exercised no concurrent
writers, no kill during a write and no Observer recovery. Other merged evidence
for bounded cases [follows it](#other-merged-crash-evidence).

Sources: [Item 13 report](p2-process-crash.md),
[report.json](p2-process-crash/report.json),
[harness](../../benchmarks/storage/src/process_crash.rs) and
[script](../../scripts/bench-crash.sh), as merged in
[PR #64](https://github.com/JNLei/observer/pull/64) (`c37af02`;
[post-merge CI](https://github.com/JNLei/observer/actions/runs/52188370582)
passed; CI does not run the trial). The run was at `d13766a`, once, on one macOS
arm64 machine; `benchmarks/` and `scripts/` are identical at `c37af02`.

Each round started a store on an empty directory, made four serial 20-row writes
through the trial adapter (two tenants), sent SIGKILL after the fourth success,
restarted on the same data and read before writing anything.

| Arm (3 rounds each) | "Acknowledged" means | Settings in the run | Recovered |
| --- | --- | --- | --- |
| ClickHouse logs; ClickHouse spans | HTTP `INSERT` answered as success | Writer `async_insert=0`; MergeTree with `fsync_after_insert`, `fsync_part_directory`, `min_rows_to_fsync_after_merge`, `min_compressed_bytes_to_fsync_after_merge` all 1 | 240/240 each |
| Loki logs | push answered 204 | [Config](../../benchmarks/storage/loki.yaml): one replica, filesystem, WAL enabled, `flush_on_shutdown: false`; no sync-before-reply setting configured | 240/240 |
| VictoriaTraces spans | OTLP insert answered 200 empty, **then** the trial-only barrier: force flush, snapshot of each written day, snapshot removal, read-back | Retention 7d, `GOMAXPROCS=2`; no flush interval or sync setting configured or recorded | 240/240 |

Reconciled from the per-trial records: 12 trials x 80 = **960 rows acknowledged
and 960 verified before any retry**, with 960 ID reads, 960 raw range rows, 24
range reads and 540 trace reads (80 per logs round, 10 per spans round). Every
trial is `killed` and `recovered` with no failure. No cross-tenant row was
observed. That rests on the harness's checks: the report holds counts, not rows.

**The VictoriaTraces 200 is not an acknowledgement on its own.** A plain insert
answered 200 without the barrier did not survive a kill: **74,457 of 74,457
acknowledged spans were missing** over 30 kills with 12 writers
([evidence pack](p2-g2-evidence.md#spans)). Every VictoriaTraces success in this
brief includes the barrier.

**ClickHouse syncs.** The harness checked the four table settings and the
writer's `async_insert`, and one separate probe insert per signal, made after
the recovery reads, recorded 11 file and 3 directory sync events. This shows
that syncs were requested during an insert. It does not show which files they
covered, that they finished before the reply, or that data reached stable media.
The adapter itself declares that macOS `fsync` may leave data in the drive cache.
Loki and VictoriaTraces sync events were not observed.

## Other merged crash evidence

These are earlier recorded runs, not rerun here. Each is bounded, and none
traced sync order or cut power.

- **ClickHouse adapter, kills with inserts in flight:** the
  [`crash_retry` proofs](../../benchmarks/storage/src/clickhouse_proofs.rs) run 12
  writers, SIGKILL the server, retry every unacknowledged batch and require every
  acknowledged and retried batch to be whole. The
  [recorded run](test-064-clickhouse-layouts.md#7-added-to-scriptsbench-storagesh)
  passed 9 of 9 proofs; for the two-day variant it reports 60 kills, 670
  unacknowledged inserts written again and no batch other than whole.
- **ClickHouse layout tables, not the adapter's table:**
  [kills with 4 writers](test-064-clickhouse-layouts.md#6-kills-while-batches-crossed-midnight)
  left every acknowledged batch whole. Under daily partitions some
  *unacknowledged* batches were half-stored until retried.
- **VictoriaTraces adapter with the barrier:** the
  [kill-during-insert proof](../../benchmarks/storage/src/victoriatraces_proofs.rs)
  uses 4 writers, requires at least 30 kills and no acknowledged or retried
  write lost. The
  [recorded run](p2-real-store-recovery.md#shared-suites) passed 7 of 7 proofs.
- **Loki:** no kill-during-write evidence was found.
- **Observer intake, ingest log and consumer, all four cases:** the
  [recovery runs](p2-real-store-recovery.md) sent OTLP through them to the trial
  adapters by way of a benchmark shim. Indexed positions held during a store
  outage, and rows matched after a store restart and explicit same-ID replay.
  VictoriaTraces showed none of the two rows of the interrupted barrier until
  replay. Batches held two records, on one node, with no Observer or shim restart
  ([bounds](p2-g2-evidence.md#recovery-evidence-is-bounded)).

**Still not an Observer guarantee.** The 12-round trial bypassed Observer, and
the recovery runs are bounded trials without production integration or M3
authorization. Under the PROPOSED design, Observer's reply to a source depends on
its ingest log (spec §27.4). The current log
[deletes a batch once it is settled as accepted](../../backend/ingest-log/src/lib.rs),
unless it is under an authority hold. A store that loses rows after that cannot
have them replayed from the log in the ordinary case.

**Open for every candidate:** host, kernel, power and disk failure; sync before
reply; kills aimed at merge, flush or compaction; sustained volume and backlog;
replication and node loss (G1b); Linux.

## Upstream statements

From the project's Research brief (request `msg_89aed5c1233e`, answer
`msg_260e29fe9dc2`; primary sources through 2026-12-29). They were not fetched
again here. The two documentation pages are rolling, not tied to the pins.

- [ClickHouse](https://clickhouse.com/docs/reference/settings/merge-tree-settings/fsync):
  describes `fsync_after_insert` and `fsync_part_directory`, both default 0. The
  trial set both to 1.
- [VictoriaTraces](https://docs.victoriametrics.com/victoriatraces/): describes
  periodic flushing of in-memory data (default 5s, minimum 1s). That does not
  establish persistence at each acknowledgement.
- Loki: acknowledgement behaviour was not re-verified.
- Host or power-loss durability is **unverified for every candidate**.

## Choice 1: MVP durability bar

Proposed bar for a logs or spans store, on a declared single-node target:

1. A success the consumer can checkpoint on is returned only after the store has
   synced that data, shown by an ordered trace and not by settings alone.
2. No acknowledged row is lost or crosses tenants after process kills, including
   kills under concurrent load and during merge, flush or compaction.
3. The write path is one usable for real ingestion (the VictoriaTraces barrier
   is not), and the published failure scope names what is not covered.

**No candidate has been shown to meet this.** Meeting it would not select one.

Both options below share items 1 to 3 and differ only in failure scope. Both
are forms of option (a) of
[F4](p2-g2-evidence.md#follow-ups) (demonstrated sync-before-ack and a declared
failure scope): item 1 and the declared scope in item 3 match it, while item 2
and the usable write path are added by this brief. F4 option (b), accepting
"configured, unverified" with the scope written down, would drop item 1; the
owner can still choose it, and it is not recommended here.

**Question: must the MVP also survive host or power loss?**

| Option | Consequence | Evidence needed beyond items 1 to 3 |
| --- | --- | --- |
| **A. Not required (recommended)** | Host and power loss are stated as unprotected; no claim of zero data loss | None |
| **B. Required** | A selection waits for target-hardware evidence | Declared OS, filesystem, disk and write-cache policy; ordered file and directory syncs before each reply; repeated abrupt host or power cuts under load, including merge and flush; the same loss and tenant checks, with a control that shows loss is detected |

A is recommended to keep the MVP claim to what can be tested without destructive
hardware work. It accepts that a power cut may lose acknowledged data: the
ingest log ordinarily no longer holds a batch the store accepted. Neither option
covers node or disk loss. No test is authorized or run by this brief.

## License findings

The tagged license files match the version pins by version number:

| Store | Pin ([fetch_tools.py](../../benchmarks/ingest/otlp/fetch_tools.py)) | Tagged license |
| --- | --- | --- |
| ClickHouse | 26.12.7.8 | [Apache-2.0](https://raw.githubusercontent.com/ClickHouse/ClickHouse/v26.12.7.8-stable/LICENSE) |
| VictoriaTraces | 0.13.0 | [Apache-2.0](https://raw.githubusercontent.com/VictoriaMetrics/VictoriaTraces/v0.13.0/LICENSE) |
| Loki | 3.7.10 | [AGPL v3](https://raw.githubusercontent.com/grafana/loki/v3.7.10/LICENSE); "only" or "or later" unresolved |

**Gap:** this is evidence about tagged source, not about the pinned artifacts.
Matching digests and version output identify the files that ran; they do not show
their contents' terms. No release bill of materials, dependency license, NOTICE
file, exemption, edition or additional distribution term was verified.
OpenObserve (peer only) is not covered here.

**Running is not distributing.** The summary below is of the license texts; how
they apply to a real Observer deployment or package has not been analysed.

- **Operator-managed services:** the operator obtains unmodified, independent
  stores from their own suppliers and runs them, and Observer supplies none of
  their artifacts. Apache section 4
  conditions attach to reproducing and distributing, not to running. AGPL
  permits running the unmodified program (section 2).
- **Distribution, including separate binaries in an Observer bundle** (archive,
  image or installer):
  - *Apache section 4:* give recipients the license; mark modified files as
    changed; in distributed source of derivative works, retain copyright,
    patent, trademark and attribution notices; if the work has a NOTICE file,
    include its applicable attribution notices.
  - *AGPL section 5* (conveying modified source): mark the changes with a date,
    state the license, license the whole modified work under AGPL, and keep
    Appropriate Legal Notices in interactive interfaces as the section requires.
  - *AGPL section 6* (conveying object code, **even unmodified**): provide the
    Corresponding Source by one of the methods the section allows.
  - *Aggregation:* placing a separate, independent work beside an AGPL program in
    an aggregate does not by itself put that work under AGPL. Whether a given
    bundle or integration is an aggregate depends on how the parts are combined.
    It does not remove Loki's own section 6 duties.
- **Network use:** *AGPL section 13* is triggered when the program is **modified**
  and users interact with that modified version remotely over a network; they
  must be offered its Corresponding Source. It can apply without distribution.

## Choice 2: how stores reach a deployment

| Option | Consequence |
| --- | --- |
| **A. External, operator-managed services (recommended)** | Operators obtain store artifacts from their own suppliers. Observer documents supported versions and settings and supplies no store binary or image. Operators carry installation and upkeep |
| **B. Observer supplies store artifacts** | Simpler installation; Observer becomes a distributor of each artifact it supplies, such as one bundled in an archive, image or installer |

The test is who actually supplies the artifact, not the packaging format. An
installer or chart that downloads or references store artifacts is not settled by
this choice: refer the concrete arrangement to artifact and distribution review.

Under either option, before **anything** is distributed that includes, or is
derived from, third-party code, audit the exact artifacts: artifact and
dependency bill of materials, license and NOTICE files, modifications, and any
source obligations. Modifying a store reopens this choice. A does not clear
Observer's own dependencies, and the project license stays deferred (ADR-015).
This choice selects no engine and does not decide the F7 review scope.

## Unchanged

M3 authorization remains a prerequisite for production integration. Metrics
evidence is planned in P4 and nothing here covers metrics. Engine choices remain
deferred.
