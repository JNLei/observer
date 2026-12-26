# P2 slice 5 — Real-store recovery and delivery positions

The benchmark sends synthetic OTLP through Observer's existing intake, owned
ingest log, consumer and status endpoint. A private loopback HTTP shim receives
the consumer's benchmark-stamped tenant and record IDs and calls the existing
P2 adapters. The trial covers ClickHouse logs and spans, Loki logs, and
VictoriaTraces spans with the existing write barrier. Each case uses a fresh
Observer state directory. The stores use isolated local data directories, and
ClickHouse runs both cases against separate signal databases in its instance.
Batches contain two records. The trial sets a 64 KiB per-tenant and 128 KiB
per-signal intake quota and bounds each recovery case to four minutes after
store startup.

The slice branch starts at TEST-064 merge
`8913442584f8d96d160112bc45917e92a61d2922`, which matched fetched
`origin/main`. The trial runs headlessly and all new code lives in the
benchmark crate.

Run `./scripts/bench-storage.sh --recovery` for the focused checks and
`./scripts/bench-storage.sh` for the shared adapter suite, negative controls and
store-specific proofs. The script emits JSON reports and executable digests
in a fresh directory under `benchmarks/ingest/results/`. Use the pinned macOS
arm64 binaries to run all four cases. The focused run does not fetch new
versions.

## Recorded focused run

On an Apple M4 with 10 cores and 16 GiB RAM, macOS 15.6 arm64,
`./scripts/bench-storage.sh --recovery` exited 0. Per-store JSON and executable
SHA-256 digests are in `benchmarks/ingest/results/storage-recovery.oSQhTk/`.
The run log is `benchmarks/ingest/results/p2-slice5/recovery-3.log`.

| Store and signal | Observed outage replies | Rows visible after the second kill, before retry | Rows visible after retry |
| --- | ---: | ---: | ---: |
| Loki logs | 9 | 2 | 2 |
| ClickHouse logs | 3 | 2 | 2 |
| ClickHouse spans | 2 | 2 | 2 |
| VictoriaTraces spans | 3 | 0 | 2 |

All four cases held the affected tenant's indexed and queryable positions
at 2 batches while batch 3 was unresolved. The other tenant reached 3.
After the explicit same-ID store retry, the affected tenant reached 4 and
both tenants had zero outstanding attempts. Final queries found 8 and 6
logical records and every cross-tenant record lookup was empty. VictoriaTraces
lost both rows from the interrupted barrier and the replay restored both.
A second successful run reproduced the before-and-after row counts. Its
reports are in `benchmarks/ingest/results/storage-recovery.iFGwAV/`, and its
log is `benchmarks/ingest/results/p2-slice5/recovery-final.log`.

The first development run exposed a probe compatibility bug in the shim.
The shim now handles the hello, legacy fence and resolution commands over
one connection. A regression test covers that sequence.

`./scripts/check.sh` exited 0 on the final code, including 39 storage crate
unit tests and 119 Python tests. See
`benchmarks/ingest/results/p2-slice5/check-final.log`. An earlier invocation
hit a connection reset in the existing Observer durability test
`error_replies_are_otlp_status_messages`. That test passed in isolation
and on both subsequent full checks.

## Shared suites

`./scripts/bench-storage.sh` produced accepted JSON reports for all stores
under `benchmarks/ingest/results/storage.HC1YoC/`.

| Store and signal | Shared checks | Applicable controls caught | Store proofs |
| --- | --- | ---: | ---: |
| Loki logs | 18 passed | 9 of 9 | — |
| ClickHouse logs | 17 passed, 1 unverified | 12 of 12 | 9 of 9 across both signals |
| ClickHouse spans | 17 passed, 1 unverified | 12 of 12 | Included above |
| VictoriaTraces spans | 18 passed | 10 of 10 | 7 of 7 |

The shell wrapper exited 2 after all three reports were accepted because I
edited a comment in the script while it was running. The complete transcript
is in `benchmarks/ingest/results/p2-slice5/shared-suite.log`. The final script
passed `sh -n scripts/bench-storage.sh`. A separate read of the JSON reports
verified all the verdicts, controls and proofs above.

## Independent review fixes

The follow-up on `1fd6df32dfaeee8574b36563ae3ef854c7ac8574` adds a
one-shot relay used only for the selected ambiguous write. It checks the
insert route and every target record ID in the outgoing body. For ClickHouse
it also checks the exact insert statement and tenant-scoped attempt ID.
The relay must receive the complete empty success reply before it closes
the adapter connection without forwarding any response. The focused
report records the witnessed HTTP status, signal, tenant, batch and
attempt. In VictoriaTraces this witnesses the raw insert response, ahead
of the trial barrier. It does not establish a sync or durability guarantee.

Once probe mode starts, every active-signal status read requires
`attempt_evidence: "probe"` and an unsigned numeric
`attempts_outstanding` for each tenant. The two open-gap checkpoints
require exact counts `[1, 0]`, including after the other tenant has
indexed its next batch. The affected tenant admits its next batch after
those checks. Before replay, a separate snapshot requires committed
positions `[4, 3]` with indexed and queryable positions still at
`[2, 3]`. Recovery requires exact counts
`[0, 0]` at the final indexed positions `[4, 3]`.

`cargo test --locked -p storage-bench recovery::` exercises the same
assertions used by the focused runner. A bounded local upstream sends a
success reply in the positive control and closes without replying in the
negative control. The latter produces an indeterminate adapter result
without a valid relay witness, which the assertion rejects. Status controls
cover missing, null, negative and nonnumeric counts, missing or wrong
probe evidence, and wrong open-gap and recovered counts.

The independent reviewer ran the full shared wrapper at `1fd6df3` with
exit 0 and verified all three reports. That run is recorded in
`benchmarks/ingest/results/p2-slice5/independent.Ni8pFA/review.md`.
This fix leaves the shared wrapper and its relay paths unchanged.

Post-commit verification transcripts are under
`benchmarks/ingest/results/p2-slice5/fix-round/`. The focused wrapper log
lists the new per-store JSON paths and the pinned executable digests.

## What the checks exercise

- Admit a batch and confirm its first read after a successful adapter write.
  SIGKILL and reap the store, verify a real query fails, and admit two more
  batches while the shim returns 503 to the consumer. Observer can acknowledge
  its own bounded log commits while each tenant's indexed position stays at the
  confirmed prefix.
- Start the store over the same directory and verify the baseline rows survived.
  Admit fresh traffic while the backlog is still pending, then release the
  shim's 503 gate. Verify both tenants catch up and the deliveries that got
  a 503 retry with identical batch IDs, record IDs and content. The backlog
  includes late event timestamps.
- Let the store receive a two-record write and verify its reply was lost in
  the one-shot recovery relay. The shim closes the downstream HTTP exchange
  and answers Observer's attempt probe with `open`. Kill and reap the store again to rule out
  remaining work from that attempt. After restart, record how many of its rows
  survived before issuing other writes. Admit later batches. The affected
  tenant's position stays at the known prefix while the other tenant drains.
  Explicitly replay the same batch and read back both exact records before
  the shim answers `committed:0`. Verify
  Observer settles the attempt and does not send the open attempt again.
- Compare the final tenant-scoped range, trace and record lookups against the
  sent IDs and typed content. The fixtures share one trace ID and forge the
  other tenant's stamp. A query scoped to one tenant must miss the other
  tenant's record IDs. Each completed case has 8 and 6 logical records in its
  two tenants. Identical physical copies can be hidden by the adapter or store.

`/v1/status` reports `queryable == indexed` only under the adapter's
visibility declaration. Independent reads check that declaration as well
as row identity. These positions describe previously confirmed progress
and can stay nonzero while the store is stopped. The shim's probe ledger is
bounded and in memory. The runner performs the fenced replay and retains the
ledger across **store** restarts. Observer and shim restart recovery is outside
this trial. Remote write work can continue after a local HTTP deadline.
The replay waits for the old single-node process to exit.

## Sync before write acknowledgement

| Store and pin | Configured behaviour and evidence |
| --- | --- |
| ClickHouse [v26.12.7.8-stable](https://github.com/ClickHouse/ClickHouse/releases/tag/v26.12.7.8-stable), Apache 2.0 | Writer profiles use `async_insert=0`. Tables enable file and part-directory fsync after insert and sync after merges. The shared proof counted 11 file and 3 directory sync events on one insert. Sync-before-ack durability remains **UNVERIFIED**. The tested process restart cannot establish power-loss durability. Native batch dedup remains disabled given the crash gap found in slice 3. |
| Loki 3.7.10 | The trial enables WAL and replay. No sync-before-reply setting or guarantee was established. A successful process restart observes recovery of these inputs. Query-time collapse can hide physical duplicates. |
| VictoriaTraces 0.13.0 | No fsync guarantee is established. Prior plain-insert controls lost acknowledged spans after process kills. The adapter's trial barrier runs force flush, per-day snapshots and snapshot cleanup, then reads the rows. Successful process restart with that barrier observes recovery of these inputs. The barrier uses local administrative endpoints and adds material write cost. Dropping the raw insert reply interrupts the barrier, so rows from that write may be absent before replay. |

## Scope and architecture

The target is P2 in spec §31.2 and phase tracker #18, with the §27.5–27.8
delivery semantics and §28.4 adapter contract. REQ-026, REQ-029 and REQ-036
cover the deferred engine choice, explicit delivery states and bounded recovery.
REQ-042–044 and ADR-017–020 provide the proposed durable log, position,
fidelity and storage trial design. These cases add
real-store evidence to parts of TEST-058, TEST-060 and TEST-061. They do not
exercise quota exhaustion, sustained weighted recovery, arbitrary reordering
or dispositions, producer retry heuristics, node loss, or power failure.

The adapter-level TEST-011 evidence is qualified as before. Logs have
ClickHouse and Loki, with ClickHouse durability unverified. Spans have
ClickHouse and VictoriaTraces, with VictoriaTraces relying on the trial-only
barrier. Agent orchestration substitution remains untested. M3 authorization
remains a prerequisite for production integration. G2 remains an owner
decision and no ADR change is proposed.
