# ADR-024 — P1 exit criteria and the provisional owned log

**Status:** Part 1 ACCEPTED (owner approval, 2026-12-25 UTC). Part 2 PROVISIONAL
(project manager's decision, **not** an owner approval).

## Context

The v0.6 spec §31.2 gave P1 these exits: TEST-056–061, 063, 066; TEST-062 (logs,
spans); TEST-038; and a logs/spans peer run. The evidence gathered for P1
([validation-p1.md](../implementation/validation-p1.md)) is synthetic, local and
does not cover all of them. ADR-017 also leaves open whether the owned ingest
log is kept after the TEST-059 comparison.

## Part 1 — Exit criteria changes (owner approved)

| | Change | IDs | Where the requirement goes |
| --- | --- | --- | --- |
| a | Separate storage for large payloads moves out of P1 | TEST-063 | Still required before large agent payloads |
| b | The Rust versus Go trial moves to P2 (destination superseded, see [amendment](#amendment-test-038-moves-to-p6)) | TEST-038 | P2, superseded by P6 |
| c | The comparison with other log and trace products moves to P2; provisional peer measurements drop from P1 | logs/spans peer run | P2, with its provisional peer version and baseline pin |
| d | Throughput is recorded with no pass or fail line until a product to compare against is chosen | TEST-057 | Pass line returns with the chosen product |
| e | Duplicate handling is accepted as partial: no `possible_retry` marker | TEST-061 | Marker in P3 |
| f | Recovery of stuck send slots is accepted on test evidence; the default setup does not do it | TEST-066 | Default behaviour unchanged |
| g | Outage, progress-tracking and search-visibility checks are accepted against a test destination, without every crash combination | TEST-058, TEST-060; query visibility | A real store comes in P2 |
| h | The D1 speed test stays a gate, decided case by case on failure | D1 | Cause unknown; [#28](https://github.com/JNLei/observer/issues/28) stays open |
| i | P1 closes without three deferred crash test sets: crash-state (crash-image) capture, exhaustive failure combinations and cross-process faults | #16 crash and failure-injection coverage | Deferred, not done |
| j | Labelled short throughput bursts are accepted as P1 evidence in place of the sustained rate the row asks for | TEST-057 | The sustained rate is not measured and not passed |

Rows i and j were approved on 2026-12-25 (Item 5 e1047).

**Limits of i.** Existing tests kill at chosen pause points in append,
checkpoint, settlement, attempt intents and migration, inject commit, sync and
settle faults, kill the consumer around send and settle, and kill the real
Observer binary after a 200, mid-drain and with the sink blocked
([detail](../implementation/validation-p1.md#crash-and-failure-injection-coverage)).
They do not capture crash images, try failure combinations exhaustively or run
the deferred cross-process fault set (S7d2, S7g, S7h). No kill lands inside a
sync call; real disk-full, power loss and node loss are untested.

**Limits of j.** One serial run of 1.6 to 9.2 second closed-loop bursts, on one
macOS laptop with a synthetic sink. It is not a sustained throughput, a capacity
figure or a parity claim against any product, and the Section 13 word
"sustained" is not satisfied by it.

These decisions themselves change no test, threshold, script or product code.
The same change set also adds test and benchmark code for the TEST-057 and
TEST-062 records. Accepting a test as partial does not mean its full spec wording
passed.

## Amendment: TEST-038 moves to P6

**Status:** ACCEPTED (owner approval e1814).

Full TEST-038 moves from P2 to P6 and is a P6 exit. This supersedes the P2
destination in row b; row b remains as the record of the P1-to-P2 transfer. The
complete TEST-038 contract (spec Sections 13 and 24.2) and its M2 linkage are
unchanged, including that it precedes broad language commitment. TEST-038 is
open (NOT RUN). No threshold is set and no comparison is started here.

## Part 2 — Keep the owned log, provisionally (project manager)

**Decision:** keep the owned ingest log for now. The plan's decision rule (spec
§27.1, §30.4; ADR-017) drops it if the Collector-direct path gives equal
guarantees at equal or lower cost. The TEST-059 comparison did not show that.

The spec words the rule two ways: §27.1 says "lower cost", while §30.4 and
validation-p1.md say "equal or lower cost". This record uses the latter, which
drops the log more readily. The difference is not resolved here.

**Evidence** ([validation-p1.md](../implementation/validation-p1.md#what-the-evidence-shows)):

* The Collector arm as run stored and delivered a nested secret; Observer did
  not. One more built-in processor removes the leak but flattens the attribute
  structure, and the cost of that configuration was not measured.
* Full-queue responses, backlog reporting, live delay behind a backlog and the
  largest accepted span batch also differed.
* Cost was mixed. The Collector used less CPU and less disk while healthy, and
  more memory, latency and full disk syncs.

**Limits:** one shared macOS laptop, loopback, a synthetic SQLite sink, one seed,
short trials; Linux not run; process crash only. Observer's backlog figures
depend on when the sink recovers. This supports no parity or capacity claim, and
it does not show that the owned log is worth its cost in general.

**Revisit** when a real store exists in P2. ADR-017 stays PROPOSED, and G1a and
G1b stay open.

## Consequences

* P1 exits on: TEST-056, 057 (recorded as bursts, j), 058 (g), 059, 060 (g),
  061 (e), 066 (f), and TEST-062 for logs and spans, without the deferred crash
  test sets (i). This record does not mark P1
  complete.
* Spec §31.2 is updated. Other spec text is unchanged and, for P1, is read with
  this record: the Section 13 TEST-057 row (pinned peer target), TEST-058 row
  (503; a tenant at its own quota gets 429), TEST-061 row (ambiguity flagged)
  and the §31.3 G1a default ("SQLite until TEST-057 fails", which cannot trigger
  while TEST-057 has no pass line).
