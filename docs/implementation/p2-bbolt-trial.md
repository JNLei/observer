# P2 exploratory trial: bbolt for logs and spans

Date: 2026-12-31. **Exploratory only.** It selects no engine and no language,
changes no gate, ADR or roadmap item, and closes neither TEST-011 nor G2. bbolt
is not among the [ADR-020](../adr/ADR-020-storage-candidate-gate.md) candidates.
ADR-020 and [ADR-025](../adr/ADR-025-g2-engine-decision.md) stay PROPOSED, and
physical storage selection stays deferred (ADR-A8, REQ-026).

References: REQ-026, REQ-029, REQ-041 (context); TEST-011 (partial surrogate).

## What was built

A benchmark-only [Go process](../../benchmarks/storage/bbolt/) keeps one bbolt
file and serves four fixed routes on a Unix socket. A
[Rust adapter](../../benchmarks/storage/src/bbolt.rs) puts it behind the
[adapter contract](../../benchmarks/storage/src/contract.rs), so the shared suite
and its negative controls run unchanged. No product code changed. No Rust
dependency was added.

| Layout, inside one bucket per tenant | Key |
| --- | --- |
| `batches` | batch ID → digest of the whole batch |
| `<signal>/rows` | time, record ID, payload digest → promoted columns and payload |
| `<signal>/trace` | trace ID, time, record ID, payload digest → row key |
| `<signal>/id` | record ID, time, payload digest → row key |

- One `db.Update` holds a batch's rows, both indexes and its marker. The reply
  is sent only after `Update` returns without error; a failed commit ends the
  process.
- A batch ID sent again with the same rows writes nothing and succeeds. With
  other rows, or for the other signal, it is refused (HTTP 409).
- Reads take a tenant, signal, `[start, end)` window and limit, plus a trace ID
  or record ID. No caller supplies a key, prefix or query. Reads create no
  bucket.

**Admitted settings** (the process reports the first five and the harness
refuses to run unless the three `no_*` ones are false): `NoSync=false`,
`NoGrowSync=false`, `NoFreelistSync=false`, array freelist, 16,384-byte pages;
file lock timeout 5 s; database mode 0600 in a 0700 directory, socket 0600;
`GOMAXPROCS=2`; 8 requests in flight, more are answered 503; server read and
write timeouts 10 s; 1 to 1,000 rows per batch and per page; request at most
16 MiB; page at most 11 MiB of row bytes; tenant at most 64 and record and batch
IDs at most 128 characters of `A-Za-z0-9_-`.

## Results

One recorded run on one machine at commit `38b7f8b`, with nothing uncommitted:
[provenance](p2-bbolt/provenance.txt), [summary](p2-bbolt/summary.json). All data
is synthetic. The full report and logs stay outside git.

| Check | Result |
| --- | --- |
| Shared suite, logs first | 17 pass, `durability` UNVERIFIED |
| Shared suite, spans only | 17 pass, `durability` UNVERIFIED |
| Negative controls | 9 of 9 applicable caught, in each of the two runs |
| Acknowledge, kill, reopen (3 rounds x logs, spans; 2 tenants) | 480 acknowledged, 480 verified before any write; 480 ID reads, 270 trace reads; replay of every batch recognised and added no row |
| Kills under load (4 callers: 2 tenants x 2 signals) | 30 kill rounds; 416 acknowledged batches, none missing or partial |
| Time, trace, record chain | passed for logs and spans; surrogate only |
| Go tests | 8 pass without the `failpoints` tag; 11 pass with it, and one helper for the killed child is skipped |

Across the 30 kill rounds with four callers, 120 write attempts ended without a
reply; each caller stops at its first. The harness relay outlives the store and
keeps accepting, so an attempt made after the store died also ends this way.
Before their replay, 15 of the 120 batches were stored whole, which confirms
that those reached the store. The other 105 were absent, and whether they
reached it is unknown. None was partial. Each replay's "already known" answer
matched whether the rows were there. At the end the file held 4,288 rows, which
is exactly the 536 batches of 8 written, and all 31 offline checks (bbolt's page
check plus an index check) passed.

Three counters in [summary.json](p2-bbolt/summary.json) keep the names the run
recorded, and say less than the names suggest:

- `kills_with_a_write_in_flight` (30) counts rounds in which an attempt ended
  without a reply, not kills that caught a write in the store. The runner's
  requirement of at least one such round cannot show that any kill did.
- `unacknowledged_sent_without_a_reply` (120) counts attempts that connected to
  the relay and got no reply, not writes known to have reached the store.
- `unacknowledged_never_sent` (0) counts attempts that failed before being
  handed to the relay. The relay stays up, so zero does not show that every
  attempt reached the store.

**Two gaps in the harness of that run** (since changed, see
[Later harness changes](#later-harness-changes-not-yet-run)). Under load, each of the four streams (one tenant
and signal) is compared before its own replay, but the second to fourth are
compared after earlier streams were replayed. The offline check runs before any
replay, and the acknowledged rounds compare everything before any write. The
harness also discards the killed process's exit status, so a store that had
already exited would still be counted as killed. The Go failpoint tests do
require SIGKILL.

Deterministic cases, in the Go tests: a SIGKILL inside the transaction leaves
nothing of the batch; a SIGKILL after commit and before the reply leaves it
whole, and replay adds nothing.

**The checks were shown to fail.** A test-only writer that uses one transaction
per row is killed mid-batch and reported as partial. Against the real store the
kill proof's verifier rejected a half-written batch, a missing acknowledged
batch and another tenant's rows. A removed row is caught by the offline check.
A deliberately broken Go test made the runner exit 1 (operator observation; no
saved artifact).

**Reruns** (operator observations; no saved artifact). The first run of the
runner exited 0 although `go list -m all` had failed inside its provenance step,
because that step was piped. The step was removed (it needs modules that are not
linked and were not fetched) and the pipe taken out. Counts under load differ
from run to run: an earlier run at an uncommitted tree acknowledged 253 batches.
Its results also passed.

## Against the process-crash bar

The owner adopted the proposed process-crash bar after
[PR #67](https://github.com/JNLei/observer/pull/67)
([issue #18](https://github.com/JNLei/observer/issues/18)): the three items of
[choice 1](p2-durability-license.md#choice-1-mvp-durability-bar), with host and
power loss not required. That brief still shows the question unanswered and is
not edited here. **This arm does not meet the bar.**

| Item | State here |
| --- | --- |
| 1. Success only after a sync, shown by an ordered trace | **Not met.** No trace was taken. Settings and source reading only |
| 2. No acknowledged row lost or crossing tenants after process kills, under concurrent load and during merge, flush or compaction | Observed for these bounded kills only. bbolt runs one write transaction at a time, has no background merge or flush, and no compaction was run. No kill was aimed between a commit's two syncs, and where each kill landed is unknown |
| 3. A write path usable for real ingestion, with the failure scope published | No trial-only barrier in the path. It is a trial process behind local IPC, not integrated with Observer and not measured at ingestion volume. Scope below |

## Sync path, from source

Read from the fetched sources, not observed:

- bbolt v1.4.3 writes data pages, syncs, writes the meta page and syncs again
  ([README](https://github.com/etcd-io/bbolt/blob/v1.4.3/README.md#L941-L948),
  `tx.go`). Growing the file syncs as well.
- On macOS its sync is `os.File.Sync` (`boltsync_unix.go`).
- Go 1.27.4 implements that as `fcntl(F_FULLFSYNC)`, falling back to `fsync`
  only on `ENOTSUP` (`src/internal/poll/fd_fsync_darwin.go`).

This says which calls the code makes. It is not evidence that they ran in order
before any reply, or that data reached stable media.

## Build and licenses

Go 1.27.4, installed by `scripts/fetch-go.sh`; `CGO_ENABLED=0`, `-trimpath`;
built and run on Darwin arm64. Fetched from `proxy.golang.org` with the checksum
database on:

| Module | Sum | License, copied from the fetched module |
| --- | --- | --- |
| `go.etcd.io/bbolt` v1.4.3, origin commit `68e6b96e6b74ebc396ac1aa7186c92e616960bd1` | `h1:dEadXpI6G79deX5prL3QRNP6JB8UxVkqo4UPnHaNXJo=`; go.mod `h1:tKQlpPaYCVFctUIgFKFnAlvbmB3tpy1vkTnDWohtc0E=` | [MIT](../../benchmarks/storage/bbolt/third_party/go.etcd.io/bbolt/LICENSE) |
| `golang.org/x/sys` v0.29.0 (only `unix` is linked) | `h1:TPYlXGxvx1MGTn2GiZDhnjPA9wZzZeGKHHmKhHYvgaU=` | [BSD-3-Clause](../../benchmarks/storage/bbolt/third_party/golang.org/x/sys/LICENSE) and [PATENTS](../../benchmarks/storage/bbolt/third_party/golang.org/x/sys/PATENTS) |

Neither module has a NOTICE file. The binary also contains Go's standard library.
`go.sum` lists further modules that are not linked into the binary; their
licenses were not reviewed. No binary is committed or distributed. This is not
license clearance or legal advice.

## Limits

- Store process SIGKILL only. Nothing about host, kernel, power or disk loss;
  no sync-order trace.
- One node, one process, one file, one writer. No replication. Kills under load
  are not evidence about parallel commits.
- A failed commit or sync was not injected, so that path is untested.
- No cancellation and no execution time limit; a running transaction cannot be
  stopped.
- No aggregates, attribute search, deletion, retention, compaction or space
  reclaim. File growth and performance were not measured, and no timing here
  compares engines.
- Identical rows of one tenant and signal collapse, even across batches. Batch
  markers are kept for ever.
- Socket permissions are not authorization: whoever reaches the socket can name
  any tenant. TEST-006 is not met and there is no M3 integration.
- The retrieval chain runs no agent orchestration core. **TEST-011 stays not
  met.** TEST-038 is not claimed.

## Run it

macOS arm64, offline once the toolchain and modules are present, at most ten
minutes. It is not part of CI.

```sh
mkdir -p .tools && sh scripts/fetch-go.sh
(cd benchmarks/storage/bbolt &&
  GOPROXY=https://proxy.golang.org GOMODCACHE="$PWD/../../../.tools/gomodcache" \
  ../../../.tools/go/bin/go mod download)
sh scripts/bench-bbolt.sh
```

The runner also needs the Rust dependencies already fetched. `mkdir` is there
because `fetch-go.sh` fails in a checkout that has no `.tools` directory.
`scripts/check.sh` now formats, vets, tests and builds the Go module, on Linux in
CI; that shows nothing about macOS crash behaviour.

## Later harness changes, not yet run

No run has used any of this. The results above come from the harness at
`38b7f8b`, and nothing here meets a bar, closes a gate or selects an engine.

- A kill needs a running child and counts only if SIGKILL ended it. A child that
  had already exited, or ended any other way, fails the proof.
- After each kill, before anything opens the file again, the database is copied,
  made read-only and hashed. The PID and copy are recorded.
- Under load, every batch every stream has sent is compared, and the offline
  check's row count must equal the rows of the batches read as whole, before the
  first replay. A failure there writes nothing.
- A load round is abandoned if a writer stops before the kill, the store had
  already exited, or its end is anything but a confirmed SIGKILL. The writers
  are joined or stopped, and the reason, what became of the process and every
  stream's tries of that round are recorded. If the process is known to be gone,
  the database is copied as `loadNN-abandoned.db` and hashed. Nothing is then
  checked, reopened or replayed, and no kill is counted.
- The offline check's standard error is added to `check.log` and its standard
  output replaces `check.out`, both beside the database.
- The detector controls, the acknowledged rounds (3 x logs, spans) and the 30
  load rounds run in that order and stop at the first failure.
- The load budget is 600 s, up from 120 s, because each round reads all earlier
  batches. It has not been measured.

The proofs alone, without the shared suite:

```sh
storage-bench --store bbolt --bin <bbolt-trial> --proofs-only <new directory>
```

The directory must not exist and its path is at most 80 bytes.
`<directory>-attempted` is created first and kept, so the name is refused even
after the directory is removed. `report.json`, `record/events.jsonl`, every
killed database (43 in a full pass) and every working directory stay, on failure
too. The run stops after 15 minutes. If the runner itself is killed there is no
`report.json`, only the event log.

The full run (`scripts/bench-bbolt.sh`) now also leaves its database copies and
event log behind, beside its temporary directory with the suffix `-kept`. It has
not been run since, so whether it still fits its ten minutes is unknown.

For a later Linux run, put the directory on ext4 and point `TMPDIR` at ext4 as
well: `/tmp` may be tmpfs. The report records the store binary's SHA-256, so the
tagged build of the [sync trace](p2-bbolt-sync-trace.md) can be matched to it.

Limits of a pass:

- SIGKILL of the store only, with the page cache intact. A SIGKILL from
  elsewhere just before the harness's own looks the same.
- A batch's marker cannot be read. Whether it matches its rows is learned only
  from a replay's answer, after the round's earlier replays have written. The
  offline check does not read markers.
- Under load, each round replays each stream's unanswered batches and its last
  acknowledged one, not every batch.
- The harness does not read the `ACKTRACE` lines a tagged build puts in
  `bbolt.log`; they are not evidence of anything here.
- A database copy is read-only by mode bits only. `restart_ms` of an
  acknowledged round includes the copy and the check.
- Only the load rounds keep a database when the store is found gone. An
  acknowledged round and the last kill of the load proof fail there, leaving
  the working directory without a hashed copy.
- The harness changes were tested with fakes and disposable child processes, not
  against the store.
