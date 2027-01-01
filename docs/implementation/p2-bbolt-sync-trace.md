# P2 exploratory trial: bbolt sync-before-acknowledgement trace

Date: 2026-12-31. **Exploratory only.** One transaction, one traced build, one
guest. It selects no engine or language, changes no gate, ADR or roadmap item,
and closes neither TEST-011 nor G2.
[ADR-020](../adr/ADR-020-storage-candidate-gate.md) stays PROPOSED. In
[ADR-025](../adr/ADR-025-g2-engine-decision.md) the gate split is ACCEPTED and
the engine choices stay PROPOSED.

References: REQ-026, REQ-029, REQ-041 (context only). Partial input to item 1 of
the process-crash bar in the [bbolt trial](p2-bbolt-trial.md).

## Result

**The one live trace shows both syncs succeeding before the acknowledgement,
with every page the transaction added written before the first of them. That
PASS is an offline re-analysis: the checker was corrected twice after the
trace.** No second trace was taken, and the trace and receipt bytes are the same
in all three runs.

| Run of the checker | Verdict |
| --- | --- |
| `4ca58cf`, in the guest, right after the trace | REJECT: `the first database call is not its open` |
| `2430412`, on the host | PASS, 10 of 10 damaged copies rejected. **Not enough proof:** see the second defect |
| `9ad4d19`, on the host | PASS, 16 of 16 damaged copies rejected |

**First defect.** It counted `execve` as a database call, because the `-db`
argument names the file, and the synthetic fixture passed no arguments. The fix
excludes `execve` from that one list; the process check still requires exactly
one, first and successful.

**Second defect, found by independent review.** It asked only for some in-range
data write holding the batch ID, so it passed this trace with the root, the
freelist or a leaf write deleted. It now rebuilds the previous and the new
transaction's tree and freelist from the `pwrite64` buffers in the trace. A new
page is read only from the target's own writes. The data writes must be exactly
the page runs that are new, each once, and none may be a page the previous
transaction still uses. In both transactions every page below the high water
mark must be reachable or free, and not both. Here the new runs are pages 44 and
45 (leaves), 48 (root) and 49 (freelist). Six of the 16 damaged copies delete one
of them, or all but one that holds the batch ID; `2430412` accepts all six.

Order in the trace, all on one thread (line numbers in the raw trace):

| Step | Lines |
| --- | --- |
| Target `POST /write` read from accepted socket, fd 8 | 822, 824 |
| `mid-transaction`, `before-commit` markers | 830–839 |
| Four 4,096-byte data `pwrite64`s to database fd 4: pages 44, 45, 48, 49. Page 45 holds the bare batch ID, page 44 holds it inside `row-<batch>` record IDs | 842–853 |
| `fdatasync` returns 0 | 856, 860 |
| Meta page `pwrite64`, 4,096 bytes at offset 0, transaction 6 | 862 |
| `fdatasync` returns 0 | 865, 868 |
| `on-commit` (`tx.OnCommit`), then `after-commit` (`Update` returned nil) | 871–874 |
| First response write on that socket: 200, `{"replayed":false}` | 876, 878 |

The database kept one descriptor, one inode and 262,144 bytes across the write.
`/ready` reported `no_sync`, `no_grow_sync` and `no_freelist_sync` false and
4,096-byte pages. All five threads have an exit line.

Hashes, environment, the traced command and the mutant results are in the
[sanitized receipt](p2-bbolt/sync-trace-receipt.json). The raw trace, receipt,
database, mutants and all three reports are kept outside git by the operator.

## What ran

- Build: on a macOS arm64 host, the existing Go 1.27.4, offline, after
  `go mod verify`, cross-compiled to linux/arm64 with `-tags acktrace`. The guest
  has no Go toolchain. Only the binary, the driver, the checker and its test were
  copied in, and their SHA-256 values matched there.
- Guest: an existing Lima 2.3.2 VZ machine, plain mode, no host mounts; Debian 13
  arm64, kernel 6.12.122, ext4, strace 6.13 as an ordinary user (`ptrace_scope`
  0, unchanged). Stopped afterwards.
- One untraced rehearsal, then one trace. The warm-up is fixed in
  [the driver](../../benchmarks/storage/bbolt/acktrace/drive.py): four writes,
  the first of 150 KiB, so that the target write needs no file growth.
- Before the trace: the nine checker tests on synthetic traces on host and guest,
  and the Go tests with no tag, `failpoints`, `acktrace` and both, on the host.
- After review: the checker now has 13 tests, with real page headers in the
  synthetic fixture. They ran on the host only; the guest was not started again.
  The traced binary and the driver are unchanged.

The `acktrace` tag adds one `write(2)` per marker. Without it, `traceCommit` is
empty and `failpoint` behaves as before.

## Limits

- It shows the system calls one build made, in order, and their results. It is
  **not evidence that data reached stable media**: the disk is virtual, and
  nothing about host, kernel or power loss was tested.
- No crash, kill or failed-sync injection. The damaged copies test the checker,
  not the store.
- Linux `fdatasync` only. macOS `F_FULLFSYNC`, where the recorded trial ran, was
  not traced.
- The page rule reads bbolt v1.4.3's layout for what this benchmark writes. It
  checks which pages were written and how they refer to each other, not that
  keys and values are right, and it does not verify the meta checksum.
- The checker was corrected after the trace was seen. Both corrections are in
  git with the rejection they answer.
- One sequential write with no growth. File growth, replayed batches, concurrent
  requests and larger transactions were not examined.
- The traced binary is a tagged cross-compiled build, not the one whose results
  the trial records.
- Order is the order of lines in strace's output, which is sound for events that
  one causes the next, as here.

## Run it

Checker tests, anywhere with Python 3.9 or later:

```sh
python3 -m unittest discover -s benchmarks/storage/bbolt/acktrace
```

A trace needs Linux, strace and an ext4 directory under `$HOME`. Build the
binary, put it with `drive.py` and `check.py` in one directory on that machine,
and run the rest there. `drive.py` allows one traced attempt per parent
directory.

```sh
(cd benchmarks/storage/bbolt &&
  GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -mod=readonly -trimpath \
    -tags acktrace -o <dir>/bbolt-trial-acktrace .)

mkdir ~/acktrace
python3 drive.py rehearsal ./bbolt-trial-acktrace ~/acktrace/rehearsal
python3 drive.py trace     ./bbolt-trial-acktrace ~/acktrace/live
python3 check.py ~/acktrace/live/trace.strace ~/acktrace/live/receipt.json \
  --mutants ~/acktrace/live/mutants
```

`drive.py` takes an optional last argument, `logs` (the default) or `spans`,
used by both the warm-up and the target, and puts it in the receipt. `check.py`
rejects a trace unless the target request's signal and the receipt's are both
`logs` or `spans` and agree, and reports the request's as `signal`. A receipt
without the key is read as `logs`: the argument was added after the trace above,
which used logs and the driver at `4ca58cf`. No spans trace has been taken. A
spans trace needs its own parent directory, and the lock is the only thing that
limits attempts.

Neither the tagged build nor these tests are part of CI.
