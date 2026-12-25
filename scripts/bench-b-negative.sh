#!/bin/sh
# P1 I3b negative control: prove the arm-B benchmark's revoke trial is
# sensitive to its own safeguards. Copy the source to a disposable dir, disable
# every safeguard that keeps a revoked tenant's committed batches from the sink,
# rebuild, run the benchmark, and require that it fails because that tenant's
# data was delivered, naming the tenant. Any other failure (a build error, a
# timeout, another trial failing) fails the control. Loopback + synthetic
# fixtures only.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"

WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

rsync -a \
    --exclude target \
    --exclude .git \
    --exclude benchmarks/ingest/results \
    "$ROOT/" "$WORK/src/"

# $1 file, $2 sed address and substitution. A mutation that no longer matches
# the source would leave the control proving nothing.
mutate() {
    cp "$1" "$1.orig"
    sed "$2" "$1.orig" >"$1"
    if cmp -s "$1" "$1.orig"; then
        echo "NEGATIVE CONTROL FAILED: stale mutation of $1: $2" >&2
        exit 1
    fi
    rm "$1.orig"
}

# Disable, in the disposable copy:
#   1. the held-batch skip,
#   2. the pre-dispatch credential recheck (always treat as active),
#   3. and 4. the `auth_hold` filter of both reads that pick work to send. The
#      revoke still marks the batches held, so the trial reaches its delivery.
CONSUMER="$WORK/src/backend/observe/src/consumer.rs"
LOG="$WORK/src/backend/ingest-log/src/sqlite.rs"
mutate "$CONSUMER" 's/if batch.state == BatchState::Held {/if false \&\& batch.state == BatchState::Held {/'
mutate "$CONSUMER" 's/match authority.credential_active(batch.tenant, batch.credential) {/match authority.credential_active(batch.tenant, batch.credential).map(|_| true) {/'
mutate "$LOG" '/^const READ_OPEN_SQL/,/;$/s/ AND auth_hold = 0//'
mutate "$LOG" '/^const OPEN_TENANTS_SQL/,/;$/s/ AND auth_hold = 0//'

export CARGO_TARGET_DIR="$WORK/target"
cd "$WORK/src"
cargo build --release --locked -p observer-observe -p p1-bench

result_dir=$(mktemp -d "$WORK/results.XXXXXX")
set +e
python3 "$WORK/src/benchmarks/ingest/p1/run_b.py" \
    --observe "$WORK/target/release/observer-observe" \
    --bin "$WORK/target/release/p1-bench" \
    --out "$result_dir" --seed 42 --records 100 --batch 20
rc=$?
set -e

# It must fail, in the revoke trial alone, on the delivery of tenant "a".
python3 -I - "$result_dir/result.json" "$rc" <<'PY'
import json, sys
path, rc = sys.argv[1], int(sys.argv[2])


def require(ok, why):
    if not ok:
        sys.exit("NEGATIVE CONTROL FAILED: " + why)


require(rc == 1, "benchmark exit %s, not 1" % rc)
trials = json.load(open(path))["trials"]
revoke = [t for t in trials if t["trial"] == "revoke-while-blocked"]
require(len(revoke) == 1, "no revoke trial")
others = [t for t in trials if t["trial"] != "revoke-while-blocked"]
require(others and all(t.get("ok") is True for t in others),
        "another trial failed")
[revoke] = revoke
leaked = [(t, n) for t, n in revoke.get("delivered_tenants", ()) if t == "a"]
error = revoke.get("error", "")
require(revoke.get("ok") is not True and leaked
        and error.startswith("AssertionError(")
        and "revoked tenant a leaked" in error,
        "no leak of tenant a: " + error)
print("NEGATIVE CONTROL PASSED: revoked tenant %s leaked %s records to the sink"
      % leaked[0])
PY
