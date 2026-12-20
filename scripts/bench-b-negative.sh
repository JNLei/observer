#!/bin/sh
# P1 I3b negative control: prove the arm-B benchmark's revoke trial is
# sensitive to its own safeguards. Copy the source to a disposable dir, disable
# the two I3b safeguards (held-skip and the pre-dispatch revoke recheck),
# rebuild, run the benchmark, and assert it now FAILS (revoked data leaks to
# the sink). Loopback + synthetic fixtures only.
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

# Disable the two I3b safeguards in the disposable copy:
#   1. the held-batch skip, and
#   2. the pre-dispatch credential recheck (always treat as active).
sed -i.bak \
    -e 's/if batch.state == BatchState::Held {/if false \&\& batch.state == BatchState::Held {/' \
    -e 's/match authority.credential_active(batch.tenant, batch.credential) {/match authority.credential_active(batch.tenant, batch.credential).map(|_| true) {/' \
    "$WORK/src/backend/observe/src/consumer.rs"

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

# The benchmark must FAIL: the revoke trial must detect the leak.
if [ "$rc" -ne 0 ]; then
    echo "NEGATIVE CONTROL PASSED: safeguards removal detected (benchmark failed, rc=$rc)"
    exit 0
fi

# Even if run_b.py returned 0 (it should not), confirm the revoke trial leaked
# tenant "a" into the sink (the benchmark's own safety assertion).
leak=$(python3 - "$result_dir/result.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
rev = [t for t in d.get("trials", []) if t.get("trial") == "revoke-while-blocked"]
if not rev:
    print("no-revoke-trial"); sys.exit(0)
t = rev[0]
tenants = t.get("delivered_tenants", [])
leaked_a = any(row and row[0] == "a" for row in tenants)
print("leak" if leaked_a else "clean")
PY
)
if [ "$leak" = "leak" ]; then
    echo "NEGATIVE CONTROL PASSED: revoke trial leaked (sink committed > 0) as expected"
    exit 0
fi
echo "NEGATIVE CONTROL FAILED: benchmark reported clean despite removed safeguards (leak=$leak)" >&2
exit 1
