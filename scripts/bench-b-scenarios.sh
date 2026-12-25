#!/bin/sh
# P1 S7d1 scenario runner: release builds, every non-planted scenario, then the
# planted negative controls. A control only shows that the checker rejects what
# it must: it is run by name and never counted as a passing result. Loopback and
# synthetic fixtures only; no TEST, performance or parity claim.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
RESULTS="$ROOT/benchmarks/ingest/results"
mkdir -p "$RESULTS"

cargo build --release --locked -p p1-bench -p observer-observe -p p1-observe

# $1 scenario. Sets `out` and `rc`.
run() {
    out=$(mktemp -d "$RESULTS/s.XXXXXX")
    rc=0
    python3 benchmarks/ingest/p1/run_b.py \
        --observe "$ROOT/target/release/observer-observe" \
        --bin "$ROOT/target/release/p1-bench" \
        --driver "$ROOT/target/release/p1-observe" \
        --out "$out" --seed 42 --scenario "$1" || rc=$?
}

# $1 control, $2 exit code, $3 trial status, $4 the one reason. The exit code,
# the status and the exact reason set must all match.
control() {
    run "$1"
    python3 -I - "$out/result.json" "$rc" "$2" "$3" "$4" <<'PY'
import json, sys
path, rc, want_rc, status, reason = sys.argv[1:]
result = json.load(open(path))
assert int(rc) == int(want_rc) == result["exit_code"], (rc, result["exit_code"])
assert result["failed"] is True
[trial] = result["trials"]
assert trial["status"] == status and trial["ok"] is False, trial["status"]
assert trial["claims"]
for claim in trial["claims"]:
    assert (claim["status"], claim["reasons"]) == (status, [reason]), claim
if status == "unsupported":
    assert trial["processes"] == [] and trial["dir"] is None
else:
    assert trial["contract"]["invalid"] == [], trial["contract"]
    assert trial["oracle"]["invalid"] == [reason], trial["oracle"]
    assert trial["oracle"]["violations"] == [], trial["oracle"]
PY
    printf 'CONTROL REJECTED AS REQUIRED: %s (exit %s, %s)\n' "$1" "$rc" "$4"
}

# $1 planted no-fault twin, then one comma-separated reason set per trial: the
# same expectations with no fault injected must be `invalid` for exactly these.
nofault() {
    run "$1"
    name=$1
    shift
    python3 -I - "$out/result.json" "$rc" "$@" <<'PY'
import json, sys
path, rc, wanted = sys.argv[1], int(sys.argv[2]), sys.argv[3:]
result = json.load(open(path))
assert rc == result["exit_code"] == 1, (rc, result["exit_code"])
assert len(result["trials"]) == len(wanted)
for trial, want in zip(result["trials"], wanted):
    assert trial["status"] == "invalid" and trial["ok"] is False, trial["status"]
    assert trial["processes"] and trial["claims"]
    for claim in trial["claims"]:
        assert claim["status"] == "invalid", claim
        assert sorted(claim["reasons"]) == want.split(","), claim
PY
    printf 'CONTROL REJECTED AS REQUIRED: %s (exit %s, %s)\n' "$name" "$rc" "$*"
}

run all
if [ "$rc" -ne 0 ]; then
    printf 'Scenarios failed (exit %s): %s\n' "$rc" "$out" >&2
    exit "$rc"
fi
printf 'Scenario results: %s\n' "$out"

control planted-invalid 1 invalid fault_not_observed
control planted-unsupported 3 unsupported consumer_stats_lost_to_sigkill
nofault planted-no-outage class_count_mismatch,fault_not_observed,outage_not_observed
nofault planted-no-isolation fault_not_observed,outage_not_observed
nofault planted-no-lost-reply \
    duplicate_mismatch,fault_not_observed,lost_reply_disagreement \
    fault_not_observed,lost_reply_disagreement
