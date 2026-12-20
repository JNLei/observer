#!/bin/sh
# P1 Collector comparison rig: build, verify the pinned Collector against the
# tracked constant, validate all arm configs with synthetic tokens, then run
# smoke and fault and aggregate both exit codes (a dirty smoke does not stop the
# fault run).
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

# Pinned, checksum-verified Collector only (no Loki/VT for this stage). The
# fetch itself verifies the release archive digest from the tracked constant.
if [ ! -x benchmarks/ingest/bin/otelcol-contrib ]; then
    python3 benchmarks/ingest/otlp/fetch_tools.py --only collector
fi

# Fail fast on a broken build or a failed scratch dir: never run the stale
# binary beside the current commit.
cargo build --release --locked -p p1-bench

COLLECTOR="$ROOT/benchmarks/ingest/bin/otelcol-contrib"
P1="$ROOT/target/release/p1-bench"

# Verify the pinned Collector: exact version, and the derived-executable digest
# against the tracked constant in fetch_tools.py (not a mutable local file).
version=$("$COLLECTOR" --version)
case "$version" in
    *0.165.0*) ;;
    *) printf 'Collector version mismatch: %s\n' "$version" >&2; exit 1 ;;
esac
expected=$(python3 - "$COLLECTOR" <<'PY'
import platform, sys
sys.path.insert(0, "benchmarks/ingest/otlp")
from fetch_tools import COLLECTOR_EXEC
system = platform.system().lower()
machine = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), platform.machine())
pin = COLLECTOR_EXEC.get((system, machine))
if not pin:
    sys.stderr.write(f"no pinned collector digest for {system}/{machine}\n")
    sys.exit(1)
print(pin)
PY
)
actual=$(shasum -a 256 "$COLLECTOR" | awk '{print $1}')
if [ "$actual" != "$expected" ]; then
    printf 'Collector digest mismatch: %s != %s\n' "$actual" "$expected" >&2
    exit 1
fi

# Validate every arm config against the pinned binary using synthetic tokens
# (A3 references P1_TOKEN_A/B, so validate must have them).
for arm in a0 a1 a2 a3; do
    P1_OTLP_PORT=14317 P1_OTLP_PORT_A=14317 P1_OTLP_PORT_B=14318 \
    P1_SINK_PORT=14319 P1_QUEUE_DIR="$ROOT/benchmarks/ingest/results/.validate-queue" \
    P1_METRICS_PORT=14320 P1_TOKEN_A=bench-token-a P1_TOKEN_B=bench-token-b \
    "$COLLECTOR" validate --config "benchmarks/ingest/p1/collector/$arm.yaml" \
    || { printf 'Config %s failed validation\n' "$arm" >&2; exit 1; }
done

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/p1.XXXXXX")

smoke_rc=0
fault_rc=0
python3 benchmarks/ingest/p1/run.py --mode smoke --bin "$P1" --collector "$COLLECTOR" --out "$result_dir/smoke" || smoke_rc=$?
python3 benchmarks/ingest/p1/run.py --mode fault --bin "$P1" --collector "$COLLECTOR" --out "$result_dir/fault" || fault_rc=$?

printf 'P1 rig results: %s\n' "$result_dir"
printf 'smoke exit=%s fault exit=%s\n' "$smoke_rc" "$fault_rc"
exit $(( smoke_rc || fault_rc ))
