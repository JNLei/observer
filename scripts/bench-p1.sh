#!/bin/sh
# P1 Collector comparison rig: build, verify the pinned Collector, validate all
# arm configs with synthetic tokens, then run smoke and fault and aggregate both
# exit codes (a dirty smoke does not stop the fault run).
set -u

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

# Pinned, checksum-verified Collector only (no Loki/VT for this stage).
if [ ! -x benchmarks/ingest/bin/otelcol-contrib ]; then
    python3 benchmarks/ingest/otlp/fetch_tools.py --only collector
fi

cargo build --release --locked -p p1-bench

COLLECTOR="$ROOT/benchmarks/ingest/bin/otelcol-contrib"
P1="$ROOT/target/release/p1-bench"

# Verify the pinned Collector: exact version and derived-executable digest
# (recorded by fetch_tools.py only after the release archive digest was
# verified), not an untrusted local hash.
version=$("$COLLECTOR" --version)
case "$version" in
    *0.165.0*) ;;
    *) printf 'Collector version mismatch: %s\n' "$version" >&2; exit 1 ;;
esac
manifest="$COLLECTOR.sha256"
if [ ! -f "$manifest" ]; then
    printf 'Missing Collector digest manifest; run fetch_tools.py --only collector\n' >&2
    exit 1
fi
actual=$(shasum -a 256 "$COLLECTOR" | awk '{print $1}')
expected=$(tr -d '\n' < "$manifest")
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
