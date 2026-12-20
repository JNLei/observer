#!/bin/sh
set -eu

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
result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/p1.XXXXXX")

# Validate every arm config against the pinned binary before running.
for arm in a0 a1 a2 a3; do
    "$COLLECTOR" validate --config "benchmarks/ingest/p1/collector/$arm.yaml"
done

python3 benchmarks/ingest/p1/run.py --mode smoke --bin "$P1" --collector "$COLLECTOR" --out "$result_dir/smoke"
python3 benchmarks/ingest/p1/run.py --mode fault --bin "$P1" --collector "$COLLECTOR" --out "$result_dir/fault"

printf 'P1 rig results: %s\n' "$result_dir"
