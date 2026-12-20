#!/bin/sh
# P1 I3b arm-B benchmark: build the observe intake (with sink consumer) and the
# p1-bench rig, then run the arm-B orchestrator (smoke + blocked-sink fault +
# revoke-while-blocked). Loopback and synthetic fixtures only; no Collector, no
# real stores, no throughput or parity claim.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/results

cargo build --release --locked -p p1-bench -p observer-observe

OBSERVE="$ROOT/target/release/observer-observe"
P1="$ROOT/target/release/p1-bench"
result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/b.XXXXXX")

python3 benchmarks/ingest/p1/run_b.py \
    --observe "$OBSERVE" --bin "$P1" \
    --out "$result_dir" --seed 42 --records 100 --batch 20

printf 'Arm-B results: %s\n' "$result_dir"
