#!/bin/sh
# P2 storage trial: run the shared adapter suite against the pinned Loki binary,
# then against each negative control. Not part of CI; the offline tests of
# storage-bench run there.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

# Pinned, checksum-verified Loki only.
if [ ! -x benchmarks/ingest/bin/loki ]; then
    python3 benchmarks/ingest/otlp/fetch_tools.py --only loki
fi
LOKI="$ROOT/benchmarks/ingest/bin/loki"
version=$("$LOKI" --version 2>&1)
case "$version" in
    *"version 3.7.10 "*) ;;
    *) printf 'Loki version mismatch: %s\n' "$version" >&2; exit 1 ;;
esac

cargo build --release --locked -p storage-bench

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/storage.XXXXXX")
printf 'commit %s\n' "$(git rev-parse HEAD)"
shasum -a 256 "$LOKI" "$ROOT/target/release/storage-bench" | tee "$result_dir/binaries.sha256"
"$ROOT/target/release/storage-bench" --bin "$LOKI" \
    --config "$ROOT/benchmarks/storage/loki.yaml" --out "$result_dir/report.json"
