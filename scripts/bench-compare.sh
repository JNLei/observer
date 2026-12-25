#!/bin/sh
# P1 TEST-059: Collector A3 against Observer as shipped, on one machine, with
# the same durable sink. `--smoke` runs one small pass of everything. Loopback
# and synthetic fixtures only; no pass threshold and no parity claim. macOS only:
# the Collector digest is pinned for it and the sync counter needs dyld.
# Run it serially on an idle machine.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

if [ "$(uname -s)" != Darwin ]; then
    printf 'bench-compare.sh runs on macOS only\n' >&2
    exit 1
fi
if [ ! -x benchmarks/ingest/bin/otelcol-contrib ]; then
    python3 benchmarks/ingest/otlp/fetch_tools.py --only collector
fi

cargo build --release --locked -p p1-bench -p observer-observe

COLLECTOR="$ROOT/benchmarks/ingest/bin/otelcol-contrib"
expected=$(python3 - <<'PY'
import platform, sys
sys.path.insert(0, "benchmarks/ingest/otlp")
from fetch_tools import COLLECTOR_EXEC
machine = {"x86_64": "amd64", "aarch64": "arm64"}.get(platform.machine(), platform.machine())
pin = COLLECTOR_EXEC.get(("darwin", machine))
if not pin:
    sys.exit(f"no pinned collector digest for darwin/{machine}")
print(pin)
PY
)
actual=$(shasum -a 256 "$COLLECTOR" | awk '{print $1}')
if [ "$actual" != "$expected" ]; then
    printf 'Collector digest mismatch: %s != %s\n' "$actual" "$expected" >&2
    exit 1
fi

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/compare.XXXXXX")
cc -dynamiclib -O2 -Wall -Werror -o "$result_dir/synccount.dylib" benchmarks/ingest/p1/synccount.c

rc=0
python3 benchmarks/ingest/p1/compare.py \
    --bin "$ROOT/target/release/p1-bench" \
    --observe "$ROOT/target/release/observer-observe" \
    --collector "$COLLECTOR" \
    --shim "$result_dir/synccount.dylib" \
    --out "$result_dir" "$@" || rc=$?

printf 'Comparison results: %s\n' "$result_dir"
exit "$rc"
