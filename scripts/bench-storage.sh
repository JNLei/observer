#!/bin/sh
# P2 storage trial: run the shared adapter suite against the pinned Loki and
# ClickHouse binaries, then against each negative control, and for ClickHouse
# the proofs the suite cannot make. ClickHouse is pinned for macOS arm64 only
# and is skipped elsewhere. Not part of CI; the offline tests of storage-bench
# run there.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

# Pinned, checksum-verified binaries only.
if [ ! -x benchmarks/ingest/bin/loki ]; then
    python3 benchmarks/ingest/otlp/fetch_tools.py --only loki
fi
LOKI="$ROOT/benchmarks/ingest/bin/loki"
version=$("$LOKI" --version 2>&1)
case "$version" in
    *"version 3.7.10 "*) ;;
    *) printf 'Loki version mismatch: %s\n' "$version" >&2; exit 1 ;;
esac

CLICKHOUSE=
if [ "$(uname -s)-$(uname -m)" = Darwin-arm64 ]; then
    CLICKHOUSE="$ROOT/benchmarks/ingest/bin/clickhouse"
    if [ ! -x "$CLICKHOUSE" ]; then
        python3 benchmarks/ingest/otlp/fetch_tools.py --only clickhouse
    fi
    # Compare before running it: the file must be the one the fetch installed.
    pinned=$(sed -n 's/^CLICKHOUSE_EXEC_SHA256 = "\([0-9a-f]*\)"$/\1/p' benchmarks/ingest/otlp/fetch_tools.py)
    actual=$(shasum -a 256 "$CLICKHOUSE" | cut -d ' ' -f 1)
    if [ -z "$pinned" ] || [ "$actual" != "$pinned" ]; then
        printf 'ClickHouse digest mismatch: %s\n' "$actual" >&2
        exit 1
    fi
    version=$("$CLICKHOUSE" local --version 2>&1)
    case "$version" in
        *"version 26.12.7.8 "*) ;;
        *) printf 'ClickHouse version mismatch: %s\n' "$version" >&2; exit 1 ;;
    esac
fi

cargo build --release --locked -p storage-bench
RUNNER="$ROOT/target/release/storage-bench"

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/storage.XXXXXX")
printf 'commit %s\n' "$(git rev-parse HEAD)"
shasum -a 256 "$LOKI" ${CLICKHOUSE:+"$CLICKHOUSE"} "$RUNNER" | tee "$result_dir/binaries.sha256"

# Run both stores even if the first fails, and fail if either did.
status=0
"$RUNNER" --store loki --bin "$LOKI" --config "$ROOT/benchmarks/storage/loki.yaml" \
    --out "$result_dir/loki.json" || status=1
if [ -n "$CLICKHOUSE" ]; then
    "$RUNNER" --store clickhouse --bin "$CLICKHOUSE" --out "$result_dir/clickhouse.json" || status=1
else
    printf 'ClickHouse NOT RUN: pinned for macOS arm64 only\n'
fi
exit $status
