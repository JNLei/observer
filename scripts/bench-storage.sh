#!/bin/sh
# P2 storage trial: run the shared adapter suite against the pinned Loki,
# ClickHouse and VictoriaTraces binaries, then against each negative control, and
# for ClickHouse and VictoriaTraces the proofs the suite cannot make. The last
# two are pinned for macOS arm64 only and are skipped elsewhere. Not part of CI;
# the offline tests of storage-bench run there. With --recovery, run only the
# Observer-to-store recovery cases with the same pins.
set -eu

case "${1:-}" in
    '') mode=storage ;;
    --recovery) mode=storage-recovery ;;
    *) printf 'usage: %s [--recovery]\n' "$0" >&2; exit 2 ;;
esac
[ "$#" -le 1 ] || exit 2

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
VICTORIATRACES=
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

    VICTORIATRACES="$ROOT/benchmarks/ingest/bin/victoria-traces"
    if [ ! -x "$VICTORIATRACES" ]; then
        python3 benchmarks/ingest/otlp/fetch_tools.py --only victoria-traces
    fi
    pinned=$(sed -n 's/^VICTORIATRACES_EXEC_SHA256 = "\([0-9a-f]*\)"$/\1/p' benchmarks/ingest/otlp/fetch_tools.py)
    actual=$(shasum -a 256 "$VICTORIATRACES" | cut -d ' ' -f 1)
    if [ -z "$pinned" ] || [ "$actual" != "$pinned" ]; then
        printf 'VictoriaTraces digest mismatch: %s\n' "$actual" >&2
        exit 1
    fi
    version=$("$VICTORIATRACES" -version 2>&1)
    case "$version" in
        *-tags-v0.13.0-*) ;;
        *) printf 'VictoriaTraces version mismatch: %s\n' "$version" >&2; exit 1 ;;
    esac
fi

cargo build --release --locked -p storage-bench
RUNNER="$ROOT/target/release/storage-bench"

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/$mode.XXXXXX")
printf 'commit %s\n' "$(git rev-parse HEAD)"
shasum -a 256 "$LOKI" ${CLICKHOUSE:+"$CLICKHOUSE"} ${VICTORIATRACES:+"$VICTORIATRACES"} "$RUNNER" | tee "$result_dir/binaries.sha256"

# Run every store even if an earlier one fails, and fail if any did.
status=0
"$RUNNER" "$@" --store loki --bin "$LOKI" --config "$ROOT/benchmarks/storage/loki.yaml" \
    --out "$result_dir/loki.json" || status=1
if [ -n "$CLICKHOUSE" ]; then
    "$RUNNER" "$@" --store clickhouse --bin "$CLICKHOUSE" --out "$result_dir/clickhouse.json" || status=1
else
    printf 'ClickHouse NOT RUN: pinned for macOS arm64 only\n'
fi
if [ -n "$VICTORIATRACES" ]; then
    "$RUNNER" "$@" --store victoriatraces --bin "$VICTORIATRACES" \
        --out "$result_dir/victoriatraces.json" || status=1
else
    printf 'VictoriaTraces NOT RUN: pinned for macOS arm64 only\n'
fi
exit $status
