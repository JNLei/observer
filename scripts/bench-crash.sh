#!/bin/sh
# P2 process-crash trial (Item 13): kill each pinned store right after it
# acknowledges, restart it, and compare what it returns. Three rounds of four
# arms, at most 12 kills and 10 minutes of rounds. It never downloads anything:
# a missing or unverified artifact stops it. Not part of CI.
set -eu
[ "$#" -eq 0 ] || { printf 'usage: %s\n' "$0" >&2; exit 2; }

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
[ "$(uname -s)-$(uname -m)" = Darwin-arm64 ] || {
    printf 'NOT RUN: ClickHouse and VictoriaTraces are pinned for macOS arm64 only\n' >&2
    exit 1
}

BIN="$ROOT/benchmarks/ingest/bin"
PINS=benchmarks/ingest/otlp/fetch_tools.py
LOKI="$BIN/loki"
# fetch_tools.py pins Loki by its release archive only, so the archive is needed
# to verify the executable.
LOKI_ARCHIVE=${LOKI_ARCHIVE:-$BIN/loki-darwin-arm64.zip}
CLICKHOUSE="$BIN/clickhouse"
VICTORIATRACES="$BIN/victoria-traces"

missing=0
for file in "$LOKI" "$LOKI_ARCHIVE" "$CLICKHOUSE" "$VICTORIATRACES"; do
    [ -f "$file" ] || { printf 'missing prerequisite: %s\n' "$file" >&2; missing=1; }
done
[ "$missing" -eq 0 ] || { printf 'NOT RUN: nothing is fetched\n' >&2; exit 1; }

digest() {
    shasum -a 256 | cut -d ' ' -f 1
}
pin() {
    value=$(sed -n "$1" "$PINS")
    [ -n "$value" ] || { printf 'no pin in %s\n' "$PINS" >&2; exit 1; }
    printf '%s' "$value"
}
check() {
    [ "$2" = "$3" ] || { printf 'NOT RUN: %s digest mismatch: %s\n' "$1" "$2" >&2; exit 1; }
}

# Every digest is compared before the file is run.
expected=$(pin 's/^ *("darwin", "arm64"): ("\([0-9a-f]*\)",$/\1/p')
check 'Loki archive' "$(digest <"$LOKI_ARCHIVE")" "$expected"
member=$(unzip -p "$LOKI_ARCHIVE" loki-darwin-arm64 | digest)
check 'Loki executable' "$(digest <"$LOKI")" "$member"
expected=$(pin 's/^CLICKHOUSE_EXEC_SHA256 = "\([0-9a-f]*\)"$/\1/p')
check ClickHouse "$(digest <"$CLICKHOUSE")" "$expected"
expected=$(pin 's/^VICTORIATRACES_EXEC_SHA256 = "\([0-9a-f]*\)"$/\1/p')
check VictoriaTraces "$(digest <"$VICTORIATRACES")" "$expected"

version() {
    case "$2" in
        *"$3"*) ;;
        *) printf 'NOT RUN: %s version mismatch: %s\n' "$1" "$2" >&2; exit 1 ;;
    esac
}
version Loki "$("$LOKI" --version 2>&1)" 'version 3.7.10 '
version ClickHouse "$("$CLICKHOUSE" local --version 2>&1)" 'version 26.12.7.8 '
version VictoriaTraces "$("$VICTORIATRACES" -version 2>&1)" '-tags-v0.13.0-'

cargo build --release --offline --locked -p storage-bench --bin storage-crash
RUNNER="$ROOT/target/release/storage-crash"
mkdir -p benchmarks/ingest/results
result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/process-crash.XXXXXX")
{
    printf 'commit %s\n' "$(git rev-parse HEAD)"
    git status --porcelain
    uname -mrs
    shasum -a 256 "$LOKI" "$LOKI_ARCHIVE" "$CLICKHOUSE" "$VICTORIATRACES" "$RUNNER" \
        benchmarks/storage/loki.yaml
} | tee "$result_dir/provenance.txt"
printf 'report: %s\n' "$result_dir/report.json"
exec "$RUNNER" "$LOKI" "$ROOT/benchmarks/storage/loki.yaml" "$CLICKHOUSE" "$VICTORIATRACES" \
    "$result_dir/report.json"
