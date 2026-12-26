#!/bin/sh
# TEST-064: physical layouts of logs and spans inside the ClickHouse candidate,
# on the pinned binary. macOS arm64 only, not part of CI, and best run on an
# otherwise idle machine on mains power.
#
#   bench-layout.sh cells <out-dir> <rows> <repeat> <layout>...
#   bench-layout.sh midnight <out-dir>
#
# `cells` runs logs then spans for each layout (l1 l2 l3 l4), one at a time on a
# fresh server; repeat 0 also replays batches. `midnight` kills the server while
# batches that cross midnight are written. Each run writes one line of JSON to
# <out-dir>; benchmarks/storage/layout_report.py turns them into tables.
# CODEC=ZSTD\(3\) fixes every table's codec; without it the server chooses one
# by part size. MEMORY=<bytes> raises the server's memory limit from 4 GiB.
set -eu

usage() {
    sed -n '6,7s/^# *//p' "$0" >&2
    exit 2
}

[ $# -ge 2 ] || usage
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
mode=$1
OUT=$2
shift 2
mkdir -p "$OUT"
OUT=$(CDPATH= cd -- "$OUT" && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"

if [ "$(uname -s)-$(uname -m)" != Darwin-arm64 ]; then
    printf 'NOT RUN: ClickHouse is pinned for macOS arm64 only\n' >&2
    exit 1
fi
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

cargo build --release --locked -p storage-bench
# A copy, so that a later build cannot change a run under way.
RUNNER="$OUT/storage-layout.bin"
if [ ! -x "$RUNNER" ]; then
    cp "$ROOT/target/release/storage-layout" "$RUNNER"
fi

if [ ! -f "$OUT/machine.txt" ]; then
    {
        date -u '+%Y-%m-%dT%H:%M:%SZ'
        sw_vers
        sysctl -n machdep.cpu.brand_string
        sysctl hw.ncpu hw.perflevel0.physicalcpu hw.perflevel1.physicalcpu hw.memsize
        pmset -g batt | head -1
        printf 'commit %s\n' "$(git rev-parse HEAD)"
        git status --porcelain
        shasum -a 256 "$CLICKHOUSE" "$RUNNER" | sed "s|$ROOT/||; s|$OUT/||"
    } >"$OUT/machine.txt"
fi

free_gib() {
    df -k "$OUT" | awk 'NR == 2 { print int($4 / 1048576) }'
}

run() {
    name=$1
    shift
    if [ "$(free_gib)" -lt 25 ]; then
        printf 'NOT RUN %s: under 25 GiB free\n' "$name" | tee -a "$OUT/not-run.txt"
        exit 1
    fi
    printf '== %s %s load %s free %s GiB\n' "$name" "$(date -u +%H:%M:%S)" \
        "$(sysctl -n vm.loadavg)" "$(free_gib)" | tee -a "$OUT/runs.txt"
    if ! caffeinate -i "$RUNNER" "$@" --bin "$CLICKHOUSE" --out "$OUT/$name.json" \
        2>"$OUT/$name.log"; then
        printf 'FAILED %s\n' "$name" | tee -a "$OUT/failed.txt"
        tail -25 "$OUT/$name.log"
    fi
}

case "$mode" in
    cells)
        [ $# -ge 3 ] || usage
        rows=$1
        repeat=$2
        shift 2
        replay=no
        if [ "$repeat" = 0 ]; then
            replay=yes
        fi
        for signal in logs spans; do
            for layout in "$@"; do
                run "$signal-$layout-$rows-r$repeat${CODEC:+-fixed}${MEMORY:+-memory}" cell \
                    --signal "$signal" --layout "$layout" --rows "$rows" --repeat "$repeat" \
                    --replay "$replay" ${CODEC:+--codec "$CODEC"} ${MEMORY:+--memory "$MEMORY"}
            done
        done
        ;;
    midnight)
        for signal in logs spans; do
            run "midnight-$signal-l1" midnight --signal "$signal" --layout l1 --kills 60
            run "midnight-$signal-l3" midnight --signal "$signal" --layout l3 --kills 100
        done
        ;;
    *)
        usage
        ;;
esac
