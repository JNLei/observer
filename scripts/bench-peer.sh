#!/bin/sh
# P2 slice 7: the exploratory, unscored peer run. Observer with the ClickHouse
# candidate, and OpenObserve OSS with the WAL fsync on and with its defaults, on
# the pinned binaries. macOS arm64 only, not part of CI, and best run on an
# otherwise idle machine on mains power. Fetching OpenObserve needs `gh` to be
# signed in.
#
#   bench-peer.sh <out-dir> [storage-peer options]
#
# Each arm of each trial writes one JSON file to <out-dir>, which must be new.
set -eu

[ $# -ge 1 ] || {
    sed -n '8s/^# *//p' "$0" >&2
    exit 2
}
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
OUT=$1
shift
if [ -e "$OUT" ]; then
    printf '%s already exists; earlier results are not overwritten\n' "$OUT" >&2
    exit 1
fi
mkdir -p "$OUT"
OUT=$(CDPATH= cd -- "$OUT" && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"

if [ "$(uname -s)-$(uname -m)" != Darwin-arm64 ]; then
    printf 'NOT RUN: the peer is pinned for macOS arm64 only\n' >&2
    exit 1
fi
mkdir -p benchmarks/ingest/bin

# Compare before running: each file must be the one the fetch installed.
pinned_binary() {
    binary="$ROOT/benchmarks/ingest/bin/$1"
    if [ ! -x "$binary" ]; then
        python3 benchmarks/ingest/otlp/fetch_tools.py --only "$1" >&2
    fi
    pinned=$(sed -n "s/^$2 = \"\\([0-9a-f]*\\)\"\$/\\1/p" benchmarks/ingest/otlp/fetch_tools.py)
    actual=$(shasum -a 256 "$binary" | cut -d ' ' -f 1)
    if [ -z "$pinned" ] || [ "$actual" != "$pinned" ]; then
        printf '%s digest mismatch: %s\n' "$1" "$actual" >&2
        exit 1
    fi
    printf '%s' "$binary"
}
CLICKHOUSE=$(pinned_binary clickhouse CLICKHOUSE_EXEC_SHA256)
OPENOBSERVE=$(pinned_binary openobserve OPENOBSERVE_EXEC_SHA256)

cargo build --release --locked -p storage-bench
# A copy, so that a later build cannot change a run under way.
RUNNER="$OUT/storage-peer.bin"
cp "$ROOT/target/release/storage-peer" "$RUNNER"

{
    date -u '+%Y-%m-%dT%H:%M:%SZ'
    sw_vers
    sysctl -n machdep.cpu.brand_string
    sysctl hw.ncpu hw.perflevel0.physicalcpu hw.perflevel1.physicalcpu hw.memsize
    pmset -g batt | head -1
    df -h "$OUT" | tail -1
    printf 'commit %s\n' "$(git rev-parse HEAD)"
    git status --porcelain
    printf 'arguments %s\n' "$*"
    shasum -a 256 "$CLICKHOUSE" "$OPENOBSERVE" "$RUNNER" | sed "s|$ROOT/||; s|$OUT/||"
} >"$OUT/machine.txt"

caffeinate -i "$RUNNER" --clickhouse "$CLICKHOUSE" --openobserve "$OPENOBSERVE" \
    --out "$OUT" "$@"
status=$?
rm "$RUNNER"
exit $status
