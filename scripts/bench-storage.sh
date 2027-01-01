#!/bin/sh
# P2 storage trial: run the shared adapter suite against the pinned Loki,
# ClickHouse and VictoriaTraces binaries, then against each negative control, and
# for ClickHouse and VictoriaTraces the proofs the suite cannot make. The last
# two are pinned for macOS arm64 only and are skipped elsewhere. Not part of CI;
# the offline tests of storage-bench run there. With --recovery, run only the
# Observer-to-store recovery cases with the same pins. With --retrieval, run only
# the time, trace, record chain (TEST-011 surrogate) on the pins already present:
# it downloads nothing, and a store without its pin is NOT RUN and fails the run.
# With --log-reads, run only the draft log reads of observe over Loki, then over
# ClickHouse, with seeded synthetic logs, no download and no connection but to
# loopback. Both pins must be there, on macOS arm64. It starts no agent.
set -eu

case "${1:-}" in
    '') mode=storage ;;
    --recovery) mode=storage-recovery ;;
    --retrieval) mode=storage-retrieval ;;
    --log-reads) mode=storage-log-reads ;;
    *) printf 'usage: %s [--recovery|--retrieval|--log-reads]\n' "$0" >&2; exit 2 ;;
esac
[ "$#" -le 1 ] || exit 2

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin benchmarks/ingest/results

# Whether the file $1 is the one the fetch installed, which it pins as $2.
# Compare before running it.
pinned() {
    pin=$(sed -n "s/^$2 = \"\([0-9a-f]*\)\"\$/\1/p" benchmarks/ingest/otlp/fetch_tools.py)
    actual=$(shasum -a 256 "$1" | cut -d ' ' -f 1)
    if [ -z "$pin" ] || [ "$actual" != "$pin" ]; then
        printf '%s digest mismatch: %s\n' "$1" "$actual" >&2
        exit 1
    fi
}

if [ "$mode" = storage-log-reads ]; then
    if [ "$(uname -s)-$(uname -m)" != Darwin-arm64 ]; then
        printf 'NOT RUN: the stores are pinned for macOS arm64 only\n' >&2
        exit 1
    fi
    bin=benchmarks/ingest/bin
    for store in loki clickhouse; do
        if [ ! -x "$bin/$store" ]; then
            printf 'NOT RUN: pinned binary %s is absent\n' "$bin/$store" >&2
            exit 1
        fi
    done
    pinned "$bin/loki" LOKI_EXEC_SHA256
    pinned "$bin/clickhouse" CLICKHOUSE_EXEC_SHA256
    cargo build --release --locked -p storage-bench -p observer-observe
    result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/$mode.XXXXXX")
    printf 'commit %s\n' "$(git describe --always --dirty --abbrev=40 --exclude '*')"
    shasum -a 256 "$bin/loki" "$bin/clickhouse" target/release/storage-bench \
        target/release/observer-observe | tee "$result_dir/binaries.sha256"
    status=0
    # One after the other, each with a new authority and a new, empty store.
    for store in loki clickhouse; do
        set -- --store "$store" --bin "$bin/$store" --log-reads target/release/observer-observe
        if [ "$store" = loki ]; then
            set -- "$@" --config benchmarks/storage/loki.yaml
        fi
        /usr/bin/sandbox-exec -p '(version 1)(allow default)(deny network-outbound (remote ip))(allow network-outbound (remote ip "localhost:*"))' \
            target/release/storage-bench "$@" --out "$result_dir/$store.json" || status=1
    done
    [ "$status" = 0 ] || exit 1
    # Both reports hold what was asked and answered. They must not differ there.
    python3 -I - "$result_dir/loki.json" "$result_dir/clickhouse.json" <<'PY'
import json
import sys

loki, clickhouse = (json.load(open(path)) for path in sys.argv[1:])
for key in ("results", "refusals", "relabelling_control", "observe_sha256"):
    if loki[key] != clickhouse[key]:
        raise SystemExit(f"the stores differ in {key}")
print(f"the stores agree: {len(loki['results'])} queries, {len(loki['refusals'])} refusals")
PY
    exit 0
fi

fetch() {
    if [ "$mode" != storage-retrieval ]; then
        python3 benchmarks/ingest/otlp/fetch_tools.py --only "$1"
    fi
}

# Pinned, checksum-verified binaries only.
LOKI="$ROOT/benchmarks/ingest/bin/loki"
if [ ! -x "$LOKI" ]; then
    fetch loki
fi
if [ "$mode" = storage-retrieval ] && [ ! -x "$LOKI" ]; then
    LOKI=
else
    version=$("$LOKI" --version 2>&1)
    case "$version" in
        *"version 3.7.10 "*) ;;
        *) printf 'Loki version mismatch: %s\n' "$version" >&2; exit 1 ;;
    esac
fi

CLICKHOUSE=
VICTORIATRACES=
if [ "$(uname -s)-$(uname -m)" = Darwin-arm64 ]; then
    CLICKHOUSE="$ROOT/benchmarks/ingest/bin/clickhouse"
    if [ ! -x "$CLICKHOUSE" ]; then
        fetch clickhouse
    fi
    if [ "$mode" = storage-retrieval ] && [ ! -x "$CLICKHOUSE" ]; then
        CLICKHOUSE=
    fi
    if [ -n "$CLICKHOUSE" ]; then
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

    VICTORIATRACES="$ROOT/benchmarks/ingest/bin/victoria-traces"
    if [ ! -x "$VICTORIATRACES" ]; then
        fetch victoria-traces
    fi
    if [ "$mode" = storage-retrieval ] && [ ! -x "$VICTORIATRACES" ]; then
        VICTORIATRACES=
    fi
    if [ -n "$VICTORIATRACES" ]; then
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
fi

if [ "$mode" = storage-retrieval ] && [ -z "$LOKI$CLICKHOUSE$VICTORIATRACES" ]; then
    printf '%s NOT RUN: pinned binary absent or platform unsupported\n' Loki ClickHouse VictoriaTraces
    exit 1
fi

cargo build --release --locked -p storage-bench
RUNNER="$ROOT/target/release/storage-bench"

result_dir=$(mktemp -d "$ROOT/benchmarks/ingest/results/$mode.XXXXXX")
printf 'commit %s\n' "$(git rev-parse HEAD)"
shasum -a 256 ${LOKI:+"$LOKI"} ${CLICKHOUSE:+"$CLICKHOUSE"} ${VICTORIATRACES:+"$VICTORIATRACES"} "$RUNNER" | tee "$result_dir/binaries.sha256"

# Run every store even if an earlier one fails, and fail if any did.
status=0
if [ "$mode" = storage-retrieval ]; then
    # One time base, so the stores get identical rows and reports compare.
    set -- "$@" --time-base-ns "$(($(date +%s) - 3600))000000000"
fi
not_run() {
    printf '%s NOT RUN: %s\n' "$1" "$2"
    if [ "$mode" = storage-retrieval ]; then
        status=1
    fi
}
if [ -n "$LOKI" ]; then
    "$RUNNER" "$@" --store loki --bin "$LOKI" --config "$ROOT/benchmarks/storage/loki.yaml" \
        --out "$result_dir/loki.json" || status=1
else
    not_run Loki 'pinned binary absent'
fi
if [ -n "$CLICKHOUSE" ]; then
    "$RUNNER" "$@" --store clickhouse --bin "$CLICKHOUSE" --out "$result_dir/clickhouse.json" || status=1
else
    not_run ClickHouse 'pinned binary absent, or not macOS arm64'
fi
if [ -n "$VICTORIATRACES" ]; then
    "$RUNNER" "$@" --store victoriatraces --bin "$VICTORIATRACES" \
        --out "$result_dir/victoriatraces.json" || status=1
else
    not_run VictoriaTraces 'pinned binary absent, or not macOS arm64'
fi
exit $status
