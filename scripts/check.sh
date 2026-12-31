#!/bin/sh
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export CARGO_TARGET_DIR="$ROOT/target"
mkdir -p benchmarks/ingest/bin
for script in scripts/*.sh; do
    sh -n "$script"
done

cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace

# Feature-gated crash/fault suites (off by default; must run here so CI and the
# developer gate actually exercise the SIGKILL crash evidence and injected
# commit/sync faults).
cargo clippy --locked -p observer-ingest-log --all-targets --features failpoints -- -D warnings
cargo test --locked -p observer-ingest-log --features failpoints
# S2 sink-consumer settle-retry and fault regressions (failpoints forwarded to
# the ingest log; off by default).
cargo clippy --locked -p observer-observe --all-targets --features failpoints -- -D warnings
cargo test --locked -p observer-observe --features failpoints

# Go 1.27.4, exactly. PATH first (the standard/CI install), then the isolated
# workspace-local toolchain; otherwise fail closed (Go checks are not optional).
pick_go() {
    if command -v go >/dev/null 2>&1; then
        case "$(go version 2>/dev/null || true)" in
            *go1.27.4*) printf 'go'; return 0 ;;
        esac
    fi
    if [ -x "$ROOT/.tools/go/bin/go" ]; then
        case "$("$ROOT/.tools/go/bin/go" version 2>/dev/null || true)" in
            *go1.27.4*) printf '%s' "$ROOT/.tools/go/bin/go"; return 0 ;;
        esac
    fi
    return 1
}
GO=$(pick_go) || {
    printf 'Go 1.27.4 required but not found on PATH or in .tools/go; install with scripts/fetch-go.sh\n' >&2
    exit 1
}
if [ "$GO" = "go" ]; then
    GOFMT=gofmt
else
    GOFMT="${GO%/go}/gofmt"
fi

(
    cd benchmarks/ingest/go
    unformatted=$("$GOFMT" -l .)
    if [ -n "$unformatted" ]; then
        printf 'Go files require gofmt:\n%s\n' "$unformatted" >&2
        exit 1
    fi
    "$GO" vet ./...
    "$GO" test ./...
    "$GO" build -buildvcs=false -o ../bin/ingest-bench-go .
)
(
    cd benchmarks/ingest/otlp/go
    unformatted=$("$GOFMT" -l .)
    if [ -n "$unformatted" ]; then
        printf 'Go files require gofmt:\n%s\n' "$unformatted" >&2
        exit 1
    fi
    "$GO" vet -mod=readonly ./...
    "$GO" build -mod=readonly -buildvcs=false -o ../../bin/otlp-bench-go .
    "$GO" test -mod=readonly -count=1 -v ./...
)
# The storage trial's exploratory bbolt process, with and without its kill
# points. Its crash evidence on macOS comes from scripts/bench-bbolt.sh.
(
    cd benchmarks/storage/bbolt
    unformatted=$("$GOFMT" -l .)
    if [ -n "$unformatted" ]; then
        printf 'Go files require gofmt:\n%s\n' "$unformatted" >&2
        exit 1
    fi
    "$GO" vet -mod=readonly ./...
    "$GO" vet -mod=readonly -tags failpoints ./...
    "$GO" test -mod=readonly -count=1 ./...
    "$GO" test -mod=readonly -count=1 -tags failpoints ./...
    "$GO" build -mod=readonly -buildvcs=false -o ../../ingest/bin/bbolt-trial .
)

python3 -m py_compile benchmarks/ingest/otlp/*.py
python3 -m py_compile benchmarks/ingest/harness.py benchmarks/ingest/tests/test_conformance.py
python3 -m py_compile benchmarks/ingest/p1/run.py benchmarks/ingest/p1/run_b.py
python3 -m py_compile benchmarks/ingest/p1/evidence.py benchmarks/ingest/p1/scenarios_b.py
python3 -m py_compile benchmarks/ingest/p1/compare.py
python3 -m unittest discover -s benchmarks/ingest/tests -v
