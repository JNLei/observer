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

# Isolated, checksum-verified Go 1.27.4 (workspace-local .tools/go, gitignored).
GOBIN="$ROOT/.tools/go/bin"
if [ ! -x "$GOBIN/go" ]; then
    if sh "$ROOT/scripts/fetch-go.sh" >/dev/null 2>&1; then
        :
    else
        printf 'WARNING: Go 1.27.4 unavailable; skipping Go checks\n' >&2
        GOBIN=""
    fi
fi

if [ -n "$GOBIN" ]; then
    (
        cd benchmarks/ingest/go
        unformatted=$("$GOBIN/gofmt" -l .)
        if [ -n "$unformatted" ]; then
            printf 'Go files require gofmt:\n%s\n' "$unformatted" >&2
            exit 1
        fi
        "$GOBIN/go" vet ./...
        "$GOBIN/go" test ./...
        "$GOBIN/go" build -buildvcs=false -o ../bin/ingest-bench-go .
    )
    (
        cd benchmarks/ingest/otlp/go
        unformatted=$("$GOBIN/gofmt" -l .)
        if [ -n "$unformatted" ]; then
            printf 'Go files require gofmt:\n%s\n' "$unformatted" >&2
            exit 1
        fi
        "$GOBIN/go" vet -mod=readonly ./...
        "$GOBIN/go" build -mod=readonly -buildvcs=false -o ../../bin/otlp-bench-go .
        "$GOBIN/go" test -mod=readonly -count=1 -v ./...
    )
fi

python3 -m py_compile benchmarks/ingest/otlp/*.py
python3 -m py_compile benchmarks/ingest/harness.py benchmarks/ingest/tests/test_conformance.py
python3 -m py_compile benchmarks/ingest/p1/run.py
python3 -m unittest discover -s benchmarks/ingest/tests -v
