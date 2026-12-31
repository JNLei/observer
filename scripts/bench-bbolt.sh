#!/bin/sh
# Exploratory bbolt logs and spans arm of the P2 storage trial: the Go module's
# tests, the shared suite with its negative controls, the kill proofs and the
# time, trace, record chain (TEST-011 surrogate). macOS arm64 only, ten minutes
# at most, synthetic data. It downloads nothing: a missing toolchain or module
# stops it. It selects no engine or language. Not part of CI.
set -eu
[ "$#" -eq 0 ] || { printf 'usage: %s\n' "$0" >&2; exit 2; }

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
[ "$(uname -s)-$(uname -m)" = Darwin-arm64 ] || {
    printf 'NOT RUN: the bbolt trial is for macOS arm64 only\n' >&2
    exit 1
}
export CARGO_TARGET_DIR="$ROOT/target"
export GOTOOLCHAIN=local GOWORK=off GOENV=off CGO_ENABLED=0
export GOPROXY=off GOSUMDB=sum.golang.org GOFLAGS=-mod=readonly
export GOPATH="$ROOT/.tools/gopath" GOMODCACHE="$ROOT/.tools/gomodcache" GOCACHE="$ROOT/.tools/gocache"
GO="$ROOT/.tools/go/bin/go"
MODULE=benchmarks/storage/bbolt
BINARY=benchmarks/ingest/bin/bbolt-trial
case "$("$GO" version 2>/dev/null || true)" in
    *' go1.27.4 '*) ;;
    *) printf 'NOT RUN: Go 1.27.4 is not in .tools/go; see scripts/fetch-go.sh\n' >&2; exit 1 ;;
esac
(cd "$MODULE" && "$GO" mod verify) || {
    printf 'NOT RUN: modules are missing or differ from go.sum; fetch them with\n' >&2
    printf '  cd %s && GOPROXY=https://proxy.golang.org GOMODCACHE=%s go mod download\n' \
        "$MODULE" '<checkout>/.tools/gomodcache' >&2
    exit 1
}

deadline=$(($(date +%s) + 600))
# Run a command, ending it when the trial's ten minutes are over.
bounded() {
    left=$((deadline - $(date +%s)))
    [ "$left" -gt 0 ] || { printf 'the time budget ran out\n' >&2; exit 1; }
    perl -e 'alarm shift; exec @ARGV or die "exec: $!\n"' "$left" "$@"
}

mkdir -p benchmarks/ingest/bin benchmarks/ingest/results
result_dir=$(mktemp -d benchmarks/ingest/results/bbolt.XXXXXX)

trial() {
    unformatted=$("${GO%/go}/gofmt" -l "$MODULE")
    [ -z "$unformatted" ] || { printf 'gofmt: %s\n' "$unformatted" >&2; return 1; }
    (cd "$MODULE" && bounded "$GO" vet ./... && bounded "$GO" vet -tags failpoints ./...)
    (cd "$MODULE" && bounded "$GO" test -count=1 -timeout 120s -v ./...)
    (cd "$MODULE" && bounded "$GO" test -count=1 -timeout 120s -v -tags failpoints ./...)
    (cd "$MODULE" && bounded "$GO" build -trimpath -buildvcs=false -o "$ROOT/$BINARY" .)
    bounded cargo build --quiet --release --offline --locked -p storage-bench --bin storage-bench

    {
        printf 'commit %s\n' "$(git rev-parse HEAD)"
        printf 'uncommitted:\n'
        git status --porcelain
        uname -mrs
        "$GO" version
        mount | grep " on $(df -P "${TMPDIR:-/tmp}" | awk 'NR==2{print $NF}') "
        printf 'linked packages outside the standard library:\n'
        (cd "$MODULE" && "$GO" list -deps -f '{{if not .Standard}}{{.ImportPath}} {{with .Module}}{{.Version}}{{end}}{{end}}' .)
        "$GO" version -m "$BINARY"
        shasum -a 256 "$BINARY" target/release/storage-bench "$MODULE/go.sum"
    } >"$result_dir/provenance.txt"
    # Not through a pipe, so that a failed line above stops the trial.
    cat "$result_dir/provenance.txt"

    bounded target/release/storage-bench --store bbolt --bin "$BINARY" \
        --out "$result_dir/report.json"
    bounded target/release/storage-bench --store bbolt --bin "$BINARY" --retrieval \
        --out "$result_dir/retrieval.json"
    printf 'all steps passed\n'
}

# A pipe would lose the trial's exit status, so it is left in a file.
(
    trial
    : >"$result_dir/passed"
) 2>&1 | sed -e "s|$ROOT|<checkout>|g" -e "s|$HOME|<home>|g" | tee "$result_dir/console.log"
[ -f "$result_dir/passed" ] || { printf 'FAILED; see %s\n' "$result_dir" >&2; exit 1; }
