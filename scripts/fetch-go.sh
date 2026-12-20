#!/bin/sh
# Install an isolated, checksum-verified Go toolchain into the ignored .tools
# directory (no sudo, no global install, no shell profile edits). The SHA-256 is
# taken from the official go.dev download manifest, matching the repo's go.mod.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
VER=1.27.4
OS=$(uname -s | tr '[:upper:]' '[:lower:]')
ARCH=$(uname -m | sed 's/x86_64/amd64/; s/aarch64/arm64/')
DEST="$ROOT/.tools/go"

if [ -x "$DEST/bin/go" ]; then
    "$DEST/bin/go" version
    exit 0
fi

manifest=$(curl -fsSL "https://go.dev/dl/?mode=json&include=all")
sha=$(printf '%s' "$manifest" | python3 -c '
import json, sys
d = json.load(sys.stdin)
for rel in d:
    if rel.get("version") != sys.argv[3]:
        continue
    for f in rel.get("files", []):
        if f.get("os") == sys.argv[1] and f.get("arch") == sys.argv[2] and f.get("kind") == "archive":
            print(f["sha256"]); sys.exit(0)
raise SystemExit("checksum not found")
' "$OS" "$ARCH" "go$VER")

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL "https://go.dev/dl/go${VER}.${OS}-${ARCH}.tar.gz" -o "$tmp/go.tgz"
printf '%s  %s\n' "$sha" "$tmp/go.tgz" | shasum -a 256 -c - >/dev/null
tar -C "$tmp" -xzf "$tmp/go.tgz"
rm -rf "$DEST"
mv "$tmp/go" "$DEST"
"$DEST/bin/go" version
