#!/bin/sh
# Install an isolated, checksum-verified Go 1.27.4 toolchain into the ignored
# .tools directory (no sudo, no global install, no shell profile edits). The
# SHA-256 values below are the official go.dev download manifest digests for
# go1.27.4, pinned here so the download is verified against a constant rather
# than a checksum fetched from the same server as the archive.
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

case "$OS/$ARCH" in
    darwin/amd64) SHA=2b799377704ef12db39bd254995d5c348c9cc8d86562ca817724390e56c38f43 ;;
    darwin/arm64) SHA=91a44a2b8a716600ad94a4f143e156116620db8828086a6e3602291be9bd0bb4 ;;
    linux/amd64)  SHA=7226736c2339719cda28fbf3a54d71aa63bcefe376e98cef00034268dab24840 ;;
    linux/arm64)  SHA=3392582988a273a87ab5043ee1b2c9c17a2c3c00580bf9326c47a2e0aaaeac92 ;;
    *) printf 'No pinned Go 1.27.4 digest for %s/%s\n' "$OS" "$ARCH" >&2; exit 1 ;;
esac

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl -fsSL "https://go.dev/dl/go${VER}.${OS}-${ARCH}.tar.gz" -o "$tmp/go.tgz"
printf '%s  %s\n' "$SHA" "$tmp/go.tgz" | shasum -a 256 -c - >/dev/null
tar -C "$tmp" -xzf "$tmp/go.tgz"
rm -rf "$DEST"
mv "$tmp/go" "$DEST"
"$DEST/bin/go" version
