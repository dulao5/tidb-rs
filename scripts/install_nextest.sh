#!/usr/bin/env bash
# Install a pinned official cargo-nextest release binary with SHA-256 verification.
# Used by .github/workflows/ci.yml (#1401) on ubuntu-24.04 (amd64) and ubuntu-24.04-arm (arm64).
set -euo pipefail

VERSION="0.9.154"
DEST="/usr/local/bin"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dest)
      DEST="$2"
      shift 2
      ;;
    *)
      echo "usage: $0 [--dest DIR]" >&2
      exit 2
      ;;
  esac
done

if [[ -x "$DEST/cargo-nextest" ]] && "$DEST/cargo-nextest" --version 2>/dev/null | grep -q "cargo-nextest $VERSION"; then
  "$DEST/cargo-nextest" --version
  exit 0
fi

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64)
    TRIPLE="x86_64-unknown-linux-gnu"
    SHA256="4168dffaa1d41dd9490c7027e4f59fe654d0a139cebcc96bf418d42c7c4b0e31"
    ;;
  Linux-aarch64)
    TRIPLE="aarch64-unknown-linux-gnu"
    SHA256="991bd6d0abb41769429936b95e3ae3f925e61a6098cc205d73aca3b1bffabe80"
    ;;
  *)
    echo "::error::unsupported platform $(uname -s)-$(uname -m) for pinned cargo-nextest $VERSION" >&2
    exit 1
    ;;
esac

TMPDIR_WORK="$(mktemp -d)"
trap 'rm -rf "$TMPDIR_WORK"' EXIT

ARCHIVE="$TMPDIR_WORK/cargo-nextest.tar.gz"
URL="https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${VERSION}/cargo-nextest-${VERSION}-${TRIPLE}.tar.gz"

curl -fsSL --retry 5 -o "$ARCHIVE" "$URL"
echo "${SHA256}  ${ARCHIVE}" | sha256sum -c -
tar -xzf "$ARCHIVE" -C "$TMPDIR_WORK" cargo-nextest

mkdir -p "$DEST" 2>/dev/null || true
if [[ -w "$DEST" ]]; then
  install -m 0755 "$TMPDIR_WORK/cargo-nextest" "$DEST/cargo-nextest"
else
  sudo install -m 0755 "$TMPDIR_WORK/cargo-nextest" "$DEST/cargo-nextest"
fi

"$DEST/cargo-nextest" --version
