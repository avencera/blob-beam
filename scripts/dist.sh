#!/usr/bin/env bash
# Builds the blob-beam release archive for one target, the file install.sh and
# cargo-binstall download from a GitHub release, with a .sha256 beside it:
#
#   scripts/dist.sh <target> [out-dir]     (out-dir defaults to dist)
#
#   <out-dir>/blob-beam-v<version>-<target>.tar.gz          blob-beam, LICENSE, README.md
#   <out-dir>/blob-beam-v<version>-<target>.tar.gz.sha256   "<sha256>  <archive name>"
#
# Linux targets link glibc 2.28 through cargo-zigbuild (zig must be on PATH), so the
# binary runs on any distribution from that glibc on and keeps glibc's allocator, which
# musl's would slow; macOS targets build with plain cargo. The binary has the default
# features only (no http2), and its symbols and line tables are stripped
set -euo pipefail

# the oldest glibc the Linux archives run on; install.sh checks for the same floor
glibc_floor=2.28

target=${1:?usage: scripts/dist.sh <target> [out-dir]}
out=${2:-dist}

case "$target" in
    x86_64-unknown-linux-gnu | aarch64-unknown-linux-gnu)
        build=(cargo zigbuild --target "$target.$glibc_floor")
        ;;
    x86_64-apple-darwin | aarch64-apple-darwin)
        build=(cargo build --target "$target")
        ;;
    *)
        echo "no release build for $target" >&2
        exit 1
        ;;
esac

root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

metadata=$(cargo metadata --no-deps --format-version 1 --locked)
version=$(jq -r '.packages[] | select(.name == "blob-beam") | .version' <<<"$metadata")
target_dir=$(jq -r .target_directory <<<"$metadata")

export CARGO_PROFILE_RELEASE_DEBUG=false
export CARGO_PROFILE_RELEASE_STRIP=symbols
"${build[@]}" --release --locked --bin blob-beam

name="blob-beam-v$version-$target.tar.gz"
mkdir -p "$out"
out=$(cd "$out" && pwd)

stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
cp "$target_dir/$target/release/blob-beam" LICENSE README.md "$stage/"
chmod 0755 "$stage/blob-beam"
# macOS tar would otherwise add ._ AppleDouble files for extended attributes
COPYFILE_DISABLE=1 tar -czf "$out/$name" -C "$stage" blob-beam LICENSE README.md

if command -v sha256sum >/dev/null 2>&1; then
    (cd "$out" && sha256sum "$name" >"$name.sha256")
else
    (cd "$out" && shasum -a 256 "$name" >"$name.sha256")
fi

echo "$out/$name"
cat "$out/$name.sha256"
