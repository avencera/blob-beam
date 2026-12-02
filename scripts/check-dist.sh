#!/usr/bin/env bash
# Checks a release archive from scripts/dist.sh before it ships: it holds exactly
# blob-beam, LICENSE and README.md, the binary runs and reports the crate's version, and
# it links only what every target system has. A Linux binary must be stripped, need no
# glibc symbol newer than the 2.28 floor and link only glibc's libraries; a macOS binary
# must link only system libraries, none from Homebrew, and an Apple silicon one must keep
# the linker's ad-hoc signature, without which macOS kills it (x86_64 needs none, and the
# linker signs only arm64)
#
#   scripts/check-dist.sh <dist-dir> <target>
set -euo pipefail

glibc_floor=2.28

dist=${1:?usage: scripts/check-dist.sh <dist-dir> <target>}
target=${2:?usage: scripts/check-dist.sh <dist-dir> <target>}

root=$(cd "$(dirname "$0")/.." && pwd)
version=$(cd "$root" && cargo metadata --no-deps --format-version 1 --locked \
    | jq -r '.packages[] | select(.name == "blob-beam") | .version')
archive="$dist/blob-beam-v$version-$target.tar.gz"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

(cd "$dist" && if command -v sha256sum >/dev/null 2>&1; then
    sha256sum -c "$(basename "$archive").sha256"
else
    shasum -a 256 -c "$(basename "$archive").sha256"
fi)

contents=$(tar -tzf "$archive" | LC_ALL=C sort | tr '\n' ' ')
echo "contents: $contents"
test "$contents" = "LICENSE README.md blob-beam "
tar -xzf "$archive" -C "$work"
bin="$work/blob-beam"
file "$bin"

out=$("$bin" --version)
echo "$out"
test "$out" = "blob-beam $version"

case "$target" in
    *-linux-gnu)
        file "$bin" | grep -q ', stripped'
        newest=$(objdump -T "$bin" | grep -o 'GLIBC_[0-9.]*' | sed 's/GLIBC_//' | sort -V | tail -n 1)
        echo "newest glibc symbol: $newest"
        test "$(printf '%s\n%s\n' "$newest" "$glibc_floor" | sort -V | tail -n 1)" = "$glibc_floor"
        needed=$(objdump -p "$bin" | awk '$1 == "NEEDED" { print $2 }')
        echo "needed: $(tr "\n" " " <<<"$needed")"
        if grep -Ev '^(libc|libm|libdl|libpthread|librt|libgcc_s|ld-linux-(x86-64|aarch64))\.so\.[0-9]+$' <<<"$needed"; then
            echo "the binary links a library outside glibc" >&2
            exit 1
        fi
        ;;
    *-apple-darwin)
        if [ "$target" = aarch64-apple-darwin ]; then
            codesign --verify --strict "$bin"
        fi
        otool -L "$bin"
        if otool -L "$bin" | tail -n +2 | grep -Ev '^[[:space:]]+(/usr/lib/|/System/Library/)'; then
            echo "the binary links a library outside the system" >&2
            exit 1
        fi
        ;;
esac
echo "$archive is ready to ship"
