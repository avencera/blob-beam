#!/bin/sh
# Install the blob-beam command from a GitHub release.
#
#   curl -fsSL https://github.com/avencera/blob-beam/releases/latest/download/install.sh | bash
#
# Release assets, built by .github/workflows/package.yml through scripts/dist.sh:
#   blob-beam-v<version>-<target>.tar.gz          blob-beam, LICENSE, README.md
#   blob-beam-v<version>-<target>.tar.gz.sha256   "<sha256>  <archive name>"
# for x86_64-unknown-linux-gnu, aarch64-unknown-linux-gnu (glibc 2.28 or newer),
# aarch64-apple-darwin and x86_64-apple-darwin.
#
# Modified from avencera/speakrs and avencera/homebased, which started from
# https://github.com/japaric/trust.

# everything runs from main at the end, so a download cut short runs nothing
set -eu

REPO="avencera/blob-beam"
BIN="blob-beam"
# the oldest glibc the Linux archives run on; scripts/dist.sh builds against it
GLIBC_FLOOR="2.28"

help() {
    cat <<EOF
Install a release build of blob-beam from GitHub.

Usage:
    curl -fsSL https://github.com/${REPO}/releases/latest/download/install.sh | bash
    curl -fsSL https://github.com/${REPO}/releases/latest/download/install.sh | bash -s -- [options]

Options:
    --version VERSION   Release to install, such as 1.2.3 (default latest)
    --install-dir DIR   Where to put blob-beam (default ~/.local/bin)
    -h, --help          Show this message

Environment:
    BLOB_BEAM_VERSION        Same as --version
    BLOB_BEAM_INSTALL_DIR    Same as --install-dir
    BLOB_BEAM_DOWNLOAD_URL   Release download base, for a mirror
                             (default https://github.com/${REPO}/releases/download);
                             the archive is read from <base>/v<version>/<archive>

Linux needs glibc ${GLIBC_FLOOR} or newer. Elsewhere, build from source with:
    cargo install blob-beam
EOF
}

say() {
    printf 'install.sh: %s\n' "$1" >&2
}

err() {
    say "error: $1"
    exit 1
}

need() {
    command -v "$1" >/dev/null 2>&1 || err "need $1 (command not found)"
}

# the temporary directory and a staged binary not yet moved into place
cleanup() {
    if [ -n "${staged:-}" ]; then
        rm -f "$staged"
    fi
    if [ -n "${td:-}" ]; then
        rm -rf "$td"
    fi
}

# a redirect may only lead to https; GitHub sends release downloads through one
fetch() {
    curl --proto-redir '=https' --retry 3 -fsSL "$@"
}

# expands a literal leading ~, as in --install-dir=~/bin; the tildes are escaped because
# an unescaped one in a case pattern expands to $HOME and matches every path under it
expand_home() {
    case "$1" in
        \~) printf '%s\n' "$HOME" ;;
        \~/*) printf '%s\n' "$HOME/${1#\~/}" ;;
        *) printf '%s\n' "$1" ;;
    esac
}

# the release tag for a version: v0.3.0 for 0.3.0 or v0.3.0, nothing for latest
release_tag() {
    case "$1" in
        "" | latest) return 0 ;;
        *[!0-9A-Za-z.+-]*) err "not a release version: $1" ;;
        v[0-9]*) printf '%s\n' "$1" ;;
        [0-9]*) printf 'v%s\n' "$1" ;;
        *) err "not a release version: $1" ;;
    esac
}

target_triple() {
    case "$(uname -s)/$(uname -m)" in
        Linux/x86_64 | Linux/amd64)
            printf 'x86_64-unknown-linux-gnu\n'
            ;;
        Linux/aarch64 | Linux/arm64)
            printf 'aarch64-unknown-linux-gnu\n'
            ;;
        Darwin/arm64)
            printf 'aarch64-apple-darwin\n'
            ;;
        Darwin/x86_64)
            # a shell under Rosetta reports x86_64 on Apple silicon, which runs the
            # native build faster
            if [ "$(sysctl -n hw.optional.arm64 2>/dev/null || true)" = 1 ]; then
                printf 'aarch64-apple-darwin\n'
            else
                printf 'x86_64-apple-darwin\n'
            fi
            ;;
        *)
            return 1
            ;;
    esac
}

# true when the dotted version $1 is at least $2, comparing major then minor
version_at_least() {
    have_major=${1%%.*}
    have_minor=${1#*.}
    have_minor=${have_minor%%.*}
    want_major=${2%%.*}
    want_minor=${2#*.}
    case "$have_major$have_minor" in
        "" | *[!0-9]*) return 1 ;;
    esac
    [ "$have_major" -gt "$want_major" ] \
        || { [ "$have_major" -eq "$want_major" ] && [ "$have_minor" -ge "$want_minor" ]; }
}

# the Linux build links glibc, so a musl system such as Alpine, or an older glibc, can't
# load it; getconf answers only on glibc
check_glibc() {
    glibc=$(getconf GNU_LIBC_VERSION 2>/dev/null || true)
    glibc=${glibc#glibc }
    if [ -z "$glibc" ]; then
        err "the Linux build needs glibc $GLIBC_FLOOR or newer, and this system has none (musl?); build from source with: cargo install blob-beam"
    fi
    if ! version_at_least "$glibc" "$GLIBC_FLOOR"; then
        err "the Linux build needs glibc $GLIBC_FLOOR or newer, and this system has $glibc; build from source with: cargo install blob-beam"
    fi
}

# sha256sum is missing on macOS, where shasum prints the same "<hash>  <file>" line
sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | cut -d ' ' -f 1
    else
        shasum -a 256 "$1" | cut -d ' ' -f 1
    fi
}

main() {
    version=${BLOB_BEAM_VERSION:-}
    dest=${BLOB_BEAM_INSTALL_DIR:-}
    while [ $# -gt 0 ]; do
        case "$1" in
            --version | --install-dir)
                case "${2:-}" in
                    "" | -*) err "$1 needs a value" ;;
                esac
                if [ "$1" = --version ]; then version=$2; else dest=$2; fi
                shift
                ;;
            --version=*)
                version=${1#*=}
                ;;
            --install-dir=*)
                dest=${1#*=}
                ;;
            -h | --help)
                help
                return 0
                ;;
            *)
                err "unknown option: $1 (see --help)"
                ;;
        esac
        shift
    done

    for tool in curl tar mktemp uname cut cp chmod mv rm mkdir awk; do
        need "$tool"
    done
    if ! command -v sha256sum >/dev/null 2>&1 && ! command -v shasum >/dev/null 2>&1; then
        err "need sha256sum or shasum (command not found)"
    fi

    target=$(target_triple) \
        || err "no release build for $(uname -s)/$(uname -m); the releases cover Linux and macOS on x86_64 and arm64. Build from source with: cargo install blob-beam"
    case "$target" in
        *-linux-gnu) check_glibc ;;
    esac

    if [ -z "$dest" ]; then
        [ -n "${HOME:-}" ] || err "HOME is not set; pass --install-dir"
        dest=$HOME/.local/bin
    fi
    dest=$(expand_home "$dest")

    tag=$(release_tag "$version")
    if [ -z "$tag" ]; then
        # /releases/latest redirects to the newest published stable release's tag page
        latest=$(fetch -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest") \
            || err "could not look up the latest release of $REPO"
        case "$latest" in
            */releases/tag/v*) tag=${latest##*/} ;;
            *) err "no published release of $REPO found" ;;
        esac
    fi

    base=${BLOB_BEAM_DOWNLOAD_URL:-https://github.com/$REPO/releases/download}
    archive="$BIN-$tag-$target.tar.gz"
    url="$base/$tag/$archive"
    say "installing $BIN $tag for $target"

    trap cleanup EXIT
    trap 'exit 1' HUP INT TERM
    td=$(mktemp -d 2>/dev/null || mktemp -d -t blob-beam-install) \
        || err "could not create a temporary directory"

    say "downloading $url"
    fetch -o "$td/$archive" "$url" || err "could not download $url"
    fetch -o "$td/$archive.sha256" "$url.sha256" || err "could not download $url.sha256"

    # one "<hash>  <file>" line, sha256sum's format; a leading * marks binary mode
    expected=$(awk -v f="$archive" '$2 == f || $2 == "*" f { print $1; exit }' "$td/$archive.sha256")
    actual=$(sha256_of "$td/$archive")
    if [ -z "$expected" ] || [ "$expected" != "$actual" ]; then
        err "checksum mismatch for $archive: expected ${expected:-nothing}, got $actual"
    fi

    mkdir "$td/unpacked" || err "could not create a directory in $td"
    tar -xzf "$td/$archive" -C "$td/unpacked" "$BIN" || err "could not extract $BIN from $archive"
    if [ ! -f "$td/unpacked/$BIN" ] || [ -L "$td/unpacked/$BIN" ]; then
        err "$archive does not hold a $BIN binary"
    fi

    mkdir -p "$dest" || err "could not create $dest"
    # mv would put the binary inside a directory there instead of replacing it
    if [ -d "$dest/$BIN" ]; then
        err "$dest/$BIN is a directory"
    fi
    # the binary is staged beside its final path, run once, then renamed over the old
    # one, so a failed download or a binary this system can't run leaves the old install
    # in place, and a running blob-beam can be replaced; mktemp makes the file with an
    # unpredictable name and cp writes into it
    staged=$(mktemp "$dest/.$BIN.XXXXXX") || err "could not create a file in $dest"
    cp "$td/unpacked/$BIN" "$staged" || err "could not write $staged"
    chmod 0755 "$staged" || err "could not make $staged executable"
    installed=$("$staged" --version </dev/null 2>&1) \
        || err "the downloaded $BIN does not run on this system: $installed"
    mv -f "$staged" "$dest/$BIN" || err "could not move $BIN into $dest"
    staged=""

    say "installed $installed to $dest/$BIN"

    case ":${PATH:-}:" in
        *:"$dest":*)
            found=$(command -v "$BIN" 2>/dev/null || true)
            if [ -n "$found" ] && [ "$found" != "$dest/$BIN" ]; then
                say "warning: $found comes first on PATH, so $BIN runs that one"
            fi
            ;;
        *)
            say "$dest is not on PATH; add it in your shell's startup file:"
            say "    export PATH=\"$dest:\$PATH\""
            ;;
    esac
}

main "$@"
