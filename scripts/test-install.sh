#!/usr/bin/env bash
# Tests install.sh against releases laid out in a temporary directory and read through
# BLOB_BEAM_DOWNLOAD_URL as file:// URLs. uname, sysctl and getconf are replaced on PATH,
# so every platform's target detection and the glibc check run on any machine.
#
#   scripts/test-install.sh
#       every case against fake archives, whose blob-beam is a shell script, with
#       install.sh run by sh and by bash
#   scripts/test-install.sh --dist DIR --target TARGET
#       the real archive scripts/dist.sh wrote to DIR for TARGET, which this machine must
#       be able to run: it installs, runs, and is refused under a wrong checksum
set -euo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
install_sh=$root/install.sh

dist=""
dist_target=""
while [ $# -gt 0 ]; do
    case "$1" in
        --dist) dist=$2; shift ;;
        --target) dist_target=$2; shift ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
    shift
done
if [ -n "$dist" ] && [ -z "$dist_target" ]; then
    echo "--dist needs --target" >&2
    exit 2
fi

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

# the shims fall through to the real commands unless a FAKE_ variable is set
real_uname=$(command -v uname)
real_getconf=$(command -v getconf || echo /nonexistent/getconf)
shims=$work/shims
mkdir -p "$shims"
cat >"$shims/uname" <<EOF
#!/bin/sh
case "\${1:-}" in
    -s) [ -n "\${FAKE_UNAME_S:-}" ] && { printf '%s\n' "\$FAKE_UNAME_S"; exit 0; } ;;
    -m) [ -n "\${FAKE_UNAME_M:-}" ] && { printf '%s\n' "\$FAKE_UNAME_M"; exit 0; } ;;
esac
exec "$real_uname" "\$@"
EOF
# FAKE_ARM64 is what Apple silicon (1) or an Intel Mac (0) reports; unset fails, as on Linux
cat >"$shims/sysctl" <<'EOF'
#!/bin/sh
[ -n "${FAKE_ARM64:-}" ] && { printf '%s\n' "$FAKE_ARM64"; exit 0; }
exit 1
EOF
# FAKE_GLIBC set to a version reports that glibc, set empty reports none, as on musl
cat >"$shims/getconf" <<EOF
#!/bin/sh
if [ "\${FAKE_GLIBC-unset}" = unset ]; then exec "$real_getconf" "\$@"; fi
if [ "\${1:-}" = GNU_LIBC_VERSION ] && [ -n "\$FAKE_GLIBC" ]; then
    printf 'glibc %s\n' "\$FAKE_GLIBC"
    exit 0
fi
exit 1
EOF
chmod +x "$shims"/*

passed=0
failed=0
pass() { passed=$((passed + 1)); }
fail() {
    failed=$((failed + 1))
    echo "FAIL: $1" >&2
    if [ -f "$work/log" ]; then sed 's/^/    | /' "$work/log" >&2; fi
}

sha256_line() {
    if command -v sha256sum >/dev/null 2>&1; then sha256sum "$1"; else shasum -a 256 "$1"; fi
}

# a release with one archive at releases/<tag>/, whose blob-beam prints the version or,
# when broken, fails
fake_release() {
    local tag=$1 target=$2 kind=${3:-ok}
    local dir="$work/releases/$tag" stage
    local name="blob-beam-$tag-$target.tar.gz"
    stage=$(mktemp -d "$work/stage.XXXXXX")
    if [ "$kind" = broken ]; then
        printf '#!/bin/sh\necho "cannot execute binary file" >&2\nexit 126\n' >"$stage/blob-beam"
    else
        printf '#!/bin/sh\necho "blob-beam %s"\n' "${tag#v}" >"$stage/blob-beam"
    fi
    chmod +x "$stage/blob-beam"
    echo license >"$stage/LICENSE"
    mkdir -p "$dir"
    COPYFILE_DISABLE=1 tar -czf "$dir/$name" -C "$stage" blob-beam LICENSE
    (cd "$dir" && sha256_line "$name" >"$name.sha256")
    rm -rf "$stage"
}

# runs install.sh with `shell` and the variables given as NAME=value before the
# options; sets $status and writes the output to $work/log. A `pipe:` shell, such as
# pipe:bash, reads the script from stdin as `curl ... | bash -s -- <options>` does. TMPDIR
# is a fresh directory, so a leftover temporary file shows up in $work/tmp afterwards
run_install() {
    local shell=$1
    shift
    local vars=()
    while [ $# -gt 0 ] && [[ "$1" == *=* ]] && [[ "$1" != -* ]]; do
        vars+=("$1")
        shift
    done
    local command input=/dev/null
    case "$shell" in
        pipe:*) command=("${shell#pipe:}" -s -- "$@"); input=$install_sh ;;
        *) command=("$shell" "$install_sh" "$@") ;;
    esac
    rm -rf "$work/tmp"
    mkdir -p "$work/tmp" "$work/home"
    status=0
    env -u BLOB_BEAM_VERSION -u BLOB_BEAM_INSTALL_DIR \
        PATH="$shims:$PATH" HOME="$work/home" TMPDIR="$work/tmp" \
        BLOB_BEAM_DOWNLOAD_URL="file://$work/releases" ${vars[@]+"${vars[@]}"} \
        "${command[@]}" <"$input" >"$work/log" 2>&1 || status=$?
}

# a staged .blob-beam.XXXXXX install.sh left behind
has_staged() {
    local file
    for file in "$1"/.blob-beam.*; do
        if [ -e "$file" ]; then return 0; fi
    done
    return 1
}

expect_ok() {
    local what=$1 bin=$2 version=$3
    if [ "$status" -ne 0 ]; then fail "$what: exit $status"; return; fi
    local out
    out=$("$bin" --version 2>&1 || true)
    if [ "$out" != "blob-beam $version" ]; then fail "$what: $bin --version printed '$out'"; return; fi
    if [ -n "$(ls -A "$work/tmp")" ]; then fail "$what: left files in TMPDIR"; return; fi
    if has_staged "$(dirname "$bin")"; then fail "$what: left a staged file"; return; fi
    pass
}

expect_err() {
    local what=$1 message=$2
    if [ "$status" -eq 0 ]; then fail "$what: succeeded"; return; fi
    if ! grep -qF -- "$message" "$work/log"; then fail "$what: no '$message' in the output"; return; fi
    if [ -n "$(ls -A "$work/tmp")" ]; then fail "$what: left files in TMPDIR"; return; fi
    pass
}

# a failed install must leave the binary already there alone
expect_kept() {
    local what=$1 dest=$2
    if [ "$(cat "$dest/blob-beam")" != old ]; then fail "$what: replaced the old binary"; return; fi
    if has_staged "$dest"; then fail "$what: left a staged file"; return; fi
    pass
}

old_install() {
    rm -rf "$1"
    mkdir -p "$1"
    printf 'old' >"$1/blob-beam"
}

# uname -s, uname -m and hw.optional.arm64 for each target
platform_of() {
    case "$1" in
        x86_64-unknown-linux-gnu) echo "Linux x86_64 -" ;;
        aarch64-unknown-linux-gnu) echo "Linux aarch64 -" ;;
        aarch64-apple-darwin) echo "Darwin arm64 1" ;;
        x86_64-apple-darwin) echo "Darwin x86_64 0" ;;
        *) echo "no platform for $1" >&2; exit 2 ;;
    esac
}

platform_vars() {
    local s m arm64
    read -r s m arm64 <<<"$(platform_of "$1")"
    vars=("FAKE_UNAME_S=$s" "FAKE_UNAME_M=$m")
    if [ "$arm64" != - ]; then vars+=("FAKE_ARM64=$arm64"); fi
}

fake_suite() {
    local shell=$1 dest="$work/dest"
    local linux=(FAKE_UNAME_S=Linux FAKE_UNAME_M=x86_64 FAKE_GLIBC=2.39)
    rm -rf "$work/releases"
    fake_release v9.9.9 x86_64-unknown-linux-gnu

    # uname -s, uname -m, hw.optional.arm64 and the archive each must pick
    local row s m arm64 target
    for row in \
        "Linux x86_64 - x86_64-unknown-linux-gnu" \
        "Linux amd64 - x86_64-unknown-linux-gnu" \
        "Linux aarch64 - aarch64-unknown-linux-gnu" \
        "Linux arm64 - aarch64-unknown-linux-gnu" \
        "Darwin arm64 - aarch64-apple-darwin" \
        "Darwin x86_64 0 x86_64-apple-darwin" \
        "Darwin x86_64 - x86_64-apple-darwin" \
        "Darwin x86_64 1 aarch64-apple-darwin"; do
        read -r s m arm64 target <<<"$row"
        rm -rf "$work/releases" "$dest"
        fake_release v9.9.9 "$target"
        local platform=("FAKE_UNAME_S=$s" "FAKE_UNAME_M=$m" FAKE_GLIBC=2.39)
        if [ "$arm64" != - ]; then platform+=("FAKE_ARM64=$arm64"); fi
        run_install "$shell" "${platform[@]}" --version 9.9.9 --install-dir "$dest"
        expect_ok "$shell: $s/$m (arm64 $arm64) installs $target" "$dest/blob-beam" 9.9.9
        if ! grep -qF "for $target" "$work/log"; then fail "$shell: $s/$m picked another target"; fi
    done

    for row in "FreeBSD amd64" "Linux riscv64" "Linux armv7l" "MINGW64_NT-10.0 x86_64"; do
        read -r s m <<<"$row"
        run_install "$shell" "FAKE_UNAME_S=$s" "FAKE_UNAME_M=$m" --version 9.9.9 --install-dir "$dest"
        expect_err "$shell: $s/$m is refused" "no release build for $s/$m"
    done

    rm -rf "$work/releases"
    fake_release v9.9.9 x86_64-unknown-linux-gnu
    local archive="$work/releases/v9.9.9/blob-beam-v9.9.9-x86_64-unknown-linux-gnu.tar.gz"

    # every way to name the version and the directory
    rm -rf "$dest"
    run_install "$shell" "${linux[@]}" --version v9.9.9 --install-dir "$dest"
    expect_ok "$shell: --version v9.9.9" "$dest/blob-beam" 9.9.9
    rm -rf "$dest"
    run_install "$shell" "${linux[@]}" --version=9.9.9 --install-dir="$dest"
    expect_ok "$shell: --version= and --install-dir=" "$dest/blob-beam" 9.9.9
    rm -rf "$dest"
    run_install "$shell" "${linux[@]}" BLOB_BEAM_VERSION=v9.9.9 BLOB_BEAM_INSTALL_DIR="$dest"
    expect_ok "$shell: BLOB_BEAM_VERSION and BLOB_BEAM_INSTALL_DIR" "$dest/blob-beam" 9.9.9
    rm -rf "${work:?}/home"
    run_install "$shell" "${linux[@]}" --version 9.9.9
    expect_ok "$shell: default ~/.local/bin" "$work/home/.local/bin/blob-beam" 9.9.9
    run_install "$shell" "${linux[@]}" --version 9.9.9 '--install-dir=~/tools'
    expect_ok "$shell: --install-dir=~/tools" "$work/home/tools/blob-beam" 9.9.9

    # the PATH hint, and a replaced binary
    old_install "$dest"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_ok "$shell: replaces an old binary" "$dest/blob-beam" 9.9.9
    if grep -qF "export PATH=\"$dest:\$PATH\"" "$work/log"; then pass; else fail "$shell: no PATH hint"; fi
    run_install "$shell" "${linux[@]}" "PATH=$shims:$dest:$PATH" --version 9.9.9 --install-dir "$dest"
    expect_ok "$shell: install into a PATH directory" "$dest/blob-beam" 9.9.9
    if grep -qF "not on PATH" "$work/log"; then fail "$shell: PATH hint for a PATH directory"; else pass; fi

    # a wrong checksum, a checksum for another file, and none at all keep the old binary
    local good
    good=$(cat "$archive.sha256")
    old_install "$dest"
    printf '%064d  %s\n' 0 "$(basename "$archive")" >"$archive.sha256"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: wrong checksum" "checksum mismatch for blob-beam-v9.9.9-x86_64-unknown-linux-gnu.tar.gz"
    expect_kept "$shell: wrong checksum" "$dest"
    old_install "$dest"
    printf '%s  other.tar.gz\n' "${good%% *}" >"$archive.sha256"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: checksum of another file" "expected nothing"
    expect_kept "$shell: checksum of another file" "$dest"
    old_install "$dest"
    rm "$archive.sha256"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: no checksum file" "could not download"
    expect_kept "$shell: no checksum file" "$dest"
    printf '%s\n' "$good" >"$archive.sha256"
    # a corrupted archive under its original checksum
    old_install "$dest"
    printf 'x' >>"$archive"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: corrupted archive" "checksum mismatch"
    expect_kept "$shell: corrupted archive" "$dest"

    # the documented entry point, the script piped into the shell
    rm -rf "$work/releases"
    fake_release v9.9.9 x86_64-unknown-linux-gnu
    old_install "$dest"
    run_install "pipe:$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_ok "$shell: piped install" "$dest/blob-beam" 9.9.9
    run_install "pipe:$shell" "${linux[@]}" "BLOB_BEAM_VERSION=9.9.9" "BLOB_BEAM_INSTALL_DIR=$dest"
    expect_ok "$shell: piped install without options" "$dest/blob-beam" 9.9.9

    # a directory, or a symlink to one, where the binary goes is refused, not filled
    for kind in directory symlink; do
        rm -rf "$dest" "$work/elsewhere"
        mkdir -p "$dest" "$work/elsewhere"
        if [ "$kind" = directory ]; then
            mkdir "$dest/blob-beam"
        else
            ln -s "$work/elsewhere" "$dest/blob-beam"
        fi
        run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
        expect_err "$shell: $kind at the binary's path" "$dest/blob-beam is a directory"
        if [ -n "$(ls -A "$work/elsewhere")" ] || [ -n "$(ls -A "$dest/blob-beam")" ] || has_staged "$dest"; then
            fail "$shell: $kind at the binary's path: wrote a file"
        else
            pass
        fi
    done
    rm -rf "$dest" "$work/elsewhere"

    # a binary that can't run on this system is never moved into place
    rm -rf "$work/releases"
    fake_release v9.9.9 x86_64-unknown-linux-gnu broken
    old_install "$dest"
    run_install "$shell" "${linux[@]}" --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: broken binary" "does not run on this system"
    expect_kept "$shell: broken binary" "$dest"

    # glibc: the floor runs, older and none are refused before downloading
    rm -rf "$work/releases" "$dest"
    fake_release v9.9.9 x86_64-unknown-linux-gnu
    run_install "$shell" FAKE_UNAME_S=Linux FAKE_UNAME_M=x86_64 FAKE_GLIBC=2.28 --version 9.9.9 --install-dir "$dest"
    expect_ok "$shell: glibc 2.28" "$dest/blob-beam" 9.9.9
    run_install "$shell" FAKE_UNAME_S=Linux FAKE_UNAME_M=x86_64 FAKE_GLIBC=3.0 --version 9.9.9 --install-dir "$dest"
    expect_ok "$shell: glibc 3.0" "$dest/blob-beam" 9.9.9
    run_install "$shell" FAKE_UNAME_S=Linux FAKE_UNAME_M=x86_64 FAKE_GLIBC=2.27 --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: glibc 2.27" "this system has 2.27"
    run_install "$shell" FAKE_UNAME_S=Linux FAKE_UNAME_M=x86_64 FAKE_GLIBC=1.99 --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: glibc 1.99" "this system has 1.99"
    run_install "$shell" FAKE_UNAME_S=Linux FAKE_UNAME_M=aarch64 FAKE_GLIBC= --version 9.9.9 --install-dir "$dest"
    expect_err "$shell: no glibc" "this system has none"

    # bad input
    run_install "$shell" "${linux[@]}" --version 1.2.3 --install-dir "$dest"
    expect_err "$shell: missing release" "could not download file://$work/releases/v1.2.3/"
    run_install "$shell" "${linux[@]}" --version '1.0;rm -rf x' --install-dir "$dest"
    expect_err "$shell: unsafe version" "not a release version"
    run_install "$shell" "${linux[@]}" --version nightly --install-dir "$dest"
    expect_err "$shell: version without a number" "not a release version"
    run_install "$shell" "${linux[@]}" --version
    expect_err "$shell: --version without a value" "--version needs a value"
    run_install "$shell" "${linux[@]}" --install-dir --version 9.9.9
    expect_err "$shell: --install-dir without a value" "--install-dir needs a value"
    run_install "$shell" "${linux[@]}" --to "$dest"
    expect_err "$shell: unknown option" "unknown option: --to"
    run_install "$shell" "${linux[@]}" --help
    if [ "$status" -eq 0 ] && grep -qF -- "--install-dir DIR" "$work/log"; then pass; else fail "$shell: --help"; fi
}

real_suite() {
    local target=$1 dest="$work/dest" archive version tag vars
    archive=$(cd "$dist" && ls blob-beam-v*-"$target".tar.gz)
    tag=${archive#blob-beam-}
    tag=${tag%-"$target".tar.gz}
    version=${tag#v}
    mkdir -p "$work/releases/$tag"
    cp "$dist/$archive" "$dist/$archive.sha256" "$work/releases/$tag/"
    platform_vars "$target"

    old_install "$dest"
    run_install sh "${vars[@]}" --version "$version" --install-dir "$dest"
    expect_ok "$target: installs $archive" "$dest/blob-beam" "$version"
    cat "$work/log"

    old_install "$dest"
    printf '%064d  %s\n' 0 "$archive" >"$work/releases/$tag/$archive.sha256"
    run_install sh "${vars[@]}" --version "$version" --install-dir "$dest"
    expect_err "$target: wrong checksum" "checksum mismatch for $archive"
    expect_kept "$target: wrong checksum" "$dest"
}

if [ -n "$dist" ]; then
    dist=$(cd "$dist" && pwd)
    real_suite "$dist_target"
else
    for shell in sh bash; do
        fake_suite "$shell"
    done
fi

echo "$passed passed, $failed failed"
[ "$failed" -eq 0 ]
