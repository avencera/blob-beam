#!/usr/bin/env bash
# Installs a release archive from scripts/dist.sh with cargo-binstall, reading this
# repository's [package.metadata.binstall], so the pkg-url template, archive name and
# bin-dir are checked against the real archive before a release:
#
#   scripts/test-binstall.sh --dist DIR --target TARGET
#
# A local HTTPS server stands in for GitHub: the manifest's repository URL is pointed at
# it, and cargo-binstall (which refuses plain HTTP) trusts its throwaway CA through
# --root-certificates. macOS's verifier refuses a self-signed server certificate as its
# own root, so the CA signs a separate server certificate. Needs cargo-binstall, openssl
# and python3
set -euo pipefail

dist=""
target=""
while [ $# -gt 0 ]; do
    case "$1" in
        --dist) dist=$2; shift ;;
        --target) target=$2; shift ;;
        *) echo "unknown option: $1" >&2; exit 2 ;;
    esac
    shift
done
if [ -z "$dist" ] || [ -z "$target" ]; then
    echo "usage: scripts/test-binstall.sh --dist DIR --target TARGET" >&2
    exit 2
fi

root=$(cd "$(dirname "$0")/.." && pwd)
dist=$(cd "$dist" && pwd)
version=$(cd "$root" && cargo metadata --no-deps --format-version 1 --locked \
    | jq -r '.packages[] | select(.name == "blob-beam") | .version')

work=$(mktemp -d)
server=""
cleanup() {
    if [ -n "$server" ]; then kill "$server" 2>/dev/null || true; fi
    rm -rf "$work"
}
trap cleanup EXIT

# the release layout under a GitHub-shaped repository URL
releases="$work/srv/avencera/blob-beam/releases/download/v$version"
mkdir -p "$releases" "$work/crate" "$work/root"
cp "$dist/blob-beam-v$version-$target.tar.gz" "$releases/"

openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj "/CN=blob-beam test CA" \
    -keyout "$work/ca-key.pem" -out "$work/ca.pem" 2>/dev/null
openssl req -new -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 \
    -keyout "$work/key.pem" -out "$work/server.csr" 2>/dev/null
printf '%s\n' 'basicConstraints = critical, CA:FALSE' \
    'keyUsage = critical, digitalSignature, keyEncipherment' \
    'extendedKeyUsage = serverAuth' 'subjectAltName = IP:127.0.0.1' >"$work/server.ext"
openssl x509 -req -in "$work/server.csr" -CA "$work/ca.pem" -CAkey "$work/ca-key.pem" \
    -CAcreateserial -days 1 -extfile "$work/server.ext" -out "$work/cert.pem" 2>/dev/null

cat >"$work/serve.py" <<'EOF'
import functools, http.server, os, ssl, sys

directory, cert, key, port_file = sys.argv[1:]
handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=directory)
server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain(cert, key)
server.socket = context.wrap_socket(server.socket, server_side=True)
with open(port_file + ".tmp", "w") as f:
    f.write(str(server.server_address[1]))
os.rename(port_file + ".tmp", port_file)
server.serve_forever()
EOF
python3 -I "$work/serve.py" "$work/srv" "$work/cert.pem" "$work/key.pem" "$work/port" \
    >"$work/server.log" 2>&1 &
server=$!
for _ in $(seq 50); do
    [ -f "$work/port" ] && break
    sleep 0.1
done
port=$(cat "$work/port")

# only the repository URL changes, so cargo-binstall reads this manifest's template
sed "s#^repository = .*#repository = \"https://127.0.0.1:$port/avencera/blob-beam\"#" \
    "$root/Cargo.toml" >"$work/crate/Cargo.toml"

# without --targets, cargo-binstall picks the host's targets (gnu before musl on glibc
# Linux); an archive the host runs only under emulation, such as x86_64 macOS on Apple
# silicon, is named explicitly
targets=()
if [ "${BINSTALL_EXPLICIT_TARGET:-}" = 1 ]; then targets=(--targets "$target"); fi

if ! cargo binstall --manifest-path "$work/crate" --root "$work/root" \
    --root-certificates "$work/ca.pem" --no-confirm --no-track \
    --disable-strategies quick-install,compile ${targets[@]+"${targets[@]}"} blob-beam; then
    echo "server log:" >&2
    cat "$work/server.log" >&2
    exit 1
fi

out=$("$work/root/bin/blob-beam" --version)
echo "$out"
test "$out" = "blob-beam $version"
grep -F "GET /avencera/blob-beam/releases/download/v$version/blob-beam-v$version-$target.tar.gz" \
    "$work/server.log"
