fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

clippy:
    cargo clippy --all-targets -- -D warnings
    cargo clippy --all-targets --no-default-features -- -D warnings
    cargo clippy --all-targets --all-features -- -D warnings

test:
    cargo test
    cargo test --no-default-features
    cargo test --all-features

# keep the CLI's dependencies out of library-only builds
lib-deps:
    #!/usr/bin/env bash
    set -euo pipefail
    deps=$(cargo tree --no-default-features -e normal,build --prefix none)
    if grep -E '^(clap|color-eyre) ' <<<"$deps"; then
        echo "CLI dependency found in a --no-default-features build" >&2
        exit 1
    fi
    # unless the opt-in `mmap` feature asks, no hash may map a file into memory: mapping several
    # large files at once can push a host into swap, and a file truncated under a map raises SIGBUS
    for flags in "" "--no-default-features" "--features http2"; do
        features=$(cargo tree $flags -e features -i blake3 --prefix none)
        if grep -F 'blake3 feature "mmap"' <<<"$features"; then
            echo "blake3 is built with its mmap feature without blob-beam's mmap feature ($flags)" >&2
            exit 1
        fi
    done

check: fmt clippy test lib-deps

# local upload harness comparing a per-file schedule against the global scheduler
bench-upload:
    cargo test --release --test bench_upload -- --ignored --nocapture bench_upload_scheduler_vs_reference

# local read-path run against a sink with a high per-connection cap; knobs in tests/bench_upload.rs
bench-read-path:
    cargo test --release --test bench_upload -- --ignored --nocapture --exact bench_read_path

# BLAKE3 hash-ahead throughput of one local file, from disk and from page cache
bench-hash file:
    BLOB_BEAM_HASH_BENCH_FILE={{file}} cargo test --release --lib -- --ignored --nocapture bench_hash_throughput

# build the crate as crates.io receives it, then build it as a dependency with each
# feature set, the way a downstream crate would
package *args:
    #!/usr/bin/env bash
    set -euo pipefail
    # cargo package writes under the effective target directory, which
    # CARGO_TARGET_DIR or build.target-dir can move away from ./target
    target=$(cargo metadata --format-version 1 --no-deps | jq -r .target_directory)
    rm -rf "$target/package"
    cargo package --locked {{args}}
    crate=$(find "$target/package" -maxdepth 1 -name 'blob-beam-*.crate' -print -quit)
    test -n "$crate"
    # crates.io rejects uploads over 10 MiB unless it raises the crate's limit
    size=$(wc -c < "$crate")
    echo "$(basename "$crate"): $size bytes"
    test "$size" -le $((10 * 1024 * 1024))

    work=$(mktemp -d)
    trap 'rm -rf "$work"' EXIT
    tar -xzf "$crate" -C "$work"
    package=$(find "$work" -mindepth 1 -maxdepth 1 -type d -print -quit)
    # each consumer is its own workspace in a new directory, so keep its build files
    # in this target too rather than in a fresh build directory per run
    export CARGO_TARGET_DIR="$target/package-consumers"
    export CARGO_BUILD_BUILD_DIR="$CARGO_TARGET_DIR/build"

    consumer() {
        local name=$1 dependency=$2 source=$3
        mkdir -p "$work/$name/src"
        printf '[package]\nname = "consumer-%s"\nversion = "0.0.0"\nedition = "2024"\npublish = false\n\n[workspace]\n\n[dependencies]\nblob-beam = %s\n' \
            "$name" "$dependency" > "$work/$name/Cargo.toml"
        printf '%s\n' "$source" > "$work/$name/src/lib.rs"
        echo "building the packaged crate as a dependency: $name"
        cargo build --manifest-path "$work/$name/Cargo.toml"
    }

    fetcher='pub fn fetcher() -> bool {
        blob_beam::Fetcher::new(blob_beam::FetchConfig::default(), blob_beam::engine::silent()).is_ok()
    }'
    # a library-only dependent must not pull in the CLI's dependencies
    library_only() {
        local name=$1 dependency=$2
        consumer "$name" "$dependency" "$fetcher"
        deps=$(cargo tree --manifest-path "$work/$name/Cargo.toml" -e normal,build --prefix none)
        if grep -E '^(clap|color-eyre) ' <<<"$deps"; then
            echo "CLI dependency found in the $name dependent" >&2
            exit 1
        fi
    }
    library_only library "{ path = \"$package\", default-features = false }"
    library_only library-http2 "{ path = \"$package\", default-features = false, features = [\"http2\"] }"
    consumer cli "{ path = \"$package\" }" "$fetcher
    pub fn run() -> blob_beam::cli::Result<()> {
        blob_beam::cli::run_as(\"my-fetch\")
    }"
    consumer all "{ path = \"$package\", features = [\"http2\"] }" "$fetcher"

# the docs.rs build, with every rustdoc warning an error
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

# local bulk download run against an in-process range server; knobs in tests/bench_download.rs
bench-download:
    cargo test --release --test bench_download -- --ignored --nocapture --exact bench_download

# local multi-VIP run comparing system resolution with the DNS pool; knobs in tests/bench_dns_pool.rs
bench-dns-pool:
    NO_PROXY="vips.test${NO_PROXY:+,$NO_PROXY}" cargo test --release --test bench_dns_pool -- --ignored --nocapture --exact bench_dns_pool
