fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

clippy:
    cargo clippy --all-targets -- -D warnings
    cargo clippy --all-targets --no-default-features -- -D warnings
    cargo clippy --all-targets --no-default-features --features cli -- -D warnings
    cargo clippy --all-targets --no-default-features --features gcs-grpc -- -D warnings
    cargo clippy --all-targets --all-features -- -D warnings

test:
    cargo test
    cargo test --no-default-features
    cargo test --no-default-features --features cli
    cargo test --no-default-features --features gcs-grpc
    cargo test --all-features

# keep the CLI's dependencies out of library-only builds
lib-deps:
    #!/usr/bin/env bash
    set -euo pipefail
    for mode in default library http2 gcs-grpc cli; do
        flags=(--no-default-features)
        case "$mode" in
            default) flags=() ;;
            library) ;;
            *) flags+=(--features "$mode") ;;
        esac
        deps=$(cargo tree --locked "${flags[@]}" -e normal,build --prefix none)
        if [[ $mode != default && $mode != cli ]] && grep -E '^(clap|color-eyre) ' <<<"$deps"; then exit 1; fi
        if [[ $mode != default && $mode != gcs-grpc ]] && grep -E '^(tonic|prost|tokio-stream)(-| )' <<<"$deps"; then exit 1; fi
        features=$(cargo tree --locked "${flags[@]}" -e features -i blake3 --prefix none)
        if grep -F 'blake3 feature "mmap"' <<<"$features"; then exit 1; fi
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
    cli="$fetcher
    pub fn run() -> blob_beam::cli::Result<()> {
        blob_beam::cli::run_as(\"my-fetch\")
    }"
    for name in library library-http2 library-grpc cli; do
        source=$fetcher
        case "$name" in
            library) features='' ;;
            library-http2) features='"http2"' ;;
            library-grpc) features='"gcs-grpc"' ;;
            cli) features='"cli"'; source=$cli ;;
        esac
        consumer "$name" "{ path = \"$package\", default-features = false, features = [$features] }" "$source"
        manifest="$work/$name/Cargo.toml"
        deps=$(cargo tree --manifest-path "$manifest" -e normal,build --prefix none)
        if [[ $name != cli ]] && grep -E '^(clap|color-eyre) ' <<<"$deps"; then exit 1; fi
        if [[ $name != library-grpc ]] && grep -E '^(tonic|prost|tokio-stream)(-| )' <<<"$deps"; then exit 1; fi
        tree=$(cargo tree --manifest-path "$manifest" -e features -i blake3 --prefix none)
        if grep -F 'blake3 feature "mmap"' <<<"$tree"; then exit 1; fi
    done
    consumer default "{ path = \"$package\" }" "$cli"
    consumer all "{ path = \"$package\", features = [\"http2\", \"mmap\"] }" "$cli"

# the release archive for one target, as the Package workflow builds and checks it, in
# dist/; Linux targets need zig and cargo-zigbuild
dist target:
    scripts/dist.sh {{target}} dist
    scripts/check-dist.sh dist {{target}}

# install.sh's checks: ShellCheck, and its tests against fake releases under sh and bash
test-install:
    shellcheck install.sh scripts/*.sh
    scripts/test-install.sh

# the docs.rs build, with every rustdoc warning an error
doc:
    RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features

# local bulk download run against an in-process range server; knobs in tests/bench_download.rs
bench-download:
    cargo test --release --test bench_download -- --ignored --nocapture --exact bench_download

# local multi-VIP run comparing system resolution with the DNS pool; knobs in tests/bench_dns_pool.rs
bench-dns-pool:
    NO_PROXY="vips.test${NO_PROXY:+,$NO_PROXY}" cargo test --release --test bench_dns_pool -- --ignored --nocapture --exact bench_dns_pool
