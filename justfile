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

check: fmt clippy test lib-deps

# local throughput harness comparing the reference schedule against P3a's global scheduler
bench-upload:
    cargo test --release --test bench_upload -- --ignored --nocapture
