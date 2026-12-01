fmt:
    cargo fmt --all

fmt-check:
    cargo fmt --all -- --check

clippy:
    cargo clippy --all-targets -- -D warnings
    cargo clippy --all-targets --no-default-features -- -D warnings
    cargo clippy --all-targets --all-features -- -D warnings
    cargo clippy -p xtask --all-targets -- -D warnings

test:
    cargo test
    cargo test --no-default-features
    cargo test --all-features
    cargo test -p xtask

# keep the CLI's dependencies out of library-only builds
lib-deps:
    cargo xtask check-lib-deps

check: fmt clippy test lib-deps
