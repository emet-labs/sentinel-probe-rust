# Tasks for this published mirror of the Sentinel Rust Probe SDK (#160, ADR-0032).
#
# Run inside the Devbox shell: `devbox install` once, then `devbox shell`. These recipes
# reuse the canonical gate names of Sentinel's source repository, scoped to this one
# language. The generated proto types under src/proto/ are committed here, so no recipe
# generates anything; regenerating is described in CONTRIBUTING.md. The conformance suites
# read the shared fixtures from testdata/ at the repository root. The same-machine periphery
# test needs the closed Sentinel core and skips here (it runs in the source repository).

build:
    cargo build --locked --all-targets --all-features

test:
    cargo test --locked --all-features
    cargo package --locked --allow-dirty

lint:
    cargo clippy --locked --all-targets --all-features -- -D warnings

fmt-check:
    cargo fmt --check
