set shell := ["bash", "-euo", "pipefail", "-c"]

default: check

check: check-rust check-ts check-go

check-rust:
    cd rust && cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
    cd rust && cargo check -p clio-core --target wasm32-unknown-unknown

check-ts:
    cd ts && npm test

check-go:
    cd go && go vet ./... && go test -race ./...

build-cli:
    cd rust && cargo build --release -p clio-cli
