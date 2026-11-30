set shell := ["bash", "-euo", "pipefail", "-c"]

default: check

check: check-rust check-ts check-go check-python

check-rust:
    cd rust && cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
    cd rust && cargo check -p clio-core --target wasm32-unknown-unknown

check-ts: build-cli-debug
    cd ts && (test -d node_modules || npm ci --no-audit --no-fund) && npm run typecheck && CLIO_BIN="$(just cli-path)" npm test && npm run build

check-go: build-cli-debug
    cd go && go vet ./... && CLIO_BIN="$(just cli-path)" go test -race ./...

check-python: build-cli-debug
    cd python && PYTHONPATH=src CLIO_BIN="$(just cli-path)" python3 -m unittest discover -s tests -v

# Debug CLI used by the SDK ingest tests.
build-cli-debug:
    cd rust && cargo build -q -p clio-cli

cli-path:
    @echo "$(cd rust && cargo metadata --format-version 1 --no-deps | jq -r .target_directory)/debug/clio"

build-cli:
    cd rust && cargo build --release -p clio-cli
