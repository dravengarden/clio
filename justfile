set shell := ["bash", "-euo", "pipefail", "-c"]

default: check

check: check-rust check-edge check-spec

check-edge:
    cd rust && cargo build --release -p vela-observability-wasm --target wasm32-unknown-unknown
    tsc --noEmit -p edge/cloudflare/tsconfig.json
    tsc -p edge/cloudflare/tsconfig.json
    node --test edge/cloudflare/tests/*.test.mjs

check-rust:
    cd rust && cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
    cd rust && cargo check -p vela-observability-core --target wasm32-unknown-unknown

check-spec:
    python3 scripts/check-openapi-contract.py
    vasco check --strict --require-specs --allow-warning=STALE_CHANGE --allow-warning=OVERLAPPING_CHANGES

cli-path:
    @echo "$(cd rust && cargo metadata --format-version 1 --no-deps | jq -r .target_directory)/debug/vela"

build-cli:
    cd rust && cargo build --release -p vela-observability

# ---------------------------------------------------------------------------
# Release tooling (see docs/releasing.md). These recipes are additive; the
# check* recipes above remain the language gates.

# Static release gate: cargo deny, shellcheck, actionlint, private strings in
# the tree, and the release/workflow contracts. Runs in CI.
release-tooling-check: deny lint-shell lint-workflows scan-private test-release-contracts site-check

deny:
    cargo deny --manifest-path rust/Cargo.toml check --config deny.toml

lint-shell:
    files=(); for f in scripts/* tests/*/*.sh; do head -n 1 "$f" | grep -Eq '^#!.*/(env )?(ba)?sh' && files+=("$f"); done; shellcheck "${files[@]}"

lint-workflows:
    actionlint

# Build the website and check its links.
site-check:
    #!/usr/bin/env bash
    set -euo pipefail
    out=$(mktemp -d); trap 'rm -rf "$out"' EXIT
    scripts/build-site "$out"

# Build the website into a directory for a local preview.
site-build out:
    scripts/build-site {{out}}

scan-private:
    python3 tests/package/scan-private-strings.py --tree .

test-release-contracts:
    python3 -c 'import sys; [compile(open(p, encoding="utf-8").read(), p, "exec") for p in sys.argv[1:]]' scripts/release-matrix scripts/release-version scripts/registry-state scripts/create-release-archive.py scripts/build-site tests/package/scan-private-strings.py packaging/pypi/vela-observability/setup.py packaging/pypi/vela-observability/vela/__init__.py
    node --check packaging/npm/vela-observability/bin/vela.js
    scripts/release-version >/dev/null
    tests/release/workflows.sh
    tests/release/render-notes.sh
    tests/release/matrix.sh
    tests/release/archive.sh

# Build the complete artifact set (needs VELA_MACOS_BUILD_HOST for the macOS
# archive) into an empty directory.
release-build dist:
    scripts/build-release-assets {{dist}}

# Linux-only partial build for local verification; never publishable.
release-build-linux dist:
    scripts/build-release-assets --skip-macos {{dist}}

# Install and verify every artifact in a built release directory. For a
# --skip-macos build, export VELA_RELEASE_EXCLUDE_TARGETS=aarch64-apple-darwin.
release-verify dist:
    #!/usr/bin/env bash
    set -euo pipefail
    version=$(scripts/release-version)
    read -r -a excluded <<<"${VELA_RELEASE_EXCLUDE_TARGETS:-}"
    args=(); for t in "${excluded[@]}"; do args+=(--exclude-target "$t"); done
    scripts/release-matrix check "$version" "{{dist}}" "${args[@]}"
    tests/package/run-acceptance.sh "{{dist}}" "$version" x86_64-unknown-linux-musl 'Advanced Micro Devices X86-64'
    nix shell --inputs-from . nixpkgs#qemu -c \
      tests/package/run-acceptance.sh "{{dist}}" "$version" aarch64-unknown-linux-musl AArch64 qemu-aarch64
    if [[ " ${excluded[*]} " != *" aarch64-apple-darwin "* ]]; then
      work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
      (cd "{{dist}}" && sha256sum -c "vela-$version-aarch64-apple-darwin.tar.gz.sha256")
      tar -xzf "{{dist}}/vela-$version-aarch64-apple-darwin.tar.gz" -C "$work"
      tests/package/check-artifact-hygiene.sh "$work/vela-$version-aarch64-apple-darwin/vela" macos-executable
      python3 tests/package/scan-private-strings.py "{{dist}}/vela-$version-aarch64-apple-darwin.tar.gz"
    fi
    tests/npm/run-acceptance.sh "{{dist}}"
    tests/pypi/run-acceptance.sh "{{dist}}"
    tests/cargo/run-acceptance.sh "{{dist}}" 
    echo "release verification OK: {{dist}}"

# Local Linux end-to-end: partial build plus every Linux acceptance test.
release-check-linux:
    #!/usr/bin/env bash
    set -euo pipefail
    dist=$(mktemp -d); trap 'rm -rf "$dist"' EXIT
    scripts/build-release-assets --skip-macos "$dist"
    VELA_RELEASE_EXCLUDE_TARGETS=aarch64-apple-darwin just release-verify "$dist"

# The release transaction: gates, full build, verification, tag vX.Y.Z,
# and the GitHub Release. Run from a clean main == origin/main.
release-github:
    scripts/publish-github-release

# Install published packages by exact version in clean environments.
release-smoke version *ecosystems:
    tests/smoke/post-publish.sh {{version}} {{ecosystems}}

# Benchmark gates: log p99, writer CPU, write amplification (Linux).
bench seconds="10":
    cd rust && cargo run -q --release -p vela-observability-fs --example bench -- {{seconds}}

# SOTA comparison against VictoriaLogs/Traces/Metrics, ClickHouse and
# Prometheus on the same data and limits (bench/sota/README.md). Heavy and
# not part of `check`: downloads ~25 MB, needs ~10 GB of scratch space and
# 15-30 min. Exits non-zero when Vela is more than 1.10x worse than the best
# baseline on a metric that bench/sota/allowlist.json does not cover.
bench-sota scratch *args:
    cd rust && cargo build --release -p vela-observability
    nix develop .#bench -c python3 bench/sota/sota.py run --scratch {{scratch}} {{args}}

# Re-evaluate the gate for an existing results.json (no baselines needed).
bench-sota-compare results *args:
    python3 bench/sota/sota.py compare {{results}} {{args}}
