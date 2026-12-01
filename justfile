set shell := ["bash", "-euo", "pipefail", "-c"]

default: check

check: check-rust check-spec

check-rust:
    cd rust && cargo fmt --all --check && cargo clippy --workspace --all-targets -- -D warnings && cargo test --workspace
    cd rust && cargo check -p clio-core --target wasm32-unknown-unknown

check-spec:
    python3 -c 'import hashlib, hmac, json, pathlib; spec = pathlib.Path("spec/openapi.yaml").read_text(encoding="utf-8"); assert "openapi: 3.1.0" in spec and "webhooks:" in spec and "X-Clio-Delivery-Id == event_id" in spec; vec_bytes = pathlib.Path("spec/vectors/webhook-signed.json").read_bytes(); assert pathlib.Path("rust/crates/clio-core/src/webhook_vector.json").read_bytes() == vec_bytes, "clio-core webhook_vector.json drifted"; assert pathlib.Path("rust/crates/clio-server/src/webhook_vector.json").read_bytes() == vec_bytes, "clio-server webhook_vector.json drifted"; v = json.loads(vec_bytes); hdrs = v["headers"]; msg = hdrs["X-Clio-Timestamp"] + "." + v["raw_body"]; sig = "sha256=" + hmac.new(v["secret"].encode(), msg.encode(), hashlib.sha256).hexdigest(); assert hdrs["X-Clio-Signature"] == sig, "vector HMAC mismatch"; body = json.loads(v["raw_body"]); assert body["event_id"] == hdrs["X-Clio-Delivery-Id"], "delivery id mismatch"; assert "rejected:" in spec.split("RemoteSinkStats:")[1].split("HealthResponse:")[0], "RemoteSinkStats missing rejected field in OpenAPI"'

cli-path:
    @echo "$(cd rust && cargo metadata --format-version 1 --no-deps | jq -r .target_directory)/debug/clio"

build-cli:
    cd rust && cargo build --release -p clio-cli

# ---------------------------------------------------------------------------
# Release tooling (see docs/releasing.md). These recipes are additive; the
# check* recipes above remain the language gates.

# Static release gate: cargo deny, shellcheck, actionlint, private strings in
# the tree, and the release/workflow contracts. Runs in CI.
release-tooling-check: deny lint-shell lint-workflows scan-private test-release-contracts

deny:
    cargo deny --manifest-path rust/Cargo.toml check --config deny.toml

lint-shell:
    files=(); for f in scripts/* tests/*/*.sh; do head -n 1 "$f" | grep -Eq '^#!.*/(env )?(ba)?sh' && files+=("$f"); done; shellcheck "${files[@]}"

lint-workflows:
    actionlint

scan-private:
    python3 tests/package/scan-private-strings.py --tree .

test-release-contracts:
    python3 -c 'import sys; [compile(open(p, encoding="utf-8").read(), p, "exec") for p in sys.argv[1:]]' scripts/release-matrix scripts/release-version scripts/registry-state scripts/create-release-archive.py tests/package/scan-private-strings.py packaging/pypi/clio-logs/setup.py packaging/pypi/clio-logs/clio_logs/__init__.py
    node --check packaging/npm/clio/bin/clio.js
    scripts/release-version >/dev/null
    tests/release/workflows.sh
    tests/release/render-notes.sh
    tests/release/matrix.sh
    tests/release/archive.sh

# Build the complete artifact set (needs CLIO_MACOS_BUILD_HOST for the macOS
# archive) into an empty directory.
release-build dist:
    scripts/build-release-assets {{dist}}

# Linux-only partial build for local verification; never publishable.
release-build-linux dist:
    scripts/build-release-assets --skip-macos {{dist}}

# Install and verify every artifact in a built release directory. For a
# --skip-macos build, export CLIO_RELEASE_EXCLUDE_TARGETS=aarch64-apple-darwin.
release-verify dist:
    #!/usr/bin/env bash
    set -euo pipefail
    version=$(scripts/release-version)
    read -r -a excluded <<<"${CLIO_RELEASE_EXCLUDE_TARGETS:-}"
    args=(); for t in "${excluded[@]}"; do args+=(--exclude-target "$t"); done
    scripts/release-matrix check "$version" "{{dist}}" "${args[@]}"
    tests/package/run-acceptance.sh "{{dist}}" "$version" x86_64-unknown-linux-musl 'Advanced Micro Devices X86-64'
    nix shell --inputs-from . nixpkgs#qemu -c \
      tests/package/run-acceptance.sh "{{dist}}" "$version" aarch64-unknown-linux-musl AArch64 qemu-aarch64
    if [[ " ${excluded[*]} " != *" aarch64-apple-darwin "* ]]; then
      work=$(mktemp -d); trap 'rm -rf "$work"' EXIT
      (cd "{{dist}}" && sha256sum -c "clio-$version-aarch64-apple-darwin.tar.gz.sha256")
      tar -xzf "{{dist}}/clio-$version-aarch64-apple-darwin.tar.gz" -C "$work"
      tests/package/check-artifact-hygiene.sh "$work/clio-$version-aarch64-apple-darwin/clio" macos-executable
      python3 tests/package/scan-private-strings.py "{{dist}}/clio-$version-aarch64-apple-darwin.tar.gz"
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
    CLIO_RELEASE_EXCLUDE_TARGETS=aarch64-apple-darwin just release-verify "$dist"

# The release transaction: gates, full build, verification, tag vX.Y.Z,
# and the GitHub Release. Run from a clean main == origin/main.
release-github:
    scripts/publish-github-release

# Install published packages by exact version in clean environments.
release-smoke version *ecosystems:
    tests/smoke/post-publish.sh {{version}} {{ecosystems}}

# Benchmark gates: log p99, writer CPU, write amplification (Linux).
bench seconds="10":
    cd rust && cargo run -q --release -p clio-fs --example bench -- {{seconds}}
