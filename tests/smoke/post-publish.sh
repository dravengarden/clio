#!/usr/bin/env bash
# Post-publish smoke tests: install every package by exact version from the
# public registries into clean, throwaway environments and run it.
#   post-publish.sh VERSION [github|npm|pypi|cargo|all]...
# Needs network access and no credentials. GitHub assets need `gh`.
set -euo pipefail
export LC_ALL=C

version=${1:?usage: post-publish.sh VERSION [github|npm|pypi|cargo|all]...}
shift
# Bash 3.2 (macOS) safe: never expand an empty array under set -u.
if [[ $# -eq 0 ]]; then
  ecosystems=(all)
else
  ecosystems=("$@")
fi
if [[ " ${ecosystems[*]} " == *" all "* ]]; then
  ecosystems=(github npm pypi cargo)
fi
repository=${VELA_REPOSITORY:-dravengarden/vela}
script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
repo_root=$(cd "$script_dir/../.." && pwd -P)

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

expect_version() {
  local output
  output=$("$@")
  [[ $output == "vela $version" ]] || {
    printf 'unexpected version output from %s: %s\n' "$*" "$output" >&2
    exit 1
  }
}

host_triple() {
  case "$(uname -s)-$(uname -m)" in
    Linux-x86_64) echo x86_64-unknown-linux-musl ;;
    Linux-aarch64|Linux-arm64) echo aarch64-unknown-linux-musl ;;
    Darwin-arm64) echo aarch64-apple-darwin ;;
    *) printf 'unsupported smoke-test host: %s\n' "$(uname -sm)" >&2; return 1 ;;
  esac
}

smoke_github() {
  local dir=$work_dir/github triple
  triple=$(host_triple)
  mkdir -p "$dir"
  gh release download "v$version" --repo "$repository" --dir "$dir" \
    --pattern "vela-$version-$triple.tar.gz" --pattern "vela-$version-$triple.tar.gz.sha256"
  (cd "$dir" && sha256sum -c "vela-$version-$triple.tar.gz.sha256")
  tar -xzf "$dir/vela-$version-$triple.tar.gz" -C "$dir"
  expect_version "$dir/vela-$version-$triple/vela" --version
  # The full published asset inventory must equal the release matrix.
  gh release view "v$version" --repo "$repository" --json assets --jq '.assets[].name' |
    sort >"$dir/actual"
  {
    "$repo_root/scripts/release-matrix" list "$version"
    "$repo_root/scripts/release-matrix" list "$version" | sed 's/$/.sha256/'
  } | sort >"$dir/expected"
  diff -u "$dir/expected" "$dir/actual"
  echo "github smoke OK"
}

smoke_npm() {
  local dir=$work_dir/npm
  mkdir -p "$dir/project"
  export npm_config_cache=$dir/cache npm_config_audit=false npm_config_fund=false
  npm exec --yes --package="vela-observability@$version" -- vela --version |
    grep -Fxq "vela $version"
  (
    cd "$dir/project"
    npm init -y >/dev/null
    npm install --no-package-lock "vela-observability@$version" >/dev/null
    expect_version node_modules/.bin/vela --version
  )
  echo "npm smoke OK"
}

smoke_pypi() {
  local dir=$work_dir/pypi
  mkdir -p "$dir"
  export UV_CACHE_DIR=$dir/cache UV_NO_CONFIG=1
  uvx --from "vela-observability==$version" vela --version | grep -Fxq "vela $version"
  uv venv --quiet "$dir/venv"
  uv pip install --quiet --python "$dir/venv/bin/python" "vela-observability==$version"
  expect_version "$dir/venv/bin/vela" --version
  echo "pypi smoke OK"
}

smoke_cargo() {
  local dir=$work_dir/cargo
  mkdir -p "$dir"
  CARGO_HOME=$dir/home CARGO_TARGET_DIR=$dir/target \
    cargo install vela-observability --version "=$version" --locked --root "$dir/root" --quiet
  expect_version "$dir/root/bin/vela" --version
  mkdir -p "$dir/consumer/src"
  cat >"$dir/consumer/Cargo.toml" <<EOF
[package]
name = "vela-smoke"
version = "0.0.0"
edition = "2024"
publish = false

[dependencies]
vela-observability-core = "=$version"
vela-observability-fs = "=$version"
vela-observability-otlp = "=$version"
vela-observability-sources = "=$version"
vela-observability-server = "=$version"
EOF
  printf 'fn main() {}\n' >"$dir/consumer/src/main.rs"
  (cd "$dir/consumer" && CARGO_HOME=$dir/home CARGO_TARGET_DIR=$dir/target cargo build --quiet)
  echo "cargo smoke OK"
}

for ecosystem in "${ecosystems[@]}"; do
  case "$ecosystem" in
    github|npm|pypi|cargo) "smoke_$ecosystem" ;;
    *) printf 'unknown ecosystem: %s\n' "$ecosystem" >&2; exit 2 ;;
  esac
done
printf 'post-publish smoke OK for Vela %s (%s)\n' "$version" "${ecosystems[*]}"
