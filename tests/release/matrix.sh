#!/usr/bin/env bash
# scripts/release-matrix and scripts/release-version contracts: lockstep
# versions, publication order, and exact artifact-set enforcement.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
version=$(scripts/release-version)

# Crates must be listed in dependency order; npm launcher last.
expected_crates="vela-observability-core-$version.crate
vela-observability-meta-$version.crate
vela-observability-compute-$version.crate
vela-observability-cel-$version.crate
vela-observability-promql-$version.crate
vela-observability-otlp-$version.crate
vela-observability-fs-$version.crate
vela-observability-sources-$version.crate
vela-observability-query-$version.crate
vela-observability-mcp-$version.crate
vela-observability-spool-$version.crate
vela-observability-wasm-$version.crate
vela-observability-server-$version.crate
vela-observability-$version.crate"
[[ $(scripts/release-matrix list "$version" --kind crate) == "$expected_crates" ]]
[[ $(scripts/release-matrix list "$version" --registry npm | tail -n 1) == "vela-observability-$version.tgz" ]]
[[ $(scripts/release-matrix list "$version" --registry npm | wc -l) -eq 4 ]]
[[ $(scripts/release-matrix list "$version" --registry github | wc -l) -eq 3 ]]

# Every workspace crate is in the matrix, and nothing else.
workspace_crates=$(cd rust && cargo metadata --no-deps --format-version 1 --offline |
  jq -r '.packages[].name' | sort)
matrix_crates=$(scripts/release-matrix list "$version" --kind crate | sed "s/-$version\.crate$//" | sort)
[[ $workspace_crates == "$matrix_crates" ]] || {
  printf 'workspace crates and release matrix differ:\n%s\n---\n%s\n' \
    "$workspace_crates" "$matrix_crates" >&2
  exit 1
}

# The Nix release archives carry the same version (evaluation only).
if command -v nix >/dev/null 2>&1 && [[ ${VELA_SKIP_NIX_EVAL:-} != 1 ]]; then
  [[ $(nix eval --raw .#packages.x86_64-linux.release.version 2>/dev/null) == "$version" ]]
fi

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT
dist=$work_dir/dist
mkdir "$dist"
while IFS= read -r file; do
  printf '%s\n' "$file" >"$dist/$file"
  (cd "$dist" && sha256sum "$file" >"$file.sha256")
done < <(scripts/release-matrix list "$version")
scripts/release-matrix check "$version" "$dist" >/dev/null

touch "$dist/unexpected.txt"
if scripts/release-matrix check "$version" "$dist" >/dev/null 2>&1; then
  echo 'matrix check accepted an unexpected file' >&2
  exit 1
fi
rm "$dist/unexpected.txt"

victim=$(scripts/release-matrix list "$version" --registry pypi | head -n 1)
printf 'tampered\n' >"$dist/$victim"
if scripts/release-matrix check "$version" "$dist" >/dev/null 2>&1; then
  echo 'matrix check accepted a checksum mismatch' >&2
  exit 1
fi
rm "$dist/$victim" "$dist/$victim.sha256"
if scripts/release-matrix check "$version" "$dist" >/dev/null 2>&1; then
  echo 'matrix check accepted a missing artifact' >&2
  exit 1
fi

echo 'release matrix contract OK'
