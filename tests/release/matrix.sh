#!/usr/bin/env bash
# scripts/release-matrix and scripts/release-version contracts: lockstep
# versions, three-archive GitHub Release inventory, and exact artifact-set
# enforcement.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
version=$(scripts/release-version)

expected_archives="vela-$version-x86_64-unknown-linux-musl.tar.gz
vela-$version-aarch64-unknown-linux-musl.tar.gz
vela-$version-aarch64-apple-darwin.tar.gz"
[[ $(scripts/release-matrix list "$version") == "$expected_archives" ]]
[[ $(scripts/release-matrix list "$version" --registry github) == "$expected_archives" ]]
[[ $(scripts/release-matrix list "$version" --kind archive) == "$expected_archives" ]]

# Retired package registries must not appear in the release matrix.
for retired in npm pypi crates.io; do
  if [[ -n $(scripts/release-matrix list "$version" --registry "$retired") ]]; then
    printf 'retired registry %s still appears in release-matrix.json\n' "$retired" >&2
    exit 1
  fi
done

# Every workspace crate sets publish = false (enforced by scripts/release-version).
scripts/release-version >/dev/null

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

victim=$(scripts/release-matrix list "$version" --registry github | head -n 1)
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
