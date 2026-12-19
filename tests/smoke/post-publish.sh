#!/usr/bin/env bash
# Post-publish smoke test: download the published GitHub Release binary archive
# and its SHA-256 sidecar for this host, verify the checksum and asset matrix,
# and run `vela --version`.
#   post-publish.sh VERSION
# Needs network access and `gh`.
set -euo pipefail
export LC_ALL=C

version=${1:?usage: post-publish.sh VERSION}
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

dir=$work_dir/github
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

printf 'post-publish smoke OK for Vela %s (%s)\n' "$version" "$triple"
