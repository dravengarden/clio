#!/usr/bin/env bash
# Native acceptance for the macOS archive on Apple silicon:
#   run-macos-acceptance.sh RELEASE_DIRECTORY VERSION MODE   (developer-id|adhoc)
set -euo pipefail

usage='usage: run-macos-acceptance.sh RELEASE_DIRECTORY VERSION MODE'
release_dir=${1:?$usage}
version=${2:?$usage}
mode=${3:?$usage}
[[ $mode == developer-id || $mode == adhoc ]] || {
  printf 'unknown macOS package acceptance mode: %s\n' "$mode" >&2
  exit 2
}
[[ $(uname -s) == Darwin && $(uname -m) == arm64 ]] || {
  printf 'macOS package acceptance requires Apple silicon\n' >&2
  exit 1
}

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)
archive_root=clio-$version-aarch64-apple-darwin
archive_name=$archive_root.tar.gz
(cd "$release_dir" && shasum -a 256 -c "$archive_name.sha256")

work_dir=$(mktemp -d "${TMPDIR:-/tmp}/clio-macos-package.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
tar -xzf "$release_dir/$archive_name" -C "$work_dir"
bundle=$work_dir/$archive_root

expected_entries='LICENSE
README.md
clio'
actual_entries=$(
  for entry in "$bundle"/*; do
    basename "$entry"
  done | sort
)
[[ $actual_entries == "$expected_entries" ]] || {
  printf 'macOS release bundle has unexpected entries:\n%s\n' "$actual_entries" >&2
  exit 1
}

"$script_dir/check-artifact-hygiene.sh" "$bundle/clio" macos-executable
python3 "$script_dir/scan-private-strings.py" "$release_dir/$archive_name"
codesign --verify --strict "$bundle/clio" >/dev/null 2>&1
signature=$(codesign -d --verbose=4 "$bundle/clio" 2>&1)
grep -Eq 'flags=.*runtime' <<<"$signature"
if [[ $mode == developer-id ]]; then
  grep -Fq 'Authority=Developer ID Application:' <<<"$signature" || {
    printf 'macOS archive is not signed with Developer ID Application\n' >&2
    exit 1
  }
  grep -Eq '^Timestamp=.+' <<<"$signature" || {
    printf 'macOS archive is missing a secure signing timestamp\n' >&2
    exit 1
  }
  spctl --assess --type execute "$bundle/clio" >/dev/null 2>&1 || {
    printf 'Gatekeeper rejected the packaged clio executable\n' >&2
    exit 1
  }
else
  grep -Fq 'Signature=adhoc' <<<"$signature" || {
    printf 'ad hoc archive lacks its integrity signature\n' >&2
    exit 1
  }
fi

[[ $("$bundle/clio" --version) == "clio $version" ]]
"$bundle/clio" --help >/dev/null

printf 'macOS %s release archive acceptance OK\n' "$mode"
