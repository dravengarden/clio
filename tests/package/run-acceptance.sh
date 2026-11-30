#!/bin/sh
# Acceptance for one GitHub Release CLI archive:
#   run-acceptance.sh RELEASE_DIRECTORY VERSION TRIPLE ELF_MACHINE [RUNNER]
# Verifies the checksum, the exact bundle layout, static-binary hygiene, the
# ELF architecture, private strings (when python3 is available), and runs
# `clio --version` natively or through RUNNER (for example qemu-aarch64).
set -eu
export LC_ALL=C

usage='usage: run-acceptance.sh RELEASE_DIRECTORY VERSION TRIPLE ELF_MACHINE [RUNNER]'
release_dir=${1:?$usage}
version=${2:?$usage}
triple=${3:?$usage}
elf_machine=${4:?$usage}
runner=${5:-}
archive_root=clio-$version-$triple
archive_name=$archive_root.tar.gz
script_dir=$(
  CDPATH=''
  cd -- "$(dirname -- "$0")"
  pwd
)

(cd "$release_dir" && sha256sum -c "$archive_name.sha256")

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' 0 HUP INT TERM
tar -xzf "$release_dir/$archive_name" -C "$work_dir"

top_entries=$(find "$work_dir" -mindepth 1 -maxdepth 1 -printf '%f\n')
[ "$top_entries" = "$archive_root" ] || {
  echo "release archive must contain exactly one top-level $archive_root directory" >&2
  exit 1
}
bundle=$work_dir/$archive_root
expected_entries='LICENSE
README.md
clio'
actual_entries=$(find "$bundle" -mindepth 1 -printf '%P\n' | sort)
[ "$actual_entries" = "$expected_entries" ] || {
  echo "release bundle has unexpected entries:" >&2
  printf '%s\n' "$actual_entries" >&2
  exit 1
}
[ -x "$bundle/clio" ] || {
  echo 'release binary is not executable' >&2
  exit 1
}

"$script_dir/check-artifact-hygiene.sh" "$bundle/clio" linux-executable
readelf -h "$bundle/clio" | grep -F "Machine:" | grep -Fq "$elf_machine" || {
  echo "release binary has the wrong ELF architecture (expected $elf_machine)" >&2
  exit 1
}
if command -v python3 >/dev/null 2>&1; then
  python3 "$script_dir/scan-private-strings.py" "$release_dir/$archive_name"
fi

if [ -n "$runner" ]; then
  actual_version=$("$runner" "$bundle/clio" --version)
  "$runner" "$bundle/clio" --help >/dev/null
else
  actual_version=$("$bundle/clio" --version)
  "$bundle/clio" --help >/dev/null
fi
[ "$actual_version" = "clio $version" ] || {
  printf 'unexpected clio --version output: %s\n' "$actual_version" >&2
  exit 1
}

echo "release archive acceptance OK: $archive_name"
