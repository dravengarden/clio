#!/usr/bin/env bash
# scripts/create-release-archive.py (macOS archives) must be byte-stable.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT
root=$work_dir/clio-1.2.3-aarch64-apple-darwin
mkdir -p "$root"
printf 'license\n' >"$root/LICENSE"
printf 'readme\n' >"$root/README.md"
printf '#!/bin/sh\nexit 0\n' >"$root/clio"
chmod 0755 "$root/clio"

python3 scripts/create-release-archive.py "$root" "$work_dir/one.tar.gz"
touch -t 203001010101 "$root"/*
python3 scripts/create-release-archive.py "$root" "$work_dir/two.tar.gz"
cmp "$work_dir/one.tar.gz" "$work_dir/two.tar.gz"
python3 - "$work_dir/one.tar.gz" <<'PY'
import sys, tarfile
with tarfile.open(sys.argv[1], "r:gz") as stream:
    members = stream.getmembers()
assert [item.name for item in members] == [
    "clio-1.2.3-aarch64-apple-darwin",
    "clio-1.2.3-aarch64-apple-darwin/LICENSE",
    "clio-1.2.3-aarch64-apple-darwin/README.md",
    "clio-1.2.3-aarch64-apple-darwin/clio",
]
assert all(item.uid == 0 and item.gid == 0 for item in members)
assert all(item.mtime == 1 for item in members)
assert [item.mode for item in members] == [0o755, 0o644, 0o644, 0o755]
PY

echo 'release archive determinism contract OK'
