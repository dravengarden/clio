#!/usr/bin/env bash
# Acceptance for the crates.io release files in DIST (built by
# scripts/build-cargo-release-assets): inventory and manifest checks
# (internal dependencies by exact version, no path), a full
# `cargo package --workspace` verification build whose .crate bytes must equal
# DIST, and an install of the packaged vela-observability source with the packaged
# library crates patched in (they are not on crates.io before publication).
set -euo pipefail
export LC_ALL=C

dist=${1:?usage: run-acceptance.sh DIST_DIRECTORY}
repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
dist=$(cd "$dist" && pwd -P)
version=$(scripts/release-version)

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT

mapfile -t crates < <(scripts/release-matrix list "$version" --kind crate)
[[ ${#crates[@]} == 14 ]]
for crate in "${crates[@]}"; do
  (cd "$dist" && sha256sum -c "$crate.sha256" >/dev/null)
done

mkdir "$work_dir/unpacked"
for crate in "${crates[@]}"; do
  name=${crate%-"$version".crate}
  tar -xzf "$dist/$crate" -C "$work_dir/unpacked"
  root=$work_dir/unpacked/$name-$version
  manifest=$root/Cargo.toml
  python3 - "$manifest" "$name" "$version" <<'PY'
import sys, tomllib
manifest, name, version = sys.argv[1:]
data = tomllib.load(open(manifest, "rb"))
package = data["package"]
assert package["name"] == name, package["name"]
assert package["version"] == version, package["version"]
assert package.get("license") == "MIT", "license must be MIT"
for field in ("description", "repository", "readme", "keywords", "categories"):
    assert package.get(field), f"{name}: missing {field}"
for table in ("dependencies", "dev-dependencies", "build-dependencies"):
    for dep, spec in data.get(table, {}).items():
        if not dep.startswith("vela-observability-"):
            continue
        assert isinstance(spec, dict) and "path" not in spec, f"{name}: {dep} keeps a path"
        assert spec.get("version") == f"={version}", f"{name}: {dep} must pin ={version}"
PY
  readme=$(python3 -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["package"]["readme"])' "$manifest")
  [[ -s $root/$readme ]] || {
    printf '%s does not contain its readme %s\n' "$crate" "$readme" >&2
    exit 1
  }
done

# Reproduce: a verifying `cargo package --workspace` must build every crate
# from its packaged form and yield byte-identical .crate files.
export CARGO_TARGET_DIR=$work_dir/target
dirty=()
if [[ ${VELA_RELEASE_ALLOW_DIRTY:-} == 1 ]]; then
  dirty=(--allow-dirty)
fi
(cd rust && cargo package --workspace --locked "${dirty[@]}")
for crate in "${crates[@]}"; do
  cmp "$CARGO_TARGET_DIR/package/$crate" "$dist/$crate" || {
    printf '%s is not reproducible from this checkout\n' "$crate" >&2
    exit 1
  }
done

# Install the packaged CLI source; the library crates resolve to their
# packaged sources through [patch.crates-io].
patches=()
for crate in "${crates[@]}"; do
  name=${crate%-"$version".crate}
  [[ $name == vela-observability ]] && continue
  patches+=(--config "patch.crates-io.$name.path=\"$work_dir/unpacked/$name-$version\"")
done
cargo install --path "$work_dir/unpacked/vela-observability-$version" \
  --root "$work_dir/install-root" --target-dir "$work_dir/install-target" \
  "${patches[@]}" --quiet
[[ $("$work_dir/install-root/bin/vela" --version) == "vela $version" ]]
installed=$(find "$work_dir/install-root/bin" -mindepth 1 -maxdepth 1 -printf '%f\n')
[[ $installed == vela ]] || {
  printf 'cargo install produced an unexpected executable set:\n%s\n' "$installed" >&2
  exit 1
}

python3 tests/package/scan-private-strings.py "${crates[@]/#/$dist/}"
printf 'Cargo package acceptance OK (%s crates)\n' "${#crates[@]}"
