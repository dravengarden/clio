#!/usr/bin/env bash
# Acceptance for the PyPI release files in DIST (built by
# scripts/build-pypi-release-assets): twine metadata check, wheel inventories
# and tags, offline install of the host vela-observability wheel into a clean virtual
# environment, `vela --version`, and binary hygiene for every platform wheel.
set -euo pipefail
export LC_ALL=C

dist=${1:?usage: run-acceptance.sh DIST_DIRECTORY}
repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
dist=$(cd "$dist" && pwd -P)
version=$(scripts/release-version)
read -r -a excluded <<<"${VELA_RELEASE_EXCLUDE_TARGETS:-}"
exclude_args=()
for target in "${excluded[@]}"; do
  exclude_args+=(--exclude-target "$target")
done

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT
export UV_CACHE_DIR=$work_dir/uv-cache
export UV_NO_CONFIG=1
export UV_PYTHON_DOWNLOADS=never

mapfile -t files < <(scripts/release-matrix list "$version" --registry pypi "${exclude_args[@]}")
for file in "${files[@]}"; do
  (cd "$dist" && sha256sum -c "$file.sha256" >/dev/null)
done
python3 -m twine check --strict "${files[@]/#/$dist/}"

# vela-observability platform wheels.
for triple in x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin; do
  platform=$(scripts/release-matrix target "$triple" wheel_platform)
  wheel=vela_observability-$version-py3-none-$platform.whl
  if [[ ! -f $dist/$wheel ]]; then
    printf 'skipping absent wheel %s\n' "$wheel" >&2
    continue
  fi
  expected=$(printf '%s\n' \
    vela/__init__.py vela/__main__.py vela/native/__init__.py vela/native/vela \
    "vela_observability-$version.dist-info/METADATA" "vela_observability-$version.dist-info/RECORD" \
    "vela_observability-$version.dist-info/WHEEL" "vela_observability-$version.dist-info/entry_points.txt" \
    "vela_observability-$version.dist-info/licenses/LICENSE" "vela_observability-$version.dist-info/top_level.txt" | sort)
  actual=$(unzip -Z1 "$dist/$wheel" | sort)
  [[ $actual == "$expected" ]] || {
    printf '%s has unexpected files:\n%s\n' "$wheel" "$actual" >&2
    exit 1
  }
  unzip -p "$dist/$wheel" "vela_observability-$version.dist-info/WHEEL" |
    grep -Fxq "Tag: py3-none-$platform" || {
      # Compressed tag sets are expanded one tag per line.
      for tag in ${platform//./ }; do
        unzip -p "$dist/$wheel" "vela_observability-$version.dist-info/WHEEL" | grep -Fxq "Tag: py3-none-$tag"
      done
    }
  unzip -p "$dist/$wheel" "vela_observability-$version.dist-info/WHEEL" | grep -Fxq 'Root-Is-Purelib: false'
  mkdir -p "$work_dir/wheel/$triple" "$work_dir/archive/$triple"
  unzip -q "$dist/$wheel" -d "$work_dir/wheel/$triple"
  binary=$work_dir/wheel/$triple/vela/native/vela
  tar -xzf "$dist/vela-$version-$triple.tar.gz" -C "$work_dir/archive/$triple"
  cmp "$binary" "$work_dir/archive/$triple/vela-$version-$triple/vela"
  # The executable bit must survive in the zip's external attributes.
  python3 - "$dist/$wheel" <<'PY'
import sys, zipfile
info = zipfile.ZipFile(sys.argv[1]).getinfo("vela/native/vela")
assert (info.external_attr >> 16) & 0o111, "native vela is not executable in the wheel"
PY
  case "$triple" in
    *-apple-darwin) tests/package/check-artifact-hygiene.sh "$binary" macos-executable ;;
    *) tests/package/check-artifact-hygiene.sh "$binary" linux-executable ;;
  esac
done

host_wheel=vela_observability-$version-py3-none-$(scripts/release-matrix target x86_64-unknown-linux-musl wheel_platform).whl
uv venv --quiet --python python3 "$work_dir/venv"
uv pip install --quiet --offline --no-index --python "$work_dir/venv/bin/python" \
  "$dist/$host_wheel"
[[ $("$work_dir/venv/bin/vela" --version) == "vela $version" ]]
[[ $("$work_dir/venv/bin/python" -m vela --version) == "vela $version" ]]
native=$(VELA_PYPI_PRINT_NATIVE_PATH=1 "$work_dir/venv/bin/vela")
[[ $native == "$work_dir/venv/lib/python"*/site-packages/vela/native/vela ]]
[[ -x $native && ! -L $native ]]

python3 tests/package/scan-private-strings.py "${files[@]/#/$dist/}"
printf 'PyPI package acceptance OK (%s files)\n' "${#files[@]}"
