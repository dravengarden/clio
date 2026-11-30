#!/usr/bin/env bash
# Acceptance for the PyPI release files in DIST (built by
# scripts/build-pypi-release-assets): twine metadata check, wheel inventories
# and tags, offline installs of clio-sdk and the host clio-logs wheel into a
# clean virtual environment, `clio --version`, and binary hygiene for every
# platform wheel.
set -euo pipefail
export LC_ALL=C

dist=${1:?usage: run-acceptance.sh DIST_DIRECTORY}
repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
dist=$(cd "$dist" && pwd -P)
version=$(scripts/release-version)
read -r -a excluded <<<"${CLIO_RELEASE_EXCLUDE_TARGETS:-}"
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

# clio-sdk: pure wheel and sdist.
sdk_wheel=clio_sdk-$version-py3-none-any.whl
sdk_files=$(unzip -Z1 "$dist/$sdk_wheel" | sort)
grep -Eq '^clio_sdk/__init__\.py$' <<<"$sdk_files"
grep -Eq "^clio_sdk-$version\.dist-info/licenses/LICENSE$" <<<"$sdk_files" || {
  echo 'clio-sdk wheel does not carry the LICENSE' >&2
  exit 1
}
if grep -Ev "^(clio_sdk/.*|clio_sdk-$version\.dist-info/.*)$" <<<"$sdk_files"; then
  echo 'clio-sdk wheel contains files outside its package' >&2
  exit 1
fi
tar -tzf "$dist/clio_sdk-$version.tar.gz" | grep -Fxq "clio_sdk-$version/pyproject.toml"

# clio-logs platform wheels.
for triple in x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin; do
  platform=$(scripts/release-matrix target "$triple" wheel_platform)
  wheel=clio_logs-$version-py3-none-$platform.whl
  if [[ ! -f $dist/$wheel ]]; then
    printf 'skipping absent wheel %s\n' "$wheel" >&2
    continue
  fi
  expected=$(printf '%s\n' \
    clio_logs/__init__.py clio_logs/__main__.py clio_logs/native/__init__.py clio_logs/native/clio \
    "clio_logs-$version.dist-info/METADATA" "clio_logs-$version.dist-info/RECORD" \
    "clio_logs-$version.dist-info/WHEEL" "clio_logs-$version.dist-info/entry_points.txt" \
    "clio_logs-$version.dist-info/licenses/LICENSE" "clio_logs-$version.dist-info/top_level.txt" | sort)
  actual=$(unzip -Z1 "$dist/$wheel" | sort)
  [[ $actual == "$expected" ]] || {
    printf '%s has unexpected files:\n%s\n' "$wheel" "$actual" >&2
    exit 1
  }
  unzip -p "$dist/$wheel" "clio_logs-$version.dist-info/WHEEL" |
    grep -Fxq "Tag: py3-none-$platform" || {
      # Compressed tag sets are expanded one tag per line.
      for tag in ${platform//./ }; do
        unzip -p "$dist/$wheel" "clio_logs-$version.dist-info/WHEEL" | grep -Fxq "Tag: py3-none-$tag"
      done
    }
  unzip -p "$dist/$wheel" "clio_logs-$version.dist-info/WHEEL" | grep -Fxq 'Root-Is-Purelib: false'
  mkdir -p "$work_dir/wheel/$triple" "$work_dir/archive/$triple"
  unzip -q "$dist/$wheel" -d "$work_dir/wheel/$triple"
  binary=$work_dir/wheel/$triple/clio_logs/native/clio
  tar -xzf "$dist/clio-$version-$triple.tar.gz" -C "$work_dir/archive/$triple"
  cmp "$binary" "$work_dir/archive/$triple/clio-$version-$triple/clio"
  # The executable bit must survive in the zip's external attributes.
  python3 - "$dist/$wheel" <<'PY'
import sys, zipfile
info = zipfile.ZipFile(sys.argv[1]).getinfo("clio_logs/native/clio")
assert (info.external_attr >> 16) & 0o111, "native clio is not executable in the wheel"
PY
  case "$triple" in
    *-apple-darwin) tests/package/check-artifact-hygiene.sh "$binary" macos-executable ;;
    *) tests/package/check-artifact-hygiene.sh "$binary" linux-executable ;;
  esac
done

host_wheel=clio_logs-$version-py3-none-$(scripts/release-matrix target x86_64-unknown-linux-musl wheel_platform).whl
uv venv --quiet --python python3 "$work_dir/venv"
uv pip install --quiet --offline --no-index --python "$work_dir/venv/bin/python" \
  "$dist/$host_wheel" "$dist/$sdk_wheel"
[[ $("$work_dir/venv/bin/clio" --version) == "clio $version" ]]
[[ $("$work_dir/venv/bin/python" -m clio_logs --version) == "clio $version" ]]
native=$(CLIO_PYPI_PRINT_NATIVE_PATH=1 "$work_dir/venv/bin/clio")
[[ $native == "$work_dir/venv/lib/python"*/site-packages/clio_logs/native/clio ]]
[[ -x $native && ! -L $native ]]
"$work_dir/venv/bin/python" -c 'import clio_sdk'

# The sdist must rebuild offline into an installable wheel as well.
mkdir -p "$work_dir/sdist"
tar -xzf "$dist/clio_sdk-$version.tar.gz" -C "$work_dir/sdist"
python3 -m build --no-isolation --wheel --outdir "$work_dir/sdist-wheel" \
  "$work_dir/sdist/clio_sdk-$version" >/dev/null
uv venv --quiet --python python3 "$work_dir/venv-sdist"
uv pip install --quiet --offline --no-index \
  --python "$work_dir/venv-sdist/bin/python" "$work_dir/sdist-wheel/$sdk_wheel"
"$work_dir/venv-sdist/bin/python" -c 'import clio_sdk'

python3 tests/package/scan-private-strings.py "${files[@]/#/$dist/}"
printf 'PyPI package acceptance OK (%s files)\n' "${#files[@]}"
