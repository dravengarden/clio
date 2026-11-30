#!/usr/bin/env bash
# Literal backticks, $ and ${{ }} in single quotes are intentional.
# shellcheck disable=SC2016
# Acceptance for the npm release tarballs in DIST (built by
# scripts/build-npm-release-assets). Checks inventories and metadata, installs
# the launcher with the host platform package into a clean project offline,
# runs `clio --version`, proves the missing-platform help path, imports
# @dravengarden/clio-core, and checks every bundled binary.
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
export npm_config_cache=$work_dir/npm-cache
export npm_config_audit=false
export npm_config_fund=false
export npm_config_update_notifier=false

mapfile -t tarballs < <(scripts/release-matrix list "$version" --registry npm "${exclude_args[@]}")
for tarball in "${tarballs[@]}"; do
  (cd "$dist" && sha256sum -c "$tarball.sha256" >/dev/null)
done

inventory() {
  tar -tzf "$dist/$1" | sed -n 's#^package/##p' | sed '/\/$/d' | sort
}
manifest() {
  tar -xOzf "$dist/$1" package/package.json
}
no_install_scripts() {
  node -e '
    const pkg = JSON.parse(process.argv[1]);
    const scripts = pkg.scripts || {};
    for (const hook of ["preinstall", "install", "postinstall", "prepare"]) {
      if (hook in scripts) { console.error(`${pkg.name} has a ${hook} script`); process.exit(1); }
    }
    if (pkg.version !== process.argv[2]) { console.error(`${pkg.name} version ${pkg.version}`); process.exit(1); }
    if (pkg.license !== "MIT") { console.error(`${pkg.name} license ${pkg.license}`); process.exit(1); }
  ' "$(manifest "$1")" "$version"
}

# SDK package.
core=dravengarden-clio-core-$version.tgz
no_install_scripts "$core"
core_files=$(inventory "$core")
for required in LICENSE package.json dist/index.js dist/index.d.ts dist/node.js dist/node.d.ts; do
  grep -Fxq "$required" <<<"$core_files" || {
    printf '%s is missing %s\n' "$core" "$required" >&2
    exit 1
  }
done
if grep -Ev '^(LICENSE|README\.md|package\.json|dist/.*)$' <<<"$core_files"; then
  printf '%s contains files outside dist/\n' "$core" >&2
  exit 1
fi
grep -Fxq README.md <<<"$core_files" || echo "warning: $core has no README.md" >&2

# Launcher package.
launcher=dravengarden-clio-$version.tgz
no_install_scripts "$launcher"
[[ $(inventory "$launcher") == $'LICENSE\nREADME.md\nbin/clio.js\npackage.json' ]] || {
  printf 'launcher has unexpected files:\n%s\n' "$(inventory "$launcher")" >&2
  exit 1
}
node -e '
  const pkg = JSON.parse(process.argv[1]);
  const version = process.argv[2];
  const expected = ["@dravengarden/clio-linux-x64-musl", "@dravengarden/clio-linux-arm64-musl", "@dravengarden/clio-darwin-arm64"];
  const optional = pkg.optionalDependencies || {};
  if (JSON.stringify(Object.keys(optional).sort()) !== JSON.stringify([...expected].sort())) process.exit(1);
  if (Object.values(optional).some((spec) => spec !== version)) process.exit(1);
  if (pkg.dependencies !== undefined) process.exit(1);
  if (pkg.bin?.clio !== "bin/clio.js") process.exit(1);
' "$(manifest "$launcher")" "$version"

# Platform packages: inventory, os/cpu, and binary hygiene.
host_package=
host_tarball=
for triple in x86_64-unknown-linux-musl aarch64-unknown-linux-musl aarch64-apple-darwin; do
  package=$(scripts/release-matrix target "$triple" npm_package)
  tarball=dravengarden-${package#@dravengarden/}-$version.tgz
  if [[ ! -f $dist/$tarball ]]; then
    printf 'skipping absent platform package %s\n' "$tarball" >&2
    continue
  fi
  no_install_scripts "$tarball"
  [[ $(inventory "$tarball") == $'LICENSE\nREADME.md\nbin/clio\npackage.json' ]] || {
    printf '%s has unexpected files:\n%s\n' "$tarball" "$(inventory "$tarball")" >&2
    exit 1
  }
  node -e '
    const pkg = JSON.parse(process.argv[1]);
    if (pkg.name !== process.argv[2]) process.exit(1);
    if (JSON.stringify(pkg.os) !== JSON.stringify([process.argv[3]])) process.exit(1);
    if (JSON.stringify(pkg.cpu) !== JSON.stringify([process.argv[4]])) process.exit(1);
    if (pkg.bin !== undefined || pkg.libc !== undefined) process.exit(1);
  ' "$(manifest "$tarball")" "$package" \
    "$(scripts/release-matrix target "$triple" npm_os)" \
    "$(scripts/release-matrix target "$triple" npm_cpu)"
  mkdir -p "$work_dir/extract/$triple" "$work_dir/archive/$triple"
  tar -xzf "$dist/$tarball" -C "$work_dir/extract/$triple"
  binary=$work_dir/extract/$triple/package/bin/clio
  [[ -x $binary ]] || {
    printf '%s binary is not executable\n' "$tarball" >&2
    exit 1
  }
  tar -xzf "$dist/clio-$version-$triple.tar.gz" -C "$work_dir/archive/$triple"
  cmp "$binary" "$work_dir/archive/$triple/clio-$version-$triple/clio"
  case "$triple" in
    *-apple-darwin) tests/package/check-artifact-hygiene.sh "$binary" macos-executable ;;
    *)
      tests/package/check-artifact-hygiene.sh "$binary" linux-executable
      readelf -h "$binary" | grep -F 'Machine:' |
        grep -Fq "$(scripts/release-matrix target "$triple" elf_machine)"
      ;;
  esac
  if [[ $triple == x86_64-unknown-linux-musl ]]; then
    host_package=$package
    host_tarball=$tarball
  fi
done
[[ -n $host_tarball ]] || {
  echo 'the x86_64 Linux platform package is required for install acceptance' >&2
  exit 1
}

# Offline install into a clean project. Overrides point every platform
# package at its local tarball so npm never contacts the registry; npm skips
# the platform packages whose os/cpu do not match.
project=$work_dir/project
mkdir -p "$project"
node -e '
  const fs = require("node:fs");
  const [project, dist, version, ...pairs] = process.argv.slice(1);
  const overrides = {};
  for (let i = 0; i < pairs.length; i += 2) {
    if (fs.existsSync(`${dist}/${pairs[i + 1]}`)) overrides[pairs[i]] = `file:${dist}/${pairs[i + 1]}`;
  }
  const pkg = {
    name: "clio-npm-acceptance",
    version: "0.0.0",
    private: true,
    dependencies: {
      "@dravengarden/clio": `file:${dist}/dravengarden-clio-${version}.tgz`,
      "@dravengarden/clio-core": `file:${dist}/dravengarden-clio-core-${version}.tgz`,
    },
    overrides,
  };
  fs.writeFileSync(`${project}/package.json`, JSON.stringify(pkg, null, 2));
' "$project" "$dist" "$version" \
  @dravengarden/clio-linux-x64-musl "dravengarden-clio-linux-x64-musl-$version.tgz" \
  @dravengarden/clio-linux-arm64-musl "dravengarden-clio-linux-arm64-musl-$version.tgz" \
  @dravengarden/clio-darwin-arm64 "dravengarden-clio-darwin-arm64-$version.tgz"
(cd "$project" && npm install --offline --ignore-scripts --no-package-lock)

[[ $("$project/node_modules/.bin/clio" --version) == "clio $version" ]]
"$project/node_modules/.bin/clio" --help >/dev/null
native=$(CLIO_NPM_PRINT_NATIVE_PATH=1 "$project/node_modules/.bin/clio")
[[ $native == "$project/node_modules/$host_package/bin/clio" ]] || {
  printf 'launcher resolved an unexpected native path: %s\n' "$native" >&2
  exit 1
}
for other in @dravengarden/clio-linux-arm64-musl @dravengarden/clio-darwin-arm64; do
  [[ ! -e $project/node_modules/$other ]] || {
    printf 'npm installed the foreign platform package %s\n' "$other" >&2
    exit 1
  }
done

(cd "$project" && node --input-type=module -e '
  const core = await import("@dravengarden/clio-core");
  const node = await import("@dravengarden/clio-core/node");
  if (Object.keys(core).length === 0 || Object.keys(node).length === 0) process.exit(1);
')

# Missing platform package: the launcher must print install help, not crash.
rm -rf "$project/node_modules/$host_package"
if help_output=$("$project/node_modules/.bin/clio" --version 2>&1); then
  echo 'launcher succeeded without its platform package' >&2
  exit 1
fi
grep -Fq 'is not installed' <<<"$help_output"
grep -Fq 'uv tool install clio-logs' <<<"$help_output"
grep -Fq 'https://github.com/dravengarden/clio/releases' <<<"$help_output"

python3 tests/package/scan-private-strings.py "${tarballs[@]/#/$dist/}"
printf 'npm package acceptance OK (%s tarballs)\n' "${#tarballs[@]}"
