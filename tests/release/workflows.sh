#!/usr/bin/env bash
# Literal backticks, $ and ${{ }} in single quotes are intentional.
# shellcheck disable=SC2016
# Static contract for .github/workflows: every action pinned by full commit
# SHA, publish workflows triggered only by a published release, using OIDC
# trusted publishing in the `release` environment without long-lived tokens,
# and delegating to the checked-in, idempotent publish scripts.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

status=0
fail() {
  printf '%s\n' "$*" >&2
  status=1
}

for workflow in .github/workflows/*.yml; do
  while IFS= read -r line; do
    reference=${line#*uses:}
    reference=${reference%%#*}
    reference=$(tr -d '[:space:]"' <<<"$reference")
    [[ $reference == ./* ]] && continue
    [[ $reference =~ ^[A-Za-z0-9_.-]+/[A-Za-z0-9_./-]+@[0-9a-f]{40}$ ]] ||
      fail "$workflow: action not pinned by commit SHA: $reference"
    grep -Eq "@[0-9a-f]{40} # v[0-9]" <<<"$line" ||
      fail "$workflow: pinned action lacks a '# vX' version comment: $reference"
  done < <(grep -E '^[[:space:]-]*uses:' "$workflow")
  grep -Fq 'persist-credentials: false' "$workflow" ||
    fail "$workflow: checkout must not persist credentials"
done

for registry in cargo npm pypi; do
  workflow=.github/workflows/publish-$registry.yml
  grep -Fq 'types: [published]' "$workflow" || fail "$workflow: must run on release published"
  grep -Fq 'id-token: write' "$workflow" || fail "$workflow: needs id-token: write"
  grep -Fq 'environment: release' "$workflow" || fail "$workflow: must use environment release"
  grep -Fq 'github.event.release.prerelease == false' "$workflow" ||
    fail "$workflow: must skip prereleases"
  grep -Fq 'ref: refs/tags/${{ github.event.release.tag_name }}' "$workflow" ||
    fail "$workflow: must check out the fully qualified release tag"
  grep -Fq 'scripts/verify-sidecar' "$workflow" || fail "$workflow: must verify checksums"
  grep -Fq 'scripts/release-matrix list' "$workflow" ||
    fail "$workflow: must download exactly the release-matrix files"
  for forbidden in workflow_dispatch 'secrets.' NODE_AUTH_TOKEN UV_PUBLISH_TOKEN \
    'cargo login' 'python -m build' 'npm run build' 'cargo build'; do
    if grep -Fq "$forbidden" "$workflow"; then
      fail "$workflow: contains forbidden token or build step: $forbidden"
    fi
  done
done
grep -Fq 'scripts/publish-crates dist' .github/workflows/publish-cargo.yml ||
  fail 'publish-cargo.yml must delegate to scripts/publish-crates'
grep -Fq 'rust-lang/crates-io-auth-action@' .github/workflows/publish-cargo.yml ||
  fail 'publish-cargo.yml must use the crates.io OIDC auth action'
grep -Fq "vars.CARGO_TRUSTED_PUBLISHING_ENABLED == 'true'" .github/workflows/publish-cargo.yml ||
  fail 'publish-cargo.yml must stay disabled until trusted publishing is configured'
grep -Fq 'scripts/publish-npm dist' .github/workflows/publish-npm.yml ||
  fail 'publish-npm.yml must delegate to scripts/publish-npm'
grep -Fq 'scripts/publish-pypi dist' .github/workflows/publish-pypi.yml ||
  fail 'publish-pypi.yml must delegate to scripts/publish-pypi'
grep -Fq 'uv publish --trusted-publishing always' scripts/publish-pypi ||
  fail 'scripts/publish-pypi must use uv trusted publishing'
grep -Fq 'cargo package --workspace --locked --no-verify' scripts/publish-crates ||
  fail 'scripts/publish-crates must reproduce the crates before publishing'
grep -Fq 'scripts/registry-state' scripts/publish-crates ||
  fail 'scripts/publish-crates must be idempotent'
grep -Fq 'scripts/registry-state' scripts/publish-npm ||
  fail 'scripts/publish-npm must be idempotent'
grep -Fq 'scripts/registry-state' scripts/publish-pypi ||
  fail 'scripts/publish-pypi must be idempotent'
grep -Fq 'just check' .github/workflows/ci.yml || fail 'ci.yml must run just check'
grep -Fq 'just release-tooling-check' .github/workflows/ci.yml ||
  fail 'ci.yml must run the release tooling gate'
grep -Fq 'site/' .github/workflows/docs-pages.yml || fail 'docs-pages.yml must deploy site/'

# The release transaction tags both the module and the Go submodule.
grep -Fq 'go_tag="go/v${version}"' scripts/publish-github-release ||
  fail 'scripts/publish-github-release must tag go/vX.Y.Z'
grep -Fq 'scripts/release-matrix check "$version" "$stage/dist"' scripts/publish-github-release ||
  fail 'scripts/publish-github-release must enforce the full release matrix'
if grep -F 'release-matrix check' scripts/publish-github-release | grep -Fq -- '--exclude-target'; then
  fail 'scripts/publish-github-release must not exclude any target'
fi

[[ $status -eq 0 ]] || exit 1
echo 'workflow and publication contract OK'
