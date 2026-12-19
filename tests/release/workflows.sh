#!/usr/bin/env bash
# Literal backticks, $ and ${{ }} in single quotes are intentional.
# shellcheck disable=SC2016
# Static contract for .github/workflows: every action pinned by full commit
# SHA, checkout credential persistence disabled, retired registry publish
# workflows absent, and release verification bound to the release matrix.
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

for retired in publish-cargo.yml publish-npm.yml publish-pypi.yml; do
  if [[ -e ".github/workflows/$retired" ]]; then
    fail ".github/workflows/$retired must be removed (npm, PyPI, and crates.io distribution is retired)"
  fi
done

smoke_workflow=.github/workflows/post-publish-smoke.yml
grep -Fq 'types: [published]' "$smoke_workflow" ||
  fail "$smoke_workflow: must run on release published"
grep -Fq 'github.event.release.prerelease == false' "$smoke_workflow" ||
  fail "$smoke_workflow: must skip prereleases"
grep -Fq 'tests/smoke/post-publish.sh' "$smoke_workflow" ||
  fail "$smoke_workflow: must delegate to tests/smoke/post-publish.sh"

grep -Fq 'just check' .github/workflows/ci.yml || fail 'ci.yml must run just check'
grep -Fq 'just release-tooling-check' .github/workflows/ci.yml ||
  fail 'ci.yml must run the release tooling gate'
grep -Fq 'site/' .github/workflows/docs-pages.yml || fail 'docs-pages.yml must deploy site/'

# The release transaction enforces the full release matrix.
grep -Fq 'scripts/release-matrix check "$version" "$stage/dist"' scripts/publish-github-release ||
  fail 'scripts/publish-github-release must enforce the full release matrix'
if grep -F 'release-matrix check' scripts/publish-github-release | grep -Fq -- '--exclude-target'; then
  fail 'scripts/publish-github-release must not exclude any target'
fi

[[ $status -eq 0 ]] || exit 1
echo 'workflow and publication contract OK'
