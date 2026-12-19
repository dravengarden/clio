#!/usr/bin/env bash
# scripts/render-release-notes contract on a fixture changelog.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"

notes=$(CHANGELOG_FILE=tests/release/CHANGELOG.md PREVIOUS_TAG_OVERRIDE=v0.1.0 \
  scripts/render-release-notes 0.2.0 https://github.com/example/vela)

grep -Fq '## Changes' <<<"$notes"
grep -Fq '### Highlights' <<<"$notes"
grep -Fq '### Known limitations' <<<"$notes"
grep -Fq 'Generate GitHub Release notes from the versioned changelog.' <<<"$notes"
if grep -Fq 'Prepare the next change.' <<<"$notes"; then
  echo 'renderer leaked the Unreleased section' >&2
  exit 1
fi
while IFS= read -r artifact; do
  grep -Fq "\`$artifact\`" <<<"$notes" || {
    printf 'release notes do not list %s\n' "$artifact" >&2
    exit 1
  }
done < <(scripts/release-matrix list 0.2.0)
for retired in 'npm install' 'uv tool install' 'cargo install' 'crates.io' 'PyPI'; do
  if grep -Fq "$retired" <<<"$notes"; then
    printf 'release notes still reference retired distribution channel: %s\n' "$retired" >&2
    exit 1
  fi
done
grep -Fq 'https://github.com/example/vela/compare/v0.1.0...v0.2.0' <<<"$notes"
grep -Fq 'https://github.com/example/vela/blob/v0.2.0/docs/install.md' <<<"$notes"

if CHANGELOG_FILE=tests/release/CHANGELOG.md \
  scripts/render-release-notes 0.1.0 https://github.com/example/vela \
  >/dev/null 2>&1; then
  echo 'renderer accepted a release without known limitations' >&2
  exit 1
fi
if CHANGELOG_FILE=tests/release/CHANGELOG.md \
  scripts/render-release-notes 9.9.9 https://github.com/example/vela \
  >/dev/null 2>&1; then
  echo 'renderer accepted a version without a changelog section' >&2
  exit 1
fi

echo 'release notes renderer contract OK'
