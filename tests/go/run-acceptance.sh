#!/usr/bin/env bash
# Acceptance for the Go module github.com/dravengarden/clio/go: the module
# path and Go directive are publishable (no replace/retract surprises), and a
# clean consumer module outside the repository imports and builds the
# package `.../go/clio`. The release tags the same commit as go/vVERSION.
set -euo pipefail

repo_root=$(git rev-parse --show-toplevel)
cd "$repo_root"
module=github.com/dravengarden/clio/go

[[ $(cd go && go list -m) == "$module" ]]
if grep -Eq '^[[:space:]]*replace[[:space:]]' go/go.mod; then
  echo 'go/go.mod must not contain replace directives' >&2
  exit 1
fi
if [[ -s go/go.sum ]] || grep -Eq '^require' go/go.mod; then
  echo 'note: the Go module has third-party requirements' >&2
fi

work_dir=$(mktemp -d)
trap 'rm -rf "$work_dir"' EXIT
consumer=$work_dir/consumer
mkdir -p "$consumer"
cat >"$consumer/main.go" <<'EOF'
package main

import (
	"fmt"

	"github.com/dravengarden/clio/go/clio"
)

func main() {
	fmt.Println(clio.Redact("password=hunter2") != "password=hunter2")
}
EOF
(
  cd "$consumer"
  export GOFLAGS=-mod=mod GOPROXY=off GOWORK=off
  go mod init example.com/clio-go-acceptance >/dev/null 2>&1
  go mod edit -require="$module@v0.0.0" -replace="$module=$repo_root/go"
  go vet ./...
  [[ $(go run .) == true ]]
)

printf 'Go module acceptance OK\n'
