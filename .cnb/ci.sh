#!/usr/bin/env bash
set -euo pipefail

# Shared CI runner used by both GitHub Actions (.github/workflows/ci.yml) and
# CNB (.cnb/test.yml) so both platforms execute the exact same verification steps.
#
# Usage:
#   bash .cnb/ci.sh vet    go vet and go mod tidy -diff
#   bash .cnb/ci.sh test   standard and -race test suites
#   bash .cnb/ci.sh wasm   GOOS=js GOARCH=wasm test suite via go_js_wasm_exec
#   bash .cnb/ci.sh build  native, WASM package, and examples/browser-counter builds
#   bash .cnb/ci.sh all    run all of the above in order

mode=${1:-}
case "$mode" in
  vet|test|wasm|build|all) ;;
  *) printf 'Usage: %s vet|test|wasm|build|all\n' "${BASH_SOURCE[0]}" >&2; exit 2 ;;
esac

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo_root=$(cd "$script_dir/.." && pwd)
cd "$repo_root"

run_vet() {
  echo "==> go version"
  go version
  echo "==> go vet ./..."
  GOWORK=off go vet ./...
  echo "==> go mod tidy -diff"
  GOWORK=off go mod tidy -diff
}

run_test() {
  echo "==> go test -v -count=1 ./..."
  GOWORK=off go test -v -count=1 ./...
  echo "==> go test -v -race -count=1 ./..."
  GOWORK=off go test -v -race -count=1 ./...
}

ensure_node() {
  if command -v node >/dev/null 2>&1; then
    return
  fi
  if command -v apt-get >/dev/null 2>&1; then
    echo "==> installing nodejs for GOOS=js GOARCH=wasm execution"
    apt-get update -qq
    DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends nodejs
    return
  fi
  printf 'node is required to execute GOOS=js GOARCH=wasm tests\n' >&2
  exit 1
}

run_wasm() {
  ensure_node
  local goroot gopath gocache gomodcache goproxy
  goroot=$(go env GOROOT)
  gopath=$(go env GOPATH)
  gocache=$(go env GOCACHE)
  gomodcache=$(go env GOMODCACHE)
  goproxy=$(go env GOPROXY)

  echo "==> node --version"
  node --version
  echo "==> GOOS=js GOARCH=wasm go test -v -count=1 ./..."
  env -i \
    HOME="$HOME" \
    PATH="$PATH" \
    GOROOT="$goroot" \
    GOPATH="$gopath" \
    GOCACHE="$gocache" \
    GOMODCACHE="$gomodcache" \
    GOPROXY="$goproxy" \
    GOWORK=off \
    GOOS=js \
    GOARCH=wasm \
    go test -v -count=1 -exec="bash ${goroot}/lib/wasm/go_js_wasm_exec" ./...
}

run_build() {
  echo "==> go build -v ./..."
  GOWORK=off go build -v ./...
  echo "==> GOOS=js GOARCH=wasm go build -v ./..."
  GOWORK=off GOOS=js GOARCH=wasm go build -v ./...
  echo "==> GOOS=js GOARCH=wasm go build examples/browser-counter"
  local tmp_wasm
  tmp_wasm=$(mktemp /tmp/sig-browser-counter.XXXXXX.wasm)
  trap 'rm -f "$tmp_wasm"' RETURN
  GOWORK=off GOOS=js GOARCH=wasm go build -C examples/browser-counter -o "$tmp_wasm" .
}

case "$mode" in
  vet)   run_vet ;;
  test)  run_test ;;
  wasm)  run_wasm ;;
  build) run_build ;;
  all)
    run_vet
    run_test
    run_wasm
    run_build
    ;;
esac
