#!/bin/sh
set -eu

echo "Running standard tests..."
go test -v -race "$@"

echo "Running wasm tests..."
env -i \
  HOME="$HOME" \
  PATH="$PATH" \
  GOROOT="$(go env GOROOT)" \
  GOPATH="$(go env GOPATH)" \
  GOCACHE="$(go env GOCACHE)" \
  GOMODCACHE="$(go env GOMODCACHE)" \
  GOPROXY="$(go env GOPROXY)" \
  GOOS=js \
  GOARCH=wasm \
  go test -v -exec="bash $(go env GOROOT)/lib/wasm/go_js_wasm_exec" "$@"
