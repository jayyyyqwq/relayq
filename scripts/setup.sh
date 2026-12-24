#!/usr/bin/env bash
# Install everything relayq needs: checks the Go toolchain, downloads modules,
# makes sure the project builds, and creates .env from the template.
set -euo pipefail
cd "$(dirname "$0")/.."

MIN_GO="1.25"

if ! command -v go >/dev/null 2>&1; then
  echo "Go is not installed. Get Go ${MIN_GO} or newer from https://go.dev/dl/" >&2
  exit 1
fi

have="$(go env GOVERSION | sed 's/^go//')"
if [ "$(printf '%s\n%s\n' "$MIN_GO" "$have" | sort -V | head -n1)" != "$MIN_GO" ]; then
  echo "Found Go ${have}, need ${MIN_GO} or newer." >&2
  exit 1
fi
echo "go ${have}"

echo "downloading modules"
go mod download

echo "checking the build"
go build ./...

if [ ! -f .env ]; then
  cp .env.example .env
  echo "created .env from .env.example"
fi

if command -v docker >/dev/null 2>&1; then
  echo "docker found: start the database with 'docker compose up -d --wait postgres'"
else
  echo "docker not found: point DATABASE_URL in .env at any Postgres 14 or newer"
fi

echo "setup done. next: ./scripts/run.sh"
