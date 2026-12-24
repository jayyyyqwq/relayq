#!/usr/bin/env bash
# One command to vet, test and run a relayq demo worker against the database in .env.
#
#   ./scripts/run.sh                 # vet, test, then work the default queue
#   SKIP_CHECKS=1 ./scripts/run.sh   # skip vet and tests
#   ./scripts/run.sh stats           # any relayq command: stats, enqueue, retry, purge ...
#
# Try it from a second terminal:
#   go run ./cmd/relayq enqueue echo '{"hello":"world"}'
#   go run ./cmd/relayq stats
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -f .env ]; then
  set -a
  # shellcheck disable=SC1091
  . ./.env
  set +a
fi

if [ -z "${DATABASE_URL:-}" ]; then
  echo "DATABASE_URL is not set. Run ./scripts/setup.sh to create .env." >&2
  exit 1
fi

# The tests create and drop their own schemas, so they can share this database.
export RELAYQ_TEST_DATABASE_URL="${RELAYQ_TEST_DATABASE_URL:-$DATABASE_URL}"

if [ $# -eq 0 ]; then
  set -- work
fi

if [ "$1" = "work" ] && [ "${SKIP_CHECKS:-0}" != "1" ]; then
  echo "== vet"
  go vet ./...
  echo "== test"
  go test ./...
fi

echo "== relayq $*"
exec go run ./cmd/relayq "$@"
