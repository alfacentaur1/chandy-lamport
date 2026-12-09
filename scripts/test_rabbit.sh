#!/usr/bin/env bash
# Runs the integration tests of the RabbitMQ transport against a real
# broker (internal/transport/rabbit_integration_test.go and
# TestRabbitDuplicateHandledOnce in internal/node). Without AMQP_URL they
# are skipped by go test, so plain go test ./... needs no broker.
#
# Usage: scripts/test_rabbit.sh [go test flags, e.g. -race -count=3]
# Needs a running broker (docker compose up -d) and AMQP_URL, exported or
# in .env; AMQP_QUEUE_TYPE as for the programs. The tests create queues
# named node.itest-* and delete them at the end.
set -euo pipefail
cd "$(dirname "$0")/.."

if [ -z "${AMQP_URL:-}" ] && [ -f .env ]; then
  set -a; . ./.env; set +a
fi
if [ -z "${AMQP_URL:-}" ]; then
  echo "AMQP_URL is not set (export it or put it in .env)" >&2
  exit 1
fi

exec go test -count=1 -v "$@" -run 'Rabbit|ParseURLs' ./internal/transport ./internal/node
