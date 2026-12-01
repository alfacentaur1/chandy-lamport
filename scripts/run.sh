#!/usr/bin/env bash
# Starts the collector and every node of a topology file in the background.
#
# Usage: scripts/run.sh topologies/ring5.json [N]
#   N is the board size used in the printed curl commands (default 8).
#
# Needs RabbitMQ (docker compose up -d) and AMQP_URL, either exported
# or in .env. Logs go to logs/, process IDs to logs/pids.
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "usage: $0 <topology.json> [N]" >&2
  exit 1
fi
TOPO=$1
N=${2:-8}

cd "$(dirname "$0")/.."

if [ -z "${AMQP_URL:-}" ] && [ -f .env ]; then
  set -a; . ./.env; set +a
fi
if [ -z "${AMQP_URL:-}" ]; then
  echo "AMQP_URL is not set (export it or put it in .env)" >&2
  exit 1
fi

mkdir -p logs bin
if [ -s logs/pids ]; then
  echo "logs/pids exists, nodes may still be running. Stop them first:" >&2
  echo "  kill \$(cat logs/pids) && rm logs/pids" >&2
  exit 1
fi

# Build once instead of one "go run" per node.
EXE=$(go env GOEXE)
go build -o "bin/node$EXE" ./cmd/node
go build -o "bin/collector$EXE" ./cmd/collector

# Node IDs are the keys of the JSON object: lines like  "127.0.0.1:8081": [
IDS=$(grep -o '"[^"]*": *\[' "$TOPO" | cut -d'"' -f2)

# Each program logs to logs/<id>.log itself; stderr catches startup errors.
"bin/collector$EXE" -topology "$TOPO" >/dev/null 2>logs/collector.err &
echo $! >> logs/pids
echo "started collector"

for id in $IDS; do
  name=${id//:/_}
  "bin/node$EXE" -id "$id" -topology "$TOPO" >/dev/null 2>"logs/$name.err" &
  echo $! >> logs/pids
  echo "started node $id"
done

FIRST=$(echo "$IDS" | head -n 1)
cat <<EOF

All running. Try:
  curl -X POST "http://$FIRST/compute?n=$N"
  curl -X POST "http://$FIRST/snapshot?id=1"     # next ones: id=2, 3, ...
  curl "http://$FIRST/status"
  tail -f logs/collector.log                      # snapshot reports

Stop everything:
  kill \$(cat logs/pids) && rm logs/pids
EOF
