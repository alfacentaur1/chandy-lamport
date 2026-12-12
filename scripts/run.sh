#!/usr/bin/env bash
# Starts the collector and every node of a topology file in the background.
#
# Usage: scripts/run.sh [-v] topologies/ring5.json [N]
#   -v  verbose: the nodes and the collector also log every message.
#   N is the board size used in the printed curl commands (default 8).
#
# Needs RabbitMQ (docker compose up -d) and AMQP_URL, either exported
# or in .env. The programs write their <id>.log to LOG_DIR (exported or in
# .env; default logs/, may be a folder shared by several machines); their
# stdout and stderr and the process IDs stay in logs/ on this machine.
set -euo pipefail

VFLAG=""   # -v or empty, used unquoted
if [ "${1:-}" = "-v" ]; then
  VFLAG=-v
  shift
fi
if [ $# -lt 1 ]; then
  echo "usage: $0 [-v] <topology.json> [N]" >&2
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

LOG_DIR=${LOG_DIR:-logs}
export LOG_DIR             # the programs take -log-dir from it
mkdir -p logs bin "$LOG_DIR"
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

# Each program logs to $LOG_DIR/<id>.log itself; stderr catches startup
# errors. Stdout (the same lines as the log) goes to logs/<id>.out and
# logs/collector.out.
"bin/collector$EXE" $VFLAG -topology "$TOPO" >logs/collector.out 2>logs/collector.err &
echo $! >> logs/pids
echo "started collector"

for id in $IDS; do
  name=${id//:/_}
  "bin/node$EXE" $VFLAG -id "$id" -topology "$TOPO" >"logs/$name.out" 2>"logs/$name.err" &
  echo $! >> logs/pids
  echo "started node $id"
done

FIRST=$(echo "$IDS" | head -n 1)
LAST=$(echo "$IDS" | tail -n 1)
NEW="${FIRST%:*}:8090"   # ID for a node that joins later
cat <<EOF

All running. Try:
  curl -X POST "http://$LAST/compute?n=$N"        # on any node; it spreads by itself
  curl -X POST "http://$FIRST/snapshot"           # next free ID; or ?id=5
  curl "http://$FIRST/status"                     # terminated, totalSolutions
  tail -f $LOG_DIR/collector.log                  # snapshot reports
  tail -f logs/${FIRST//:/_}.out                  # output of one node
  grep -hE "TERMINATION_DETECTED|COMPUTATION_(TERMINATED|RESUMED)" $LOG_DIR/*.log

Join a new node (no -topology; the leader picks its neighbors):
  bin/node$EXE $VFLAG -id $NEW -join $FIRST >logs/${NEW//:/_}.out 2>logs/${NEW//:/_}.err & echo \$! >> logs/pids
  curl "http://$NEW/status"                       # leader, neighbors, epoch
Make a node leave (hands its work to a neighbor, then stops):
  curl -X POST "http://$LAST/leave"
Join, leave and failure events in the logs:
  grep -hE "JOIN_SENT|NODE_JOINED|EDGE_ADDED|JOINED|LEAVE_START|WORK_HANDED_OVER|NODE_LEFT|LEFT|ROLLBACK" $LOG_DIR/*.log

Merge all logs in Lamport order (-v logs: also check lc(RECV) > lc(SEND)):
  go run ./cmd/lclog $LOG_DIR/*.log | less
  go run ./cmd/lclog -check $LOG_DIR/*.log
Freeze a node like a hung machine, then let it go on (it is fenced):
  scripts/freeze_demo.sh $FIRST $LAST

Stop everything:
  kill \$(cat logs/pids) && rm logs/pids
EOF
