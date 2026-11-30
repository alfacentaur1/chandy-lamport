#!/usr/bin/env bash
# Batch scenario: controls running nodes through their REST APIs.
# Start the nodes (and the collector) first, then run this script.
set -euo pipefail

# Node API addresses. The first one starts the computation and snapshots.
NODES=(
  "localhost:8081"
  "localhost:8082"
)
N=8            # board size
SNAPSHOTS=3    # how many snapshots to take
PAUSE=2        # seconds between snapshots

INITIATOR="${NODES[0]}"

status_all() {
  for node in "${NODES[@]}"; do
    echo "--- $node"
    curl -s "http://$node/status"
  done
}

echo "== status before"
status_all

echo "== compute n=$N on $INITIATOR"
curl -s -X POST "http://$INITIATOR/compute?n=$N"

# Snapshot IDs must grow, so continue after the last finished one.
last=$(curl -s "http://$INITIATOR/status" | sed -n 's/.*"lastSnapshotId":\([0-9]*\).*/\1/p')
id=$(( ${last:-0} + 1 ))

for _ in $(seq "$SNAPSHOTS"); do
  sleep "$PAUSE"
  echo "== snapshot id=$id on $INITIATOR"
  curl -s -X POST "http://$INITIATOR/snapshot?id=$id"
  id=$((id + 1))
done

sleep "$PAUSE"
echo "== status after"
status_all
