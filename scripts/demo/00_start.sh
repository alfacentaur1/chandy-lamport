#!/usr/bin/env bash
# DEMO: start the presentation system: 5 nodes (demo5: ring with a chord), collector, 50 ms steps
# FAQ: How is the system started, what does it look like?
# TIME: ~15 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "00 start the presentation system" "How is the system started, what does it look like?"

if healthy; then
  info "already running and healthy: nothing to do (scripts/demo/99_reset.sh repairs it)"
  exit 0
fi
for n in "${IDS[@]}"; do
  is_local_host "${n%:*}" || die "$n is not on this machine: start the nodes as in docs/DEPLOY.md, then use the scenarios"
done

say "RabbitMQ cluster (docker compose)"
if [ "$(docker compose ps --format '{{.Health}}' 2>/dev/null | grep -c '^healthy$')" -lt 3 ]; then
  docker compose up -d >/dev/null 2>&1
  wait_until "3 healthy brokers" sh -c '[ "$(docker compose ps --format "{{.Health}}" | grep -c "^healthy$")" -ge 3 ]'
fi
info "3 brokers healthy"

say "old processes and logs"
if [ -s logs/pids ]; then
  kill $(cat logs/pids) 2>/dev/null || true
  rm -f logs/pids
  sleep 1
fi
if compgen -G "$LOG_DIR/*.log" >/dev/null; then
  arch="$LOG_DIR/archive-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$arch" && mv "$LOG_DIR"/*.log "$arch"/
  info "old logs moved to $arch"
fi
rm -f "$DEMO_STATE"

say "nodes of $DEMO_TOPOLOGY with -v, STEP_INTERVAL=$STEP_INTERVAL"
scripts/run.sh -v "$DEMO_TOPOLOGY" | grep '^started' | sed 's/^/   /'
mark_logs
wait_until "a leader and ${#IDS[@]} members on every node" healthy
events "START|LEADER_ELECTED" 12
show_neighbors
check "healthy: one leader ($(leader)), ${#IDS[@]} members" healthy
