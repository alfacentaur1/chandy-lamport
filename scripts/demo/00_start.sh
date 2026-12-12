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
if [ -n "$DEMO_VM" ]; then
  say "VM mode: machines $(hosts | tr '\n' ' ')"
  vms_up
fi

say "RabbitMQ cluster"
if ! brokers_ok 3; then
  brokers_up
  wait_until "3 brokers in the cluster" brokers_ok 3
fi
info "3 brokers running"

say "old processes and logs"
stop_nodes
purge_queues
if compgen -G "$LOG_DIR/*.log" >/dev/null; then
  arch="$LOG_DIR/archive-$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$arch" && mv "$LOG_DIR"/*.log "$arch"/
  info "old logs moved to $arch"
fi
rm -f "$DEMO_STATE"

say "nodes of $DEMO_TOPOLOGY with -v, STEP_INTERVAL=$STEP_INTERVAL"
start_system
mark_logs
wait_until "a leader and ${#IDS[@]} members on every node" healthy
events "START|LEADER_ELECTED" 12
show_neighbors
check "healthy: one leader ($(leader)), ${#IDS[@]} members" healthy
