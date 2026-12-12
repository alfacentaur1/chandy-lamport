#!/usr/bin/env bash
# DEMO: POST /leave during the computation: work handed over, no rollback, still 92
# FAQ: How does a node leave gracefully, and why is no rollback needed?
# TIME: ~35 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "10 leave during the computation" "How does a node leave gracefully, and why is no rollback needed?"
require_healthy
V=${IDS[4]}
compute_on "$(leader)" 8
wait_until "work on $V" has_work "$V"
say "POST /leave $V"
call POST "$V" /leave
wait_until "$V stopped by itself" bash -c "! curl -s http://$V/status >/dev/null"
events "LEAVE_START|WORK_HANDED_OVER|TASK_FORWARDED|NODE_LEFT|LEFT" 10
wait_total 92
check "no rollback (no ROLLBACK_START, no NODE_DOWN)" test "$(count_events 'ROLLBACK_START|NODE_DOWN')" -eq 0
check "92 on the 4 nodes" all_total 92 $(live_nodes)
say "clean up: $V joins again"
restore
