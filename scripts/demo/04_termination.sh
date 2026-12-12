#!/usr/bin/env bash
# DEMO: termination detection: idle reports in heartbeats, then an automatic snapshot with no boards left
# FAQ: How does the system know that the computation has ended?
# TIME: ~8 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "04 termination detection" "How does the system know that the computation has ended?"
require_healthy
compute_on "${IDS[1]}" 5
wait_total 10
events "SNAPSHOT_START|SNAPSHOT_COMPLETE|TERMINATION_DETECTED|COMPUTATION_TERMINATED" 14
check "the leader started an automatic snapshot (auto=true)" has_log "msg=SNAPSHOT_START .*auto=true"
check "TERMINATION_DETECTED with 10 solutions" has_log "msg=TERMINATION_DETECTED .*solutions=10"
check "every node learned it (COMPUTATION_TERMINATED)" test "$(count_events COMPUTATION_TERMINATED)" -ge $((${#IDS[@]} - 1))
