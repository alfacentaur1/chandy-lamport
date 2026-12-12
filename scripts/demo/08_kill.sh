#!/usr/bin/env bash
# DEMO: POST /kill during the computation: failure detected, rollback to the last snapshot, still 92
# FAQ: How is a node failure handled (detection, rollback, no work lost)?
# TIME: ~40 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "08 kill a node" "How is a node failure handled (detection, rollback, no work lost)?"
require_healthy
V=${IDS[3]}
compute_on "$(leader)" 8
wait_until "work on $V" has_work "$V"
id=$(snapshot_now "${IDS[1]}")
info "snapshot $id complete: the rollback will go back to it"
say "POST /kill $V (the process and REST go on, it takes nothing from its queue)"
call POST "$V" /kill
wait_until "failure of $V detected and rolled back" has_log "msg=ROLLBACK_APPLIED"
events "KILLED|NODE_DOWN|ROLLBACK_START|ROLLBACK_APPLIED" 12
wait_total 92
check "rollback to snapshot $id" has_log "msg=ROLLBACK_START .*snapshot=$id "
check "92 on the 4 live nodes" all_total 92 $(live_nodes)
say "clean up: revive $V"
restore
