#!/usr/bin/env bash
# DEMO: POST /revive of a killed node: new incarnation, purged queue, joins again through the leader
# FAQ: How does a failed node come back?
# TIME: ~18 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "09 revive a killed node" "How does a failed node come back?"
require_healthy
V=${IDS[3]}
L=$(leader)
say "setup: kill $V and wait until the others removed it"
api POST "$V" /kill >/dev/null
wait_until "NODE_DOWN of $V" has_log "msg=NODE_DOWN .*node=$(re "$V")( |\$)" >/dev/null
mark_logs
say "POST /revive?via=$L on $V"
call POST "$V" "/revive?via=$L"
wait_until "${#IDS[@]} members" members_all "${#IDS[@]}"
events "REVIVED|QUEUE_PURGED|JOIN_SENT|NODE_JOINED|JOINED|EDGE_ADDED" 10
info "$V → $(neighbors_line "$V")"
compute_on "$L" 6
wait_total 4
check "$V joined again (JOINED)" has_log "msg=JOINED node=$(re "$V") "
check "4 solutions on all ${#IDS[@]} nodes" all_total 4 "${IDS[@]}"
