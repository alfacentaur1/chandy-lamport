#!/usr/bin/env bash
# DEMO: kill the leader: election (bully), the successor keeps the snapshot and rolls back, still 92
# FAQ: What happens when the leader fails? Where is the snapshot kept?
# TIME: ~40 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "12 kill the leader" "What happens when the leader fails? Where is the snapshot kept?"
require_healthy
L=$(leader)
compute_on "$(others_than "$L" | head -n 1)" 8
wait_until "work on $L" has_work "$L"
id=$(snapshot_now "$L")
info "snapshot $id is kept by the leader and its successor"
say "POST /kill $L (the leader)"
call POST "$L" /kill
wait_until "a new leader rolled back" has_log "msg=ROLLBACK_APPLIED"
events "KILLED|LEADER_DOWN|ELECTION_START|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|KEEPER_SYNC_[A-Z]+" 16
wait_total 92
N=$(leader)
check "a new leader: $N" test -n "$N" -a "$N" != "$L"
check "it rolled back to snapshot $id" has_log "msg=ROLLBACK_START node=$(re "$N") .*snapshot=$id "
check "92 on the 4 live nodes" all_total 92 $(live_nodes)
say "clean up: revive $L (it joins at the end of the succession order, $N stays the leader)"
restore
