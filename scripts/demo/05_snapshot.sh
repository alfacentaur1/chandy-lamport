#!/usr/bin/env bash
# DEMO: a Chandy-Lamport snapshot during the computation and its invariant (solutions + what is left = 92)
# FAQ: Where does the algorithm decide (first MARK saves the state, later MARKs close channels)? What does the snapshot prove?
# TIME: ~30 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "05 snapshot and its invariant" "Where does the algorithm decide? What does the snapshot prove?"
require_healthy
compute_on "${IDS[0]}" 8
wait_until "work on ${IDS[3]}" has_work "${IDS[3]}"
say "snapshot started on ${IDS[2]}"
id=$(snapshot_now "${IDS[2]}")
events "SNAPSHOT_START|STATE_SAVED|MARK_RECV|SNAPSHOT_DONE|SNAPSHOT_COMPLETE" 16
rep=$(get "$(leader)" /snapshot/last | grep -o '"report":{[^}]*}')
info "GET /snapshot/last on the leader: $rep"
total=$(grep -o '"total":[0-9]*' <<<"$rep" | cut -d: -f2)
check "invariant: solutions so far + solutions of the remaining boards (also in channels) = 92" test "$total" = 92
wait_total 92
