#!/usr/bin/env bash
# DEMO: start the computation on a node that is not the leader: COMPUTE_START floods along the edges
# FAQ: Who can start the computation, how do the others learn of it (no leader needed)?
# TIME: ~8 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "02 start on a non-leader, flood" "Who can start the computation, how do the others learn of it?"
require_healthy
L=$(leader)
S=$(others_than "$L" | tail -n 1)
say "the leader is $L; start N=6 on $S"
compute_on "$S" 6
wait_total 4
events "COMPUTE_START|COMPUTE_ADOPTED" 12
check "every node took over the computation of $S" test "$(count_events COMPUTE_ADOPTED)" -ge "${#IDS[@]}"
check "the leader did not start it" test "$(new_logs 'msg=COMPUTE_START ' | grep -c "node=$L ")" -eq 0
check "4 solutions on every node" all_total 4 "${IDS[@]}"
