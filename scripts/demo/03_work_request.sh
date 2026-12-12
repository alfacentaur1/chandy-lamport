#!/usr/bin/env bash
# DEMO: idle nodes ask a random neighbor for work (WORK_REQUEST), it hands over half its boards (TASK)
# FAQ: How is the work distributed, how does a node ask for work?
# TIME: ~8 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "03 asking for work" "How is the work distributed, how does a node ask for work?"
require_healthy
A=${IDS[0]}
say "N=6 starts on $A: all boards are there first"
compute_on "$A" 6
wait_total 4
say "the first requests and answers (WORK_REQUEST = SEND/RECV with type=WORK_REQUEST, -v)"
new_logs "msg=(SEND|RECV) .*type=WORK_REQUEST" | by_lc | head -n 6 | sed -E 's/^msg=([A-Z]+) node=([^ ]+) lc=([0-9]+) /   lc=\3  \2  \1  /'
events "TASK_SENT|TASK_RECV" 10
check "work was handed over (TASK with boards)" test "$(count_events TASK_SENT)" -ge 1
check "4 solutions on every node" all_total 4 "${IDS[@]}"
