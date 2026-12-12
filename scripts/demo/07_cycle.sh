#!/usr/bin/env bash
# DEMO: a cycle in the work distribution on the triangle 8081-8082-8083 (at most 3 computations)
# FAQ: Can work go round in a cycle? Why does it do no harm?
# TIME: ~15 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "07 cycle of work on the triangle" "Can work go round in a cycle? Why does it do no harm?"
require_healthy
for p in "${IDS[0]} ${IDS[1]}" "${IDS[1]} ${IDS[2]}" "${IDS[0]} ${IDS[2]}"; do
  read -r a b <<<"$p"
  neighbors_line "$a" | grep -q "$(re "$b")" ||
    die "$a and $b are no longer neighbors (a join or repair changed the graph): scripts/demo/99_reset.sh --hard"
done
say "the triangle of the graph: ${IDS[0]} - ${IDS[1]} - ${IDS[2]} (the chord makes it)"
rc=0
# N=7 and no delay: with N=6 only 6-7 TASKs moved in the whole graph, too
# few for a cycle; N=7 moves about 20 and has one in the first
# computation in most runs (measured: 7 of 7 within 3).
MAX_RUNS=3 N=7 DELAY=0s "$(dirname "$0")/../cycle_demo.sh" "${IDS[0]}" "${IDS[1]}" "${IDS[2]}" \
  >"$LOG_DIR/demo-cycle.out" 2>&1 || rc=$?
grep -E '^==> .*(computation [0-9]: |cycle of work)|--TASK|no cycle|handed on|ERROR' "$LOG_DIR/demo-cycle.out" |
  sed 's/^==> /   /' || true
check "a cycle was found within 3 computations (full output: $LOG_DIR/demo-cycle.out)" test "$rc" -eq 0
wait_total 40
