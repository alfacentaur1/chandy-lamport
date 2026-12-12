#!/usr/bin/env bash
# DEMO: 1000 ms send delay on one node: a snapshot catches its boards in a channel; then delay 0, no false failure
# FAQ: How are delays set, what is recorded in the channels?
# TIME: ~25 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "06 setDelay 1000 ms, boards in a channel" "How are delays set, what is recorded in the channels?"
require_healthy
SLOW=${IDS[0]}
SNAP=${IDS[3]}
trap 'api POST "$SLOW" "/setDelay?send=0s&recv=0s&jitter=0s" >/dev/null; demo_end' EXIT
call POST "$SLOW" "/setDelay?send=1000ms&recv=0s&jitter=0s" || die "setDelay failed"
compute_on "$SLOW" 7
say "each snapshot starts right after $SLOW sent a TASK: it is on the way for a second"
caught=""
# sent_more succeeds when SLOW has sent another TASK with boards since
# $b, or the computation is over.
sent_more() {
  [ "$(new_logs "msg=TASK_SENT node=$SLOW " | wc -l)" -gt "$b" ] || [ "$(count_events TERMINATION_DETECTED)" -gt 0 ]
}
for try in 1 2 3 4 5; do
  b=$(new_logs "msg=TASK_SENT node=$SLOW " | wc -l)
  wait_until "$SLOW sends a TASK" sent_more >/dev/null
  [ "$(count_events TERMINATION_DETECTED)" -eq 0 ] || break
  id=$(snapshot_now "$SNAP")
  rep=$(get "$(leader)" /snapshot/last | grep -o '"report":{[^}]*}')
  info "snapshot $id: $rep"
  if [ "$(grep -o '"inChannels":[0-9]*' <<<"$rep" | cut -d: -f2)" -gt 0 ]; then
    caught=$id
    break
  fi
done
events "RECORDED" 6
call POST "$SLOW" "/setDelay?send=0s&recv=0s&jitter=0s"
wait_total 40
check "a snapshot caught boards in a channel (inChannels > 0)" test -n "$caught"
check "no false failure (NODE_DOWN, LEADER_DOWN)" test "$(count_events 'NODE_DOWN|LEADER_DOWN')" -eq 0
check "40 solutions on every node" all_total 40 "${IDS[@]}"
