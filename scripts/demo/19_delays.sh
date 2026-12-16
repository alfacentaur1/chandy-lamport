#!/usr/bin/env bash
# DEMO: different send/recv/jitter delays on every node: limits of /setDelay, consistent snapshots with boards in channels, no false failure, still 40
# FAQ: How are delays set and tested? What do they change and what not (FIFO, failure detection, snapshot invariant)?
# TIME: ~50 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "19 delays on every node" "How are delays set and tested? What do they change and what not?"
require_healthy

# delays_of NODE prints the delays NODE reports in /status.
delays_of() { st_of "$1" | grep -o '"delays":{[^}]*}'; }

# code_of METHOD NODE PATH prints the HTTP status of the request.
code_of() { local out; out=$(api "$@"); echo "${out##*$'\n'}"; }

reset_all='for n in "${IDS[@]}"; do api POST "$n" "/setDelay?send=0s&recv=0s&jitter=0s" >/dev/null || true; done'
DEMO_CLEANUP=$reset_all

# --- 1. the API: limits and partial changes ----------------------------------

say "limits of /setDelay on ${IDS[0]}"
check "send=5s is refused (400): it would cause false failures" test "$(code_of POST "${IDS[0]}" "/setDelay?send=5s")" = 400
check "a value that is not a duration is refused (400)" test "$(code_of POST "${IDS[0]}" "/setDelay?send=abc")" = 400
check "nothing changed by the refused calls" test "$(delays_of "${IDS[0]}")" = '"delays":{"send":"0s","recv":"0s","jitter":"0s"}'
call POST "${IDS[0]}" "/setDelay?send=300ms" >/dev/null
call POST "${IDS[0]}" "/setDelay?recv=200ms" >/dev/null
info "${IDS[0]} after send=300ms, then recv=200ms: $(delays_of "${IDS[0]}")"
check "a missing parameter keeps its value" test "$(delays_of "${IDS[0]}")" = '"delays":{"send":"300ms","recv":"200ms","jitter":"0s"}'

# --- 2. a different delay on every node --------------------------------------
# send + recv + jitter stays under 1.5 s (the limit with the local timeouts;
# 3 s on the VMs).

say "a different delay on every node (jitter: random extra delay, the order of messages is kept)"
DELAYS=(
  "send=400ms&recv=200ms&jitter=300ms"
  "send=0s&recv=600ms&jitter=200ms"
  "send=800ms&recv=0s&jitter=400ms"
  "send=0s&recv=0s&jitter=500ms"
  "send=0s&recv=0s&jitter=0s"
)
for i in "${!IDS[@]}"; do
  call POST "${IDS[$i]}" "/setDelay?${DELAYS[$i]:-send=0s&recv=0s&jitter=0s}" >/dev/null || die "setDelay on ${IDS[$i]} failed"
  info "${IDS[$i]}: $(delays_of "${IDS[$i]}")"
done

# --- 3. computation and snapshots under the delays ---------------------------

compute_on "${IDS[4]}" 7
wait_until "work on ${IDS[2]}" has_work "${IDS[2]}"
totals_ok=1 caught=""
for try in 1 2 3 4; do
  running "${IDS[0]}" || break
  id=$(snapshot_now "${IDS[$((try % ${#IDS[@]}))]}")
  last=$(get "$(leader)" /snapshot/last)
  rep=$(grep -o '"report":{[^}]*}' <<<"$last")
  info "snapshot $id: $rep"
  [ "$(field id <<<"$last")" = "$id" ] || { info "the leader returned another snapshot"; totals_ok=""; }
  [ "$(grep -o '"total":[0-9]*' <<<"$rep" | cut -d: -f2)" = 40 ] || totals_ok=""
  if [ "$(grep -o '"inChannels":[0-9]*' <<<"$rep" | cut -d: -f2)" -gt 0 ]; then
    caught=$id
    break
  fi
done
events "DELAY_SET|SNAPSHOT_START|SNAPSHOT_COMPLETE|TERMINATION_DETECTED" 20
wait_total 40

check "every snapshot: solutions + remaining boards (also in channels) = 40" test -n "$totals_ok"
check "a snapshot caught boards in a channel (inChannels > 0)" test -n "$caught"
check "40 solutions on every node" all_total 40 "${IDS[@]}"
check "no false failure or election (NODE_DOWN, LEADER_DOWN, ELECTION, FENCED)" \
  test "$(count_events 'NODE_DOWN|LEADER_DOWN|ELECTION_START|FENCED')" -eq 0

say "delays back to 0"
eval "$reset_all"
zero_all() {
  local n
  for n in "${IDS[@]}"; do [ "$(delays_of "$n")" = '"delays":{"send":"0s","recv":"0s","jitter":"0s"}' ] || return 1; done
}
check "all delays 0 again" zero_all
