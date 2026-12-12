#!/usr/bin/env bash
# DEMO: two nodes start a computation at the same time: all keep the one with the larger Lamport timestamp
# FAQ: What if two nodes start at once? What are the Lamport clocks used for?
# TIME: ~15 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "14 concurrent start" "What if two nodes start at once? What are the Lamport clocks used for?"
require_healthy
B=${IDS[1]} C=${IDS[3]}
trap 'for x in "$B" "$C"; do api POST "$x" "/setDelay?send=0s&recv=0s&jitter=0s" >/dev/null; done; demo_end' EXIT
say "$B and $C send with 1000 ms delay: neither hears of the other's start in time"
api POST "$B" "/setDelay?send=1000ms" >/dev/null
api POST "$C" "/setDelay?send=1000ms" >/dev/null
api POST "$B" "/compute?n=6" >"$LOG_DIR/demo-c1" &
api POST "$C" "/compute?n=6" >"$LOG_DIR/demo-c2" &
wait
c1=$(grep -o '"compute":{[^}]*}' "$LOG_DIR/demo-c1" || true)
c2=$(grep -o '"compute":{[^}]*}' "$LOG_DIR/demo-c2" || true)
info "$B → ${c1:-refused}"
info "$C → ${c2:-refused}"
check "both starts accepted (concurrent)" test -n "$c1" -a -n "$c2"
k() { echo "$(grep -o '"clock":[0-9]*' <<<"$1" | cut -d: -f2) $(grep -o '"node":"[^"]*"' <<<"$1" | cut -d'"' -f4)"; }
win=$(printf '%s\n%s\n' "$(k "$c1")" "$(k "$c2")" | sort -k1,1n -k2,2 | tail -n 1)
info "the larger timestamp (clock, then node ID) wins: ${win% *}@${win#* }"
api POST "$B" "/setDelay?send=0s" >/dev/null
api POST "$C" "/setDelay?send=0s" >/dev/null
wait_total 4
events "COMPUTE_START|COMPUTE_ADOPTED" 14
same=1
for n in "${IDS[@]}"; do
  st=$(st_of "$n")
  [ "$(grep -o '"compute":{[^}]*}' <<<"$st" | grep -o '"clock":[0-9]*' | cut -d: -f2)" = "${win% *}" ] || same=""
done
check "every node kept the winner ${win% *}@${win#* }" test -n "$same"
check "4 solutions on every node (the other one counted nowhere)" all_total 4 "${IDS[@]}"
rm -f "$LOG_DIR/demo-c1" "$LOG_DIR/demo-c2"
