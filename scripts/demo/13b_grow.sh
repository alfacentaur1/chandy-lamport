#!/usr/bin/env bash
# DEMO: topology 1 -> 5: the nodes of 13a come back (/revive, or -join for those that left); after each step the neighbors and N=5 -> 10
# FAQ: How does the graph grow again, who picks the new edges?
# TIME: ~35 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "13b topology 1 → 5" "How does the graph grow again, who picks the new edges?"
[ -s "$DEMO_STATE" ] || die "no state of 13a_shrink.sh ($DEMO_STATE): run 13a first"
L=$(leader)
if command -v tac >/dev/null; then rev=tac; else rev="tail -r"; fi # macOS has no tac
mapfile -t BACK < <($rev "$DEMO_STATE")
for line in "${BACK[@]}"; do
  v=${line% *} how=${line#* }
  if [ "$how" = kill ]; then
    say "revive $v (via $L)"
    api POST "$v" "/revive?via=$L" >/dev/null
  else
    say "start $v again with -join $L"
    start_node "$v" "$L" >/dev/null
  fi
  n=$(($(live_nodes | wc -l)))
  wait_until "$n members" members_all "$n" >/dev/null
  show_neighbors
  compute_on "$L" 5 >/dev/null
  wait_total 10 >/dev/null
  check "N=5: 10 solutions on $n node(s)" all_total 10 $(live_nodes)
done
rm -f "$DEMO_STATE"
events "REVIVED|JOIN_SENT|NODE_JOINED|EDGE_ADDED" 20
check "the system is whole again" healthy
