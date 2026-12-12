#!/usr/bin/env bash
# DEMO: topology 5 -> 1: nodes removed one by one, alternately /leave and /kill; after each step the neighbors and N=5 -> 10
# FAQ: Which structures change with the topology, how is the graph repaired? (run 13b after it)
# TIME: ~50 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "13a topology 5 → 1" "Which structures change with the topology, how is the graph repaired?"
require_healthy
L=$(leader)
mapfile -t REST < <(others_than "$L")
: >"$DEMO_STATE"
how=leave
for ((i = ${#REST[@]} - 1; i >= 0; i--)); do
  v=${REST[$i]}
  left=$((${#IDS[@]} - ${#REST[@]} + i))
  say "$how $v → $left node(s)"
  api POST "$v" "/$how" >/dev/null
  echo "$v $how" >>"$DEMO_STATE"
  if [ $how = leave ]; then wait_until "$v gone" bash -c "! curl -s http://$v/status >/dev/null" >/dev/null; fi
  wait_until "$left member(s)" members_all "$left" >/dev/null
  show_neighbors
  compute_on "$L" 5 >/dev/null
  wait_total 10 >/dev/null
  check "N=5: 10 solutions on $left node(s)" all_total 10 $(live_nodes)
  [ $how = leave ] && how=kill || how=leave
done
events "LEAVE_START|NODE_LEFT|KILLED|NODE_DOWN|EDGE_ADDED|ROLLBACK_START" 20
info "run 13b_grow.sh to add them back"
