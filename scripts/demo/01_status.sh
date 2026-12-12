#!/usr/bin/env bash
# DEMO: the running system: nodes, leader, succession order, graph (ring + chord), timing, Lamport clocks
# FAQ: What does the system consist of, who is the leader, what is the overlay topology?
# TIME: ~2 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "01 status of the system" "What does the system consist of, who is the leader, what is the overlay topology?"
require_healthy

say "GET /status of every node"
for n in "${IDS[@]}"; do
  st=$(st_of "$n")
  info "$n  leader=$(field leader <<<"$st")  clock(lc)=$(field clock <<<"$st")  epoch=$(field epoch <<<"$st")  connected=$(field connected <<<"$st")"
  info "      neighbors: $(neighbors_line "$n")"
done
st=$(st_of "$(leader)")
say "the leader's view"
info "succession order (leader first): $(grep -o '"order":\[[^]]*\]' <<<"$st" | cut -d: -f2- | tr -d '"[]' | sed 's/,/ → /g')"
info "timing: heartbeat $(field heartbeatInterval <<<"$st"), failure timeout $(field failureTimeout <<<"$st"), election $(field electionTimeout <<<"$st") (the same on every node)"
info "the graph is logical: every message goes through RabbitMQ (queue node.<id> per node)"
check "every node agrees on the leader and on ${#IDS[@]} members" healthy
