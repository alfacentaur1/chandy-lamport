#!/usr/bin/env bash
# DEMO: a whole VM is powered off (default the leader's; DOWN_VM=vm2: two nodes with the successor at once): rollback, still 92; then the VM comes back
# FAQ: What if a whole machine fails? How does it come back?
# TIME: ~100 s (VMs only)
#
# DOWN_VM=vm1|vm2|vm3 picks the VM (a name of DEMO_VMS); default the VM
# of the current leader.
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "18 a whole VM goes down and comes back" "What if a whole machine fails? How does it come back?"

if [ -z "$DEMO_VM" ] || [ -z "${DEMO_VMS:-}" ] || ! command -v multipass >/dev/null; then
  info "needs the three VMs: scripts/vm/up.sh, then . .vm/demo.env (skipped)"
  exit 0
fi
require_healthy

L=$(leader)
if [ -n "${DOWN_VM:-}" ]; then
  VM=$DOWN_VM H=""
  for p in $DEMO_VMS; do [ "${p%%=*}" = "$VM" ] && H=${p#*=}; done
  [ -n "$H" ] || die "DOWN_VM=$VM is not in DEMO_VMS ($DEMO_VMS)"
else
  H=${L%:*}
  VM=$(vm_of "$H")
  [ -n "$VM" ] || die "no VM for $H in DEMO_VMS"
fi
DOWN=()
for n in "${IDS[@]}"; do [ "${n%:*}" = "$H" ] && DOWN+=("$n"); done
mapfile -t REST < <(others_than "${DOWN[@]}")
DEMO_CLEANUP='vms_up >/dev/null 2>&1 || true'

[ "${#DOWN[@]}" -gt 0 ] || die "no node of DEMO_IDS on $VM ($H)"
LEADER_DOWN=""
for n in "${DOWN[@]}"; do [ "$n" = "$L" ] && LEADER_DOWN=1; done
say "$VM ($H): nodes $(for n in "${DOWN[@]}"; do printf '%s%s ' "$n" "$([ "$n" != "$L" ] || echo " (leader)")"; done)and the broker rabbit${VM#vm}"
info "the leader $L and its successor $(st_of "$L" | grep -o '"order":\[[^]]*\]' | cut -d, -f2 | tr -d '"]') keep the snapshot"
compute_on "${REST[0]}" 8
wait_until "work on ${REST[1]}" has_work "${REST[1]}" >/dev/null
id=$(snapshot_now "${REST[0]}")
info "snapshot $id complete"

say "multipass stop --force $VM (power off, no goodbye)"
t0=$SECONDS
multipass stop --force "$VM"
IDS_ALL=("${IDS[@]}")
IDS=("${REST[@]}")
# down_seen NODE succeeds when a NODE_DOWN or LEADER_DOWN names NODE.
down_seen() { has_log "msg=NODE_DOWN .* lc=[0-9]+ node=$(re "$1") |msg=LEADER_DOWN .* leader=$(re "$1")( |\$)"; }
all_down_seen() { local n; for n in "${DOWN[@]}"; do down_seen "$n" || return 1; done; }
if [ -n "$LEADER_DOWN" ]; then
  new_leader() { local l; l=$(leader); [ -n "$l" ] && [ "$l" != "$L" ]; }
  wait_until "a new leader" new_leader >/dev/null
  info "new leader $(leader) after $((SECONDS - t0)) s"
fi
wait_until "${#DOWN[@]} node(s) declared dead" all_down_seen >/dev/null
info "${DOWN[*]} declared dead after $((SECONDS - t0)) s"
wait_until "${#REST[@]} members left" members_all "${#REST[@]}" >/dev/null
wait_total 92
events "LEADER_DOWN|NODE_DOWN|ELECTION_START|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|RABBITMQ_DISCONNECTED|RABBITMQ_CONNECTED|TERMINATION_DETECTED" 24
if [ -n "$LEADER_DOWN" ]; then
  check "a new leader on another VM ($(leader))" test "$(leader)" != "$L"
else
  check "the leader stays $L" test "$(leader)" = "$L"
fi
check "every node of $VM declared dead (${DOWN[*]})" all_down_seen
check "a rollback to a snapshot" has_log "msg=ROLLBACK_APPLIED "
check "92 on the ${#REST[@]} nodes of the other VMs" all_total 92 "${REST[@]}"
check "2 of 3 brokers still a cluster" brokers_ok 2

say "multipass start $VM: the broker rejoins, the node starts again with -join"
mark_logs
multipass start "$VM"
wait_until "ssh to $VM" reachable "$H" >/dev/null
[ "$(multipass info "$VM" | awk '/^IPv4/ {print $2}')" = "$H" ] || die "$VM came back with another address: scripts/vm/up.sh"
fix_mount "$VM" "$H"
rmq_on "$H" up -d >/dev/null 2>&1
wait_until "3 brokers in the cluster" brokers_ok 3
IDS=("${IDS_ALL[@]}")
nl=$(leader)
for n in "${DOWN[@]}"; do start_node "$n" "$nl" >/dev/null; done
wait_until "${#IDS[@]} members again" members_all "${#IDS[@]}"
events "QUEUE_PURGED|JOIN_SENT|NODE_JOINED|JOINED" 10
check "all ${#IDS[@]} nodes members again, leader stays $nl" healthy
