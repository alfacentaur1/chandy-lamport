#!/usr/bin/env bash
# DEMO: the VM of the leader is powered off (leader, seed broker, a snapshot keeper): new leader, rollback, still 92; then the VM comes back
# FAQ: What if a whole machine fails? How does it come back?
# TIME: ~100 s (VMs only)
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "18 a whole VM goes down and comes back" "What if a whole machine fails? How does it come back?"

if [ -z "$DEMO_VM" ] || [ -z "${DEMO_VMS:-}" ] || ! command -v multipass >/dev/null; then
  info "needs the three VMs: scripts/vm/up.sh, then . .vm/demo.env (skipped)"
  exit 0
fi
require_healthy

L=$(leader)
H=${L%:*}
VM=$(vm_of "$H")
[ -n "$VM" ] || die "no VM for $H in DEMO_VMS"
DOWN=()
for n in "${IDS[@]}"; do [ "${n%:*}" = "$H" ] && DOWN+=("$n"); done
mapfile -t REST < <(others_than "${DOWN[@]}")
DEMO_CLEANUP='vms_up >/dev/null 2>&1 || true'

say "$VM ($H): leader $L, the broker rabbit${VM#vm}, keeper of the snapshot"
compute_on "${REST[0]}" 8
wait_until "work on ${REST[1]}" has_work "${REST[1]}" >/dev/null
id=$(snapshot_now "${REST[0]}")
info "snapshot $id complete: kept by the leader and by its successor ${REST[0]}"

say "multipass stop --force $VM (power off, no goodbye)"
t0=$SECONDS
multipass stop --force "$VM"
IDS_ALL=("${IDS[@]}")
IDS=("${REST[@]}")
new_leader() { local l; l=$(leader); [ -n "$l" ] && [ "$l" != "$L" ]; }
wait_until "a new leader" new_leader >/dev/null
info "new leader $(leader) after $((SECONDS - t0)) s"
wait_total 92
events "LEADER_DOWN|NODE_DOWN|ELECTION_START|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|RABBITMQ_DISCONNECTED|RABBITMQ_CONNECTED|TERMINATION_DETECTED" 20
check "a new leader on another VM ($(leader))" test "$(leader)" != "$L"
check "92 on the ${#REST[@]} nodes of the other VMs" all_total 92 "${REST[@]}"
check "2 of 3 brokers still a cluster" brokers_ok 2

say "multipass start $VM: the broker rejoins, the node starts again with -join"
mark_logs
multipass start "$VM"
wait_until "ssh to $VM" on_host "$H" true >/dev/null 2>&1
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
