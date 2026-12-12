#!/usr/bin/env bash
# DEMO: a frozen process (SIGSTOP, like a hung VM) is declared dead; back with its old state it is FENCED and joins again
# FAQ: Is a failure of a VM / network different from kill? What stops a "zombie" from counting work twice?
# TIME: ~45 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "15 freeze and fencing" "Is a VM or network failure different from kill? What stops a zombie?"
require_healthy
V=${IDS[4]}
compute_on "$(leader)" 8
wait_until "work on $V" has_work "$V"
id=$(snapshot_now "${IDS[1]}")
node_pid "$V"
say "SIGSTOP $V (pid $NODE_PID on ${NODE_AT:-this machine})"
signal_node STOP
trap 'signal_node CONT 2>/dev/null || true; demo_end' EXIT
wait_until "NODE_DOWN of $V and a rollback" has_log "msg=ROLLBACK_APPLIED"
say "SIGCONT: $V goes on with its old state"
signal_node CONT
wait_until "$V fenced and joined again" has_log "msg=JOINED node=$(re "$V") "
events "NODE_DOWN|ROLLBACK_START|FENCED_SENT|FENCED|QUEUE_PURGED|TRANSPORT_[A-Z]+|RABBITMQ_[A-Z]+|NODE_JOINED|JOINED" 16
wait_total 92
check "$V was fenced" has_log "msg=FENCED node=$(re "$V") "
check "92 on all ${#IDS[@]} nodes: nothing counted twice" all_total 92 "${IDS[@]}"
