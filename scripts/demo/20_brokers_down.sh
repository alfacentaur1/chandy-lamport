#!/usr/bin/env bash
# DEMO: two (BROKERS=2) or all three (BROKERS=3) RabbitMQ brokers down during the computation: nodes wait without false failures, go on when the brokers are back, still 92
# FAQ: What if more than one broker fails, or all of them?
# TIME: ~70 s
#
# BROKERS=2 (default) stops rabbit2 and rabbit3: the last broker has no
# majority and pauses itself (pause_minority). BROKERS=3 stops all three.
# HOLD (seconds, default 20) is how long they stay down: longer than
# FAILURE_TIMEOUT, so a node that took the silence for a failure would
# declare the others dead.
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
BROKERS=${BROKERS:-2}
HOLD=${HOLD:-20}
case $BROKERS in 2 | 3) ;; *) die "BROKERS must be 2 or 3" ;; esac
demo_begin "20 $BROKERS brokers down" "What if more than one broker fails, or all of them?"
require_healthy
DEMO_CLEANUP='brokers_up || true'

# the brokers to stop: the last BROKERS of rabbit1..3 (on the VMs: of the VM hosts)
mapfile -t HOSTS < <(hosts)
STOP=()
for i in $(seq $((4 - BROKERS)) 3); do STOP+=("$i"); done

stop_brokers() {
  local i
  for i in "${STOP[@]}"; do
    if [ -n "$DEMO_VM" ]; then rmq_on "${HOSTS[$((i - 1))]}" stop rabbit >/dev/null 2>&1 &
    else docker compose stop "rabbit$i" >/dev/null 2>&1 & fi
  done
  wait
}
start_brokers() {
  local i
  for i in "${STOP[@]}"; do
    if [ -n "$DEMO_VM" ]; then rmq_on "${HOSTS[$((i - 1))]}" up -d >/dev/null 2>&1 &
    else docker compose start "rabbit$i" >/dev/null 2>&1 & fi
  done
  wait
}

# nodes_logged MSG COUNT succeeds when COUNT different nodes logged MSG.
nodes_logged() {
  [ "$(new_logs "msg=$1 " | grep -o 'node=[^ ]*' | sort -u | wc -l | tr -d ' ')" -ge "$2" ]
}

L=$(leader)
compute_on "${IDS[2]}" 8
wait_until "work on ${IDS[4]}" has_work "${IDS[4]}" >/dev/null

say "stop $(for i in "${STOP[@]}"; do printf 'rabbit%s%s ' "$i" "$([ -z "$DEMO_VM" ] || echo " (${HOSTS[$((i - 1))]})")"; done)"
[ "$BROKERS" = 3 ] || info "rabbit1 is left alone without a majority: it pauses itself and drops its clients"
stop_brokers
wait_until "every node lost its broker (TRANSPORT_DOWN)" nodes_logged TRANSPORT_DOWN "${#IDS[@]}"

say "brokers down for ${HOLD} s (longer than the failure timeout)"
sleep "$HOLD"
for n in "${IDS[@]}"; do
  st=$(st_of "$n")
  info "$n: leader $(field leader <<<"$st"), pending $(field pending <<<"$st"), solutions $(field totalSolutions <<<"$st")"
done
check "REST of every node answers during the outage" bash -c 'for n in "$@"; do curl -s -m3 "http://$n/status" >/dev/null || exit 1; done' _ "${IDS[@]}"
check "nobody declared dead during the outage" test "$(count_events 'NODE_DOWN|LEADER_DOWN|ELECTION_START')" -eq 0

say "start the brokers again"
start_brokers
wait_until "every node connected again (TRANSPORT_UP)" nodes_logged TRANSPORT_UP "${#IDS[@]}"
wait_until "3 brokers in the cluster" brokers_ok 3
events "TRANSPORT_DOWN|TRANSPORT_UP|RABBITMQ_BUFFER_FLUSHED|LEADER_ANNOUNCED|TERMINATION_DETECTED" 16
wait_total 92

check "92 on every node" all_total 92 "${IDS[@]}"
check "the leader is still $L" test "$(leader)" = "$L"
check "no failure, election, fencing or rollback" \
  test "$(count_events 'NODE_DOWN|LEADER_DOWN|ELECTION_START|FENCED|ROLLBACK_START')" -eq 0
check "all ${#IDS[@]} nodes members" members_all "${#IDS[@]}"
