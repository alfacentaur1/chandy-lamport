#!/usr/bin/env bash
# DEMO: a RabbitMQ broker fails during the computation: nodes reconnect to another, quorum queues go on, still 92
# FAQ: What if the message broker fails?
# TIME: ~50 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "16 broker failure" "What if the message broker fails?"
require_healthy
DEMO_CLEANUP='broker_start || true'
compute_on "${IDS[2]}" 8
sleep 3
say "stop the broker rabbit1$([ -z "$DEMO_VM" ] || echo " on $(hosts | head -n 1)")"
broker_stop
wait_until "the nodes reconnected" has_log "msg=RABBITMQ_CONNECTED"
events "RABBITMQ_DISCONNECTED|RABBITMQ_CONNECTED|TRANSPORT_DOWN|TRANSPORT_UP|RABBITMQ_BUFFER_FLUSHED" 14
wait_total 92
check "92 on every node with one broker down" all_total 92 "${IDS[@]}"
check "no node declared dead" test "$(count_events 'NODE_DOWN|LEADER_DOWN|FENCED')" -eq 0
say "start rabbit1 again"
broker_start
wait_until "3 brokers in the cluster" brokers_ok 3
