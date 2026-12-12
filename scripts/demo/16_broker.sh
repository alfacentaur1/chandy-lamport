#!/usr/bin/env bash
# DEMO: a RabbitMQ broker fails during the computation: nodes reconnect to another, quorum queues go on, still 92
# FAQ: What if the message broker fails?
# TIME: ~50 s
set -euo pipefail
. "$(dirname "$0")/lib_demo.sh"
demo_begin "16 broker failure" "What if the message broker fails?"
require_healthy
STOP=${DEMO_BROKER_STOP:-docker compose stop rabbit1}
START=${DEMO_BROKER_START:-docker compose start rabbit1}
trap 'sh -c "$START" >/dev/null 2>&1 || true; demo_end' EXIT
compute_on "${IDS[2]}" 8
sleep 3
say "$STOP"
sh -c "$STOP" >/dev/null 2>&1
wait_until "the nodes reconnected" has_log "msg=RABBITMQ_CONNECTED"
events "RABBITMQ_DISCONNECTED|RABBITMQ_CONNECTED|TRANSPORT_DOWN|TRANSPORT_UP|RABBITMQ_BUFFER_FLUSHED" 14
wait_total 92
check "92 on every node with one broker down" all_total 92 "${IDS[@]}"
check "no node declared dead" test "$(count_events 'NODE_DOWN|LEADER_DOWN|FENCED')" -eq 0
say "$START"
sh -c "$START" >/dev/null 2>&1
if [ -z "${DEMO_BROKER_START:-}" ]; then
  wait_until "3 healthy brokers" sh -c '[ "$(docker compose ps --format "{{.Health}}" | grep -c "^healthy$")" -ge 3 ]'
fi
