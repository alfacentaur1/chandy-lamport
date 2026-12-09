#!/bin/bash
# Entrypoint of every broker of the cluster (docker-compose.yml and
# deploy/rabbitmq/compose-node.yml).
#
# 1. Writes the Erlang cookie that all brokers must share.
# 2. On the first start of a broker (empty data directory), a broker
#    other than the seed (RABBIT_SEED, default rabbit1) waits until the
#    seed answers on its AMQP port, then starts. Peer discovery
#    (classic_config in rabbitmq.conf) retries only for a while and then
#    starts a fresh node alone, so brokers started minutes apart could
#    form separate clusters. With the seed rule they can be started in
#    any order: the cluster forms when the seed is up, the others join
#    it. A broker that is already initialized never waits: it rejoins
#    its cluster by itself.
# 3. Starts RabbitMQ the way the image does.
set -euo pipefail

base=${RABBIT_BASE_DIR:-/var/lib/rabbitmq}  # overridable only for testing the script
seed=${RABBIT_SEED:-rabbit1}
port=${RABBIT_SEED_PORT:-5672}
wait=${RABBIT_SEED_WAIT:-1800}             # seconds; then exit, the restart policy starts the wait again
me=${RABBIT_SELF:-$(hostname)}                # RABBIT_SELF only for testing the script

: "${RABBITMQ_CLUSTER_COOKIE:?RABBITMQ_CLUSTER_COOKIE must be set (the same on every broker)}"
cookie=$base/.erlang.cookie
umask 077
rm -f "$cookie"
printf '%s' "$RABBITMQ_CLUSTER_COOKIE" > "$cookie"
chown rabbitmq:rabbitmq "$cookie" 2>/dev/null || true
chmod 400 "$cookie"

if [ "$me" != "$seed" ] && [ -z "$(ls -A "$base/mnesia" 2>/dev/null)" ]; then
  echo "entrypoint: first start of $me, waiting for the seed $seed (port $port), at most ${wait}s"
  start=$SECONDS
  until (exec 3<>"/dev/tcp/$seed/$port") 2>/dev/null; do
    if (( SECONDS - start >= wait )); then
      echo "entrypoint: seed $seed not reachable after ${wait}s" >&2
      exit 1
    fi
    sleep 2
  done
  echo "entrypoint: seed $seed is up after $((SECONDS - start))s, starting"
fi

exec docker-entrypoint.sh rabbitmq-server
