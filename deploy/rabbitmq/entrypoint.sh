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
#    The seed itself, on its first start, skips the long peer discovery
#    when none of the other brokers runs yet (they wait for it, so there
#    is nobody to find); otherwise discovery would retry for minutes
#    before the seed starts alone. If another broker does run (e.g. the
#    seed was replaced with an empty disk), it keeps the discovery and
#    joins the running cluster.
# 3. Starts RabbitMQ the way the image does.
set -euo pipefail

base=${RABBIT_BASE_DIR:-/var/lib/rabbitmq}  # overridable only for testing the script
seed=${RABBIT_SEED:-rabbit1}
port=${RABBIT_SEED_PORT:-5672}
wait=${RABBIT_SEED_WAIT:-1800}             # seconds; then exit, the restart policy starts the wait again
me=${RABBIT_SELF:-$(hostname)}                # RABBIT_SELF only for testing the script
confd=${RABBIT_CONF_D:-/etc/rabbitmq/conf.d}  # overridable only for testing the script
seedconf=$confd/30-seed-first-start.conf

: "${RABBITMQ_CLUSTER_COOKIE:?RABBITMQ_CLUSTER_COOKIE must be set (the same on every broker)}"
cookie=$base/.erlang.cookie
umask 077
rm -f "$cookie"
printf '%s' "$RABBITMQ_CLUSTER_COOKIE" > "$cookie"
chown rabbitmq:rabbitmq "$cookie" 2>/dev/null || true
chmod 400 "$cookie"

# reachable HOST succeeds if HOST answers on the AMQP port.
reachable() { (exec 3<>"/dev/tcp/$1/$port") 2>/dev/null; }

# The other brokers, from the classic_config list of the configuration.
peers() {
  cat "$confd"/*.conf 2>/dev/null |
    sed -nE 's/^[[:space:]]*cluster_formation\.classic_config\.nodes\.[0-9]+[[:space:]]*=[[:space:]]*[^@]+@([^[:space:]]+).*/\1/p' |
    grep -vx -- "$me" || true
}

rm -f "$seedconf"
blank=$([ -z "$(ls -A "$base/mnesia" 2>/dev/null)" ] && echo yes || true)

if [ "$me" = "$seed" ] && [ -n "$blank" ]; then
  running=""
  for p in $(peers); do
    if reachable "$p"; then running="$running $p"; fi
  done
  if [ -z "$running" ]; then
    echo "entrypoint: first start of the seed $me, no other broker runs: no peer discovery wait"
    printf '%s\n' "# Written by entrypoint.sh for the seed's first start only." \
      "cluster_formation.discovery_retry_limit = 1" \
      "cluster_formation.discovery_retry_interval = 100" > "$seedconf"
    chmod 644 "$seedconf" # umask 077 above is for the cookie; RabbitMQ runs as rabbitmq
  else
    echo "entrypoint: first start of the seed $me, but$running already run: joining them"
  fi
fi

if [ "$me" != "$seed" ] && [ -n "$blank" ]; then
  echo "entrypoint: first start of $me, waiting for the seed $seed (port $port), at most ${wait}s"
  start=$SECONDS
  until reachable "$seed"; do
    if ((SECONDS - start >= wait)); then
      echo "entrypoint: seed $seed not reachable after ${wait}s" >&2
      exit 1
    fi
    sleep 2
  done
  echo "entrypoint: seed $seed is up after $((SECONDS - start))s, starting"
fi

# extra_hosts maps all three names to the machines, this broker's own name
# too. Inside the container that address is the machine, and Erlang asks
# epmd of its own node there: on some hosts Docker does not route it back
# into the container (no hairpin NAT) and the start fails with
# "register/listen error: econnrefused". Our own name resolves locally;
# the other brokers still reach us through the machine's address.
if grep -qE "[[:space:]]$me([[:space:]]|\$)" /etc/hosts 2>/dev/null; then
  hosts=$(grep -vE "^[^#]*[[:space:]]$me([[:space:]]|\$)" /etc/hosts)
  printf '%s\n127.0.1.1\t%s\n' "$hosts" "$me" > /etc/hosts 2>/dev/null ||
    echo "entrypoint: cannot rewrite /etc/hosts, $me may resolve to the machine" >&2
fi

exec docker-entrypoint.sh rabbitmq-server
