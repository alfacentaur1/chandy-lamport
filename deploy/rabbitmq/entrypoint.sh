#!/bin/sh
# Writes the Erlang cookie that all brokers of the cluster must share,
# then starts RabbitMQ the way the image does.
set -e
cookie=/var/lib/rabbitmq/.erlang.cookie
umask 077
printf '%s' "$RABBITMQ_CLUSTER_COOKIE" > "$cookie"
chown rabbitmq:rabbitmq "$cookie" 2>/dev/null || true
chmod 400 "$cookie"
exec docker-entrypoint.sh rabbitmq-server
