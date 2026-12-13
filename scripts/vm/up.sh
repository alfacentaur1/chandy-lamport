#!/usr/bin/env bash
# Sets up and starts the presentation system on three Multipass VMs, from
# the Mac, in one go (docs/DEPLOY.md does the same by hand). Safe to run
# again: every step skips what is already done.
#
#   scripts/vm/up.sh           VMs, Docker, the shared log folder, binaries,
#                              .env, the RabbitMQ cluster, then the 5 nodes
#                              and the collector (scripts/demo/00_start.sh)
#   scripts/vm/up.sh --no-nodes  everything except the nodes
#
# Then, in every shell that runs scenarios:
#   . .vm/demo.env
#   scripts/demo.sh 01
#
# Layout (deploy/TOPOLOGY.md): vm1 rabbit1 (seed) + 8081, vm2 rabbit2 +
# 8082, 8084, vm3 rabbit3 + 8083, 8085 + collector. The VMs' addresses come
# from Multipass; deploy/topology.json is deploy/topology-3vm.json with them.
#
# Needs: multipass (brew install --cask multipass), go, bash 4+, and in
# .env the RabbitMQ user, password and cookie of the local cluster (the
# VMs get the same ones). Writes .vm/ (git-ignored): an ssh key for the
# VMs, their .env files, Linux binaries and demo.env.
#
# Environment: VM_CPUS (2), VM_MEMORY (2G), VM_DISK (10G), VM_IMAGE (24.04),
# STEP_INTERVAL (50ms), VM_FAILURE_TIMEOUT (10s), VM_ELECTION_TIMEOUT (6s),
# VM_LOG_DIR on the Mac (~/chandy-logs).
set -euo pipefail
. "$(dirname "$0")/../lib.sh" # cd to the repository root, info, die, wait_until

VMS=(vm1 vm2 vm3)
PORTS=("8081" "8082 8084" "8083 8085") # nodes of vm1, vm2, vm3
STATE=$PWD/.vm
MAC_LOGS=${VM_LOG_DIR:-$HOME/chandy-logs}
STEP_INTERVAL=${STEP_INTERVAL:-50ms}
# Longer than on one machine: a VM that dies stops its broker too, and the
# quorum queues it led need a few seconds to elect new leaders; no node
# may be declared dead meanwhile.
VM_FAILURE_TIMEOUT=${VM_FAILURE_TIMEOUT:-10s}
VM_ELECTION_TIMEOUT=${VM_ELECTION_TIMEOUT:-6s}
WITH_NODES=1
[ "${1:-}" = --no-nodes ] && WITH_NODES=""

command -v multipass >/dev/null || die "multipass is missing: brew install --cask multipass"
command -v go >/dev/null || die "go is missing"
[ -f .env ] || die ".env is missing (cp .env.example .env, see docs/DEPLOY.md)"
envval() { grep -E "^$1=" .env | tail -n 1 | cut -d= -f2- | tr -d '"'"'"; }
R_USER=$(envval RABBITMQ_DEFAULT_USER)
R_PASS=$(envval RABBITMQ_DEFAULT_PASS)
R_COOKIE=$(envval RABBITMQ_CLUSTER_COOKIE)
[ -n "$R_USER" ] && [ -n "$R_PASS" ] && [ -n "$R_COOKIE" ] ||
  die ".env needs RABBITMQ_DEFAULT_USER, RABBITMQ_DEFAULT_PASS and RABBITMQ_CLUSTER_COOKIE"
mkdir -p "$STATE" "$MAC_LOGS"
chmod 700 "$STATE"
chmod 777 "$MAC_LOGS" # the VMs write as their own user

SSH="ssh -i $STATE/id_ed25519 -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$STATE/known_hosts -o LogLevel=ERROR"
SCP="scp -q -i $STATE/id_ed25519 -o StrictHostKeyChecking=accept-new -o UserKnownHostsFile=$STATE/known_hosts -o LogLevel=ERROR"
export SSH

step "ssh key for the VMs"
[ -f "$STATE/id_ed25519" ] || ssh-keygen -q -t ed25519 -N '' -C chandy-vms -f "$STATE/id_ed25519"
PUB=$(cat "$STATE/id_ed25519.pub")
info "$STATE/id_ed25519"

step "VMs"
for vm in "${VMS[@]}"; do
  if ! multipass info "$vm" >/dev/null 2>&1; then
    info "multipass launch $vm (a few minutes the first time)"
    multipass launch "${VM_IMAGE:-24.04}" --name "$vm" --cpus "${VM_CPUS:-2}" --memory "${VM_MEMORY:-2G}" \
      --disk "${VM_DISK:-10G}" --timeout 900
  elif ! multipass info "$vm" | grep -c '^State: *Running' >/dev/null; then
    info "multipass start $vm"
    multipass start "$vm"
  fi
done
IPS=()
for vm in "${VMS[@]}"; do
  ip=$(multipass info "$vm" | awk '/^IPv4/ {print $2}')
  [ -n "$ip" ] || die "$vm has no IPv4 address (multipass info $vm)"
  IPS+=("$ip")
  info "$vm $ip"
done

step "Docker, ssh key and the log folder in every VM"
# multipass exec can hang on the Mac after its command ended, so it only
# puts the ssh key in place; everything else goes over ssh.
on() { $SSH -o BatchMode=yes -o ConnectTimeout=5 "ubuntu@$1" "${@:2}"; }
# quiet check for wait_until (its own messages, e.g. a timeout, still show)
mounted_on() { on "$1" 'mountpoint -q /mnt/chandy-logs' 2>/dev/null; }
for i in 0 1 2; do
  vm=${VMS[$i]} ip=${IPS[$i]}
  if ! on "$ip" true 2>/dev/null; then
    info "$vm: ssh key"
    multipass exec "$vm" -- bash -c "grep -qxF '$PUB' ~/.ssh/authorized_keys 2>/dev/null || echo '$PUB' >> ~/.ssh/authorized_keys" </dev/null
    on "$ip" true || die "ssh ubuntu@$ip does not work"
  fi
  if ! on "$ip" 'command -v docker >/dev/null && docker compose version >/dev/null 2>&1'; then
    info "$vm: apt install docker.io docker-compose-v2"
    on "$ip" 'sudo DEBIAN_FRONTEND=noninteractive bash -c "apt-get update -qq && apt-get install -y -qq docker.io docker-compose-v2 >/dev/null && usermod -aG docker ubuntu"'
  fi
  on "$ip" 'sudo docker image inspect rabbitmq:4.1-management >/dev/null 2>&1' ||
    { info "$vm: docker pull rabbitmq:4.1-management"; on "$ip" 'sudo docker pull -q rabbitmq:4.1-management >/dev/null'; }
  if ! on "$ip" 'mountpoint -q /mnt/chandy-logs'; then
    info "$vm: mount $MAC_LOGS at /mnt/chandy-logs"
    # after a hard power off Multipass may still list the mount: drop it first
    multipass umount "$vm:/mnt/chandy-logs" </dev/null >/dev/null 2>&1 || true
    multipass mount "$MAC_LOGS" "$vm:/mnt/chandy-logs" </dev/null >/dev/null 2>&1 || true
    if ! on "$ip" 'mountpoint -q /mnt/chandy-logs'; then
      # its sshfs process is stuck: a clean restart of the VM mounts it again
      info "$vm: multipass restart (the mount is stuck)"
      multipass restart "$vm" </dev/null
      TIMEOUT=180 wait_until "/mnt/chandy-logs mounted in $vm" mounted_on "$ip"
    fi
  fi
  info "$vm ready (docker, ssh, /mnt/chandy-logs)"
done

step "topology with the VMs' addresses: deploy/topology.json"
sed -e "s/192\.168\.64\.2:/@1:/g" -e "s/192\.168\.64\.3:/@2:/g" -e "s/192\.168\.64\.4:/@3:/g" deploy/topology-3vm.json |
  sed -e "s/@1:/${IPS[0]}:/g" -e "s/@2:/${IPS[1]}:/g" -e "s/@3:/${IPS[2]}:/g" >deploy/topology.json
IDS=()
for i in 0 1 2; do for p in ${PORTS[$i]}; do IDS+=("${IPS[$i]}:$p"); done; done
mapfile -t IDS < <(printf '%s\n' "${IDS[@]}" | sort -t: -k2,2n) # 8081 … 8085
info "${IDS[*]}"

step "Linux binaries"
case $(on "${IPS[0]}" uname -m) in
  aarch64 | arm64) ARCH=arm64 ;;
  x86_64) ARCH=amd64 ;;
  *) die "unknown architecture of vm1" ;;
esac
GOOS=linux GOARCH=$ARCH go build -o "$STATE/bin/node" ./cmd/node
GOOS=linux GOARCH=$ARCH go build -o "$STATE/bin/collector" ./cmd/collector
info "$STATE/bin (linux/$ARCH)"
BIN_SUM=$(cat "$STATE/bin/node" "$STATE/bin/collector" | shasum | cut -c1-16)
BIN_CHANGED=""

step ".env and files of every VM"
url() { echo "amqp://$R_USER:$R_PASS@$1:5672/"; }
for i in 0 1 2; do
  vm=${VMS[$i]} ip=${IPS[$i]}
  others=()
  for j in 0 1 2; do [ "$j" = "$i" ] || others+=("$(url "${IPS[$j]}")"); done
  umask 077
  cat >"$STATE/env.$vm" <<EOF
RABBIT_NAME=rabbit$((i + 1))
RABBIT1_IP=${IPS[0]}
RABBIT2_IP=${IPS[1]}
RABBIT3_IP=${IPS[2]}
RABBITMQ_CLUSTER_COOKIE=$R_COOKIE
RABBITMQ_DEFAULT_USER=$R_USER
RABBITMQ_DEFAULT_PASS=$R_PASS
AMQP_URL=$(url "$ip"),${others[0]},${others[1]}
LOG_DIR=/mnt/chandy-logs
STEP_INTERVAL=$STEP_INTERVAL
FAILURE_TIMEOUT=$VM_FAILURE_TIMEOUT
ELECTION_TIMEOUT=$VM_ELECTION_TIMEOUT
EOF
  umask 022
  $SSH "ubuntu@$ip" 'mkdir -p chandy-lamport/bin chandy-lamport/deploy chandy-lamport/logs'
  # a running binary cannot be overwritten ("text file busy"): upload
  # under another name and rename, the running processes keep the old file
  # running nodes keep the old binary until they start again: note a change
  [ "$(on "$ip" 'cat chandy-lamport/.bin-sum 2>/dev/null')" = "$BIN_SUM" ] || BIN_CHANGED=1
  $SCP "$STATE/bin/node" "ubuntu@$ip:chandy-lamport/bin/node.new"
  $SCP "$STATE/bin/collector" "ubuntu@$ip:chandy-lamport/bin/collector.new"
  $SSH "ubuntu@$ip" "cd chandy-lamport/bin && mv -f node.new node && mv -f collector.new collector && echo $BIN_SUM > ../.bin-sum"
  $SCP -r deploy/rabbitmq deploy/topology.json "ubuntu@$ip:chandy-lamport/deploy/"
  $SCP "$STATE/env.$vm" "ubuntu@$ip:chandy-lamport/.env"
  $SSH "ubuntu@$ip" 'chmod 600 chandy-lamport/.env'
  info "$vm: ~/chandy-lamport (bin, deploy, .env)"
done

step "RabbitMQ cluster"
# The broker config is mounted from files, so docker compose does not see
# a change. With a new one all three restart together: values such as
# net_ticktime must be the same on every broker.
SUM=$(cat deploy/rabbitmq/rabbitmq.conf deploy/rabbitmq/advanced.config deploy/rabbitmq/entrypoint.sh | shasum | cut -c1-16)
changed=""
for i in 0 1 2; do
  [ "$(on "${IPS[$i]}" 'cat chandy-lamport/.broker-config 2>/dev/null')" = "$SUM" ] || changed=1
done
# A cluster split into partitions (e.g. the Mac slept and the VMs stood
# still longer than net_ticktime) does not heal by itself: restart all.
for i in 0 1 2; do
  on "${IPS[$i]}" 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env exec -T rabbit rabbitmq-diagnostics -q cluster_status --formatter json 2>/dev/null' |
    grep -q '"partitions":{"' && { changed=1; info "RabbitMQ cluster split into partitions: restarting all three brokers"; break; }
done
if [ -n "$changed" ]; then
  info "restarting all three brokers together"
  for i in 0 1 2; do
    on "${IPS[$i]}" 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env stop' >/dev/null 2>&1 || true
  done
fi
for i in 0 1 2; do
  $SSH "ubuntu@${IPS[$i]}" 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env up -d' >/dev/null 2>&1 ||
    die "docker compose up on ${VMS[$i]} failed (ssh ubuntu@${IPS[$i]}, then the command by hand)"
done
running() {
  [ "$($SSH "ubuntu@${IPS[0]}" 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env exec -T rabbit rabbitmq-diagnostics -q cluster_status --formatter json' 2>/dev/null |
    grep -o '"running_nodes":\[[^]]*\]' | grep -o 'rabbit@' | wc -l)" -ge 3 ]
}
TIMEOUT=300 wait_until "rabbit1, rabbit2 and rabbit3 in one cluster" running
for i in 0 1 2; do on "${IPS[$i]}" "echo $SUM > chandy-lamport/.broker-config"; done

step "demo.env for the scenarios on the Mac"
# .vm/vm NAME [COMMAND]: a shell or a command on vm1, vm2 or vm3 (ssh as ubuntu)
cat >"$STATE/vm" <<EOF
#!/bin/sh
# .vm/vm vm1|vm2|vm3 [COMMAND...]  (written by scripts/vm/up.sh)
case \$1 in vm1) ip=${IPS[0]} ;; vm2) ip=${IPS[1]} ;; vm3) ip=${IPS[2]} ;; *) echo "usage: \$0 vm1|vm2|vm3 [command]" >&2; exit 2 ;; esac
shift
exec $SSH ubuntu@\$ip "\$@"
EOF
chmod +x "$STATE/vm"
{
  echo "# . .vm/demo.env  (written by scripts/vm/up.sh)"
  echo "export DEMO_IDS=\"${IDS[*]}\""
  echo "export DEMO_TOPOLOGY=deploy/topology.json"
  echo "export DEMO_VMS=\"vm1=${IPS[0]} vm2=${IPS[1]} vm3=${IPS[2]}\""
  echo "export LOG_DIR=\"$MAC_LOGS\""
  echo "export SSH_USER=ubuntu"
  echo "export SSH=\"$SSH\""
  echo "export STEP_INTERVAL=$STEP_INTERVAL"
  for n in "${IDS[@]}"; do echo "export N${n##*:808}=$n"; done
  echo "export PATH=/opt/homebrew/bin:\$PATH"
} >"$STATE/demo.env"
info "$STATE/demo.env"

if ! docker info >/dev/null 2>&1 && command -v colima >/dev/null; then
  colima start >/dev/null 2>&1 || true # the log viewer runs in the Docker of the Mac
fi
if command -v docker >/dev/null && docker info >/dev/null 2>&1; then
  step "log viewer on the shared folder"
  LOG_DIR=$MAC_LOGS docker compose --profile viewer up -d viewer >/dev/null 2>&1 &&
    info "https://localhost:${VIEWER_PORT:-8443}/?load" || info "docker compose --profile viewer up -d viewer failed (optional)"
fi

if [ -n "$WITH_NODES" ]; then
  step "nodes and the collector"
  # shellcheck disable=SC1091
  . "$STATE/demo.env"
  if [ -n "$BIN_CHANGED" ]; then
    info "new binaries: all nodes start again"
    scripts/demo/99_reset.sh --hard
  else
    scripts/demo/00_start.sh
  fi
elif [ -n "$BIN_CHANGED" ]; then
  info "new binaries; running nodes keep the old ones until: scripts/demo/99_reset.sh --hard"
fi

cat <<EOF

Ready. In every shell for the scenarios:
  . .vm/demo.env
  scripts/demo.sh            # the list;  scripts/demo.sh 18: a whole VM down and back
  scripts/vm/down.sh         # at the end
EOF
