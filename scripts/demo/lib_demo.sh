# Helpers of the short presentation scenarios scripts/demo/NN_*.sh.
# Source it, do not run it. It sources ../lib.sh (REST, logs, waiting).
#
# Every scenario shows one thing in at most about 60 s on a running,
# healthy system of five nodes (00_start.sh starts it, 99_reset.sh makes
# it healthy again) and leaves it healthy. Its output: a heading (what it
# shows, which FAQ question), the key log lines with lc and node (in
# colour, filtered), and PASS or FAIL with the time it took.
#
# Environment:
#   DEMO_IDS       node IDs, default 127.0.0.1:8081 … 127.0.0.1:8085
#   DEMO_TOPOLOGY  default topologies/demo5.json (a ring of 5 with the
#                  chord 8081-8083; on the VMs deploy/topology.json from up.sh)
#   STEP_INTERVAL  step of the nodes started by the demo, default 50ms
#   NODE_FLAGS     flags of nodes started again, default -v
#   DEMO_TIMEOUT   seconds per wait, default 90
#   LOG_DIR        as in lib.sh; NO_COLOR=1 turns the colours off
#
# On three VMs (scripts/vm/up.sh): source .vm/demo.env first. It sets
# DEMO_IDS to the VMs' addresses, DEMO_TOPOLOGY, LOG_DIR (the shared
# folder), SSH and SSH_USER (ssh to the VMs) and DEMO_VMS (VM name =
# address, for multipass). With a node ID that is not on this machine the
# scenarios run in VM mode: brokers and nodes are started and stopped
# over ssh, in ~/chandy-lamport (REMOTE_DIR) of every VM.
# shellcheck shell=bash

. "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

read -r -a IDS <<<"${DEMO_IDS:-127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083 127.0.0.1:8084 127.0.0.1:8085}"
DEMO_TOPOLOGY=${DEMO_TOPOLOGY:-topologies/demo5.json}
export STEP_INTERVAL=${STEP_INTERVAL:-50ms}
export NODE_FLAGS=${NODE_FLAGS--v}
TIMEOUT=${DEMO_TIMEOUT:-90} # per wait; lib.sh has set its own 600 already
DEMO_STATE=${LOG_DIR}/demo-state # what 13a removed, for 13b

# The local .env (brokers of this machine); not with .vm/demo.env, whose
# LOG_DIR and STEP_INTERVAL it must not override.
if [ -z "${AMQP_URL:-}" ] && [ -z "${DEMO_VMS:-}" ] && [ -f .env ]; then
  set -a; . ./.env; set +a
fi

# --- colours --------------------------------------------------------------

if { [ -t 1 ] || [ -n "${FORCE_COLOR:-}" ]; } && [ -z "${NO_COLOR:-}" ]; then
  C0=$'\e[0m' CB=$'\e[1m' CDIM=$'\e[2m' CRED=$'\e[31m' CGRN=$'\e[32m' CYEL=$'\e[33m'
  CBLU=$'\e[34m' CMAG=$'\e[35m' CCYN=$'\e[36m'
else
  C0='' CB='' CDIM='' CRED='' CGRN='' CYEL='' CBLU='' CMAG='' CCYN=''
fi

# --- begin, checks, end -----------------------------------------------------

DEMO_FAILS=0
DEMO_T0=$SECONDS

# demo_begin TITLE FAQ prints the heading, notes the log position and
# arranges PASS/FAIL with the time at the end.
demo_begin() {
  DEMO_TITLE=$1
  printf '\n%s%s== %s ==%s\n' "$CB" "$CCYN" "$1" "$C0"
  printf '%s   FAQ: %s%s\n' "$CDIM" "$2" "$C0"
  DEMO_T0=$SECONDS
  trap demo_end EXIT
  mark_logs
}

# DEMO_CLEANUP: commands a scenario wants run at its end (undo a delay,
# unfreeze, start a broker). demo_end runs them after it took the exit
# status, so a cleanup that succeeds cannot turn a FAIL into a PASS.
DEMO_CLEANUP=""

demo_end() {
  local rc=$? dt=$((SECONDS - DEMO_T0))
  trap - EXIT
  # in a subshell: a die inside the cleanup must not end the EXIT trap before PASS/FAIL
  if [ -n "$DEMO_CLEANUP" ]; then (eval "$DEMO_CLEANUP") >/dev/null 2>&1 || true; fi
  if [ "$rc" -eq 0 ] && [ "$DEMO_FAILS" -eq 0 ]; then
    printf '\n%s%sPASS%s  %s  (%ds)\n' "$CB" "$CGRN" "$C0" "$DEMO_TITLE" "$dt"
  else
    printf '\n%s%sFAIL%s  %s  (%ds)\n' "$CB" "$CRED" "$C0" "$DEMO_TITLE" "$dt"
    [ "$rc" -ne 0 ] || rc=1
  fi
  exit "$rc"
}

# say TEXT prints a step of the scenario.
say() { printf '%s-> %s%s\n' "$CB" "$*" "$C0"; }

# check DESCRIPTION COMMAND... runs COMMAND and prints a tick or a cross.
check() {
  local what=$1
  shift
  if "$@"; then
    printf '   %s✓%s %s\n' "$CGRN" "$C0" "$what"
  else
    printf '   %s✗ %s%s\n' "$CRED" "$what" "$C0"
    DEMO_FAILS=$((DEMO_FAILS + 1))
  fi
}

# --- log lines ----------------------------------------------------------------

# events REGEX [MAX] prints the log lines since demo_begin (or mark_logs)
# whose msg matches REGEX, in Lamport order, as "lc node MSG details", in
# the colour of their kind, at most MAX (default 30) of them.
events() {
  local max=${2:-30}
  new_logs "msg=($1) |msg=\"($1)\"" | by_lc | awk -v max="$max" -v r="$CRED" -v g="$CGRN" -v b="$CBLU" \
    -v y="$CYEL" -v m="$CMAG" -v d="$CDIM" -v z="$C0" '
    {
      line = $0; msg = ""
      if (substr(line, 1, 5) == "msg=\"") { e = index(substr(line, 6), "\""); msg = substr(line, 6, e - 1); line = substr(line, e + 7) }
      else { sp = index(line, " "); msg = substr(line, 5, sp - 5); line = substr(line, sp + 1) }
      node = ""; lc = ""
      if (match(line, /^node=[^ ]+ /)) { node = substr(line, 6, RLENGTH - 6); line = substr(line, RLENGTH + 1) }
      if (match(line, /^lc=[0-9]+ ?/)) { lc = substr(line, 4, RLENGTH - 3); sub(/ $/, "", lc); line = substr(line, RLENGTH + 1) }
      c = d
      if (msg ~ /DOWN|KILLED|FENCED|ROLLBACK|ELECTION|LEADER_|DEAD|ABORT|DUPLICATE/) c = r
      else if (msg ~ /SNAPSHOT|MARK|STATE_SAVED|TERMINAT/) c = g
      else if (msg ~ /COMPUTE|TASK|WORK|SOLUTION/) c = b
      else if (msg ~ /JOIN|LEAVE|LEFT|NODE_|EDGE|REVIVED|CONNECT|QUEUE|TOPOLOGY|NEIGHBOR/) c = y
      else if (msg ~ /RABBITMQ|TRANSPORT|DELAY/) c = m
      if (++n <= max) printf "   lc=%-6s %-16s %s%-24s%s %s\n", lc, node, c, msg, z, line
    }
    END { if (n > max) printf "   %s… %d more%s\n", d, n - max, z }'
}

# count_events REGEX prints how many new log lines have a msg matching REGEX.
count_events() { new_logs "msg=($1) |msg=\"($1)\"" | wc -l | tr -d ' '; }

# --- the system -------------------------------------------------------------

st_of() { get "$1" /status; }
alive() { [ -n "$(st_of "$1")" ]; }
killed() { [ "$(st_of "$1" | field killed)" = "true" ]; }

# live_nodes prints the nodes that answer and are not killed.
live_nodes() {
  local n
  for n in "${IDS[@]}"; do alive "$n" && ! killed "$n" && echo "$n"; done
  return 0
}

# leader prints the leader the first live node knows.
leader() {
  local n
  n=$(live_nodes | head -n 1)
  [ -n "$n" ] && st_of "$n" | field leader
}

# others_than X... prints the nodes of IDS that are not among X...
others_than() {
  local n x skip
  for n in "${IDS[@]}"; do
    skip=""
    for x in "$@"; do [ "$n" = "$x" ] && skip=1; done
    [ -n "$skip" ] || echo "$n"
  done
}

# running NODE succeeds while NODE knows of a computation that has not ended.
running() {
  local st
  st=$(st_of "$1")
  [ "$(field terminated <<<"$st")" != "true" ] && [ "$(field n <<<"$st")" != "0" ]
}

# healthy succeeds when all nodes answer, none is killed or computing,
# all agree on one leader and know all of them as members, and their
# transport is connected.
healthy() {
  local n st l=""
  for n in "${IDS[@]}"; do
    st=$(st_of "$n")
    [ -n "$st" ] || return 1
    [ "$(field killed <<<"$st")" = "false" ] && [ "$(field connected <<<"$st")" = "true" ] || return 1
    [ "$(members "$n")" = "${#IDS[@]}" ] || return 1
    [ -n "$(field leader <<<"$st")" ] || return 1
    [ -z "$l" ] || [ "$l" = "$(field leader <<<"$st")" ] || return 1
    l=$(field leader <<<"$st")
    ! running "$n" || return 1
  done
}

# require_healthy waits a little for a healthy system (a scenario before
# may still be finishing) or stops.
require_healthy() {
  local i
  for ((i = 0; i < 30; i++)); do
    healthy && return 0
    sleep 1
  done
  die "the system is not healthy (5 nodes, one leader, no computation): run scripts/demo/99_reset.sh"
}

# compute_on NODE N starts a computation of size N on NODE.
compute_on() {
  local out
  out=$(api POST "$1" "/compute?n=$2")
  [ "${out##*$'\n'}" = 200 ] || die "POST /compute on $1: ${out//$'\n'/ }"
  info "POST /compute?n=$2 on $1 → $(grep -o '"compute":{[^}]*}' <<<"$out")"
}

# all_total WANT NODE... succeeds when every NODE ended with WANT.
all_total() {
  local want=$1 n st
  shift
  for n in "$@"; do
    st=$(st_of "$n")
    [ "$(field terminated <<<"$st")" = "true" ] && [ "$(field totalSolutions <<<"$st")" = "$want" ] || return 1
  done
}

# wait_total WANT waits until every live node ended with WANT solutions.
wait_total() {
  local want=$1 nodes
  mapfile -t nodes < <(live_nodes)
  wait_until "${#nodes[@]} live nodes terminated with $want" all_total "$want" "${nodes[@]}"
}

# members_all COUNT succeeds when every live node knows COUNT members and
# a leader.
members_all() {
  local n
  for n in $(live_nodes); do
    [ "$(members "$n")" = "$1" ] && [ -n "$(st_of "$n" | field leader)" ] || return 1
  done
}

# has_work NODE succeeds when NODE holds more than 2 boards.
has_work() { [ "$(st_of "$1" | field pending)" -gt 2 ] 2>/dev/null; }

# snapshot_now NODE starts a snapshot on NODE and waits until a keeper
# has it complete; prints its ID.
snapshot_now() {
  local out id
  out=$(api POST "$1" /snapshot)
  id=$(grep -o '"snapshot":[0-9]*' <<<"$out" | cut -d: -f2)
  [ -n "$id" ] || die "POST /snapshot on $1: ${out//$'\n'/ }"
  wait_until "snapshot $id complete on the keepers" has_log "msg=SNAPSHOT_COMPLETE .*snapshot=$id( |\$)" >&2
  echo "$id"
}

# neighbors_line NODE prints NODE's neighbors, comma separated.
neighbors_line() {
  st_of "$1" | grep -o '"neighbors":\[[^]]*\]' | cut -d: -f2- | tr -d '"[]' | sed 's/,/, /g'
}

# show_neighbors prints every live node's neighbors.
show_neighbors() {
  local n
  for n in $(live_nodes); do info "$n → $(neighbors_line "$n")"; done
}

# --- machines: this one (docker compose, scripts/run.sh) or the VMs (ssh) ---

REMOTE_DIR=${REMOTE_DIR:-chandy-lamport}
DEMO_VM=""
for _n in "${IDS[@]}"; do is_local_host "${_n%:*}" || DEMO_VM=1; done

# hosts prints the machines of IDS, each once, in the order of IDS.
hosts() { printf '%s\n' "${IDS[@]%:*}" | awk '!seen[$0]++'; }

# on_host HOST COMMAND runs COMMAND on HOST over ssh.
on_host() {
  local NODE_AT=${SSH_USER:+$SSH_USER@}$1
  shift
  remote "$@"
}

# rmq_on HOST ARGS... runs docker compose of the broker of HOST.
rmq_on() {
  local h=$1
  shift
  on_host "$h" "cd $REMOTE_DIR && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env $*"
}

# local_docker makes sure the Docker of this machine answers; on a Mac
# with Colima it starts Colima.
local_docker() {
  docker info >/dev/null 2>&1 && return 0
  if command -v colima >/dev/null; then
    info "Docker does not answer: colima start"
    colima start >/dev/null 2>&1 || die "colima start failed"
  fi
  docker info >/dev/null 2>&1 || die "Docker does not run on this machine (Colima or Docker Desktop)"
}

# brokers_ok COUNT succeeds when COUNT brokers run (in one cluster).
brokers_ok() {
  local h
  if [ -z "$DEMO_VM" ]; then
    [ "$(docker compose ps --format '{{.Health}}' 2>/dev/null | grep -c '^healthy$')" -ge "$1" ]
    return
  fi
  for h in $(hosts); do
    # the first broker that answers tells how many brokers run
    [ "$(rmq_on "$h" exec -T rabbit rabbitmq-diagnostics -q cluster_status --formatter json 2>/dev/null |
      grep -o '"running_nodes":\[[^]]*\]' | grep -o 'rabbit@' | wc -l)" -ge "$1" ] && return 0
  done
  return 1
}

# brokers_up starts every broker that is not running.
brokers_up() {
  local h
  if [ -z "$DEMO_VM" ]; then
    local_docker
    docker compose up -d rabbit1 rabbit2 rabbit3 >/dev/null 2>&1 || true
    return 0
  fi
  for h in $(hosts); do rmq_on "$h" up -d >/dev/null 2>&1 || true; done
}

# broker_stop / broker_start stop and start the first broker (rabbit1);
# DEMO_BROKER_STOP / DEMO_BROKER_START replace them.
broker_stop() {
  if [ -n "${DEMO_BROKER_STOP:-}" ]; then sh -c "$DEMO_BROKER_STOP"
  elif [ -n "$DEMO_VM" ]; then rmq_on "$(hosts | head -n 1)" stop rabbit
  else docker compose stop rabbit1; fi >/dev/null 2>&1
}
broker_start() {
  if [ -n "${DEMO_BROKER_START:-}" ]; then sh -c "$DEMO_BROKER_START"
  elif [ -n "$DEMO_VM" ]; then rmq_on "$(hosts | head -n 1)" up -d
  else docker compose start rabbit1; fi >/dev/null 2>&1
}

# rmqctl ARGS... runs rabbitmqctl on the first broker.
rmqctl() {
  if [ -n "$DEMO_VM" ]; then
    rmq_on "$(hosts | head -n 1)" exec -T rabbit rabbitmqctl "$@"
  else
    docker compose exec -T rabbit1 rabbitmqctl "$@"
  fi
}

# purge_queues empties the queues of the nodes. A fresh start must not
# read what an earlier run left there (e.g. NODE_DOWN of nodes that were
# not running yet).
purge_queues() {
  # Asked broker by broker (--local: the queues it leads): a list_queues
  # over the whole cluster can wait out its 60 s timeout.
  local script='n=0; for b in rabbit1 rabbit2 rabbit3; do for q in $(rabbitmqctl -q -n rabbit@$b list_queues --local --no-table-headers name 2>/dev/null | grep "^node\."); do rabbitmqctl -q -n rabbit@$b purge_queue "$q" && n=$((n+1)); done; done; echo $n'
  local n
  if [ -n "$DEMO_VM" ]; then
    n=$(rmq_on "$(hosts | head -n 1)" exec -T rabbit sh -c "$(printf '%q' "$script")" 2>/dev/null | tail -n 1)
  else
    n=$(docker compose exec -T rabbit1 sh -c "$script" 2>/dev/null | tail -n 1)
  fi
  info "${n:-0} node queues purged"
}

# stop_nodes ends every node and the collector: the processes of
# scripts/run.sh here, or every bin/node and bin/collector on the VMs.
stop_nodes() {
  local h
  if [ -s logs/pids ]; then
    kill $(cat logs/pids) 2>/dev/null || true
    rm -f logs/pids
  fi
  if [ -n "$DEMO_VM" ]; then
    for h in $(hosts); do on_host "$h" "pkill -f 'bin/(node|collector) ' || true" || true; done
  fi
  sleep 1
}

# start_system starts the collector and every node of DEMO_TOPOLOGY with
# NODE_FLAGS: here with scripts/run.sh, or each node on its VM over ssh
# and the collector on the VM of the last node.
start_system() {
  local n h env
  if [ -z "$DEMO_VM" ]; then
    scripts/run.sh -v "$DEMO_TOPOLOGY" | grep '^started' | sed 's/^/   /'
    return
  fi
    # { … & } puts only the program in the background: with "a && b &" the
  # whole list would be, and ssh would wait for it to end.
  env="cd $REMOTE_DIR && set -a && . ./.env && set +a && mkdir -p logs && export STEP_INTERVAL=$STEP_INTERVAL &&"
  for n in "${IDS[@]}"; do
    on_host "${n%:*}" "$env { nohup bin/node ${NODE_FLAGS:-} -id '$n' -topology '$DEMO_TOPOLOGY' >>logs/${n//:/_}.out 2>&1 </dev/null & }" ||
      die "cannot start $n over ssh (scripts/vm/up.sh sets the VMs up)"
    info "started $n on ${n%:*}"
  done
  h=${IDS[-1]%:*}
  on_host "$h" "$env { nohup bin/collector -v -topology '$DEMO_TOPOLOGY' >>logs/collector.out 2>&1 </dev/null & }"
  info "started the collector on $h"
}

# vm_of HOST prints the multipass name of the VM with address HOST.
vm_of() {
  local p
  for p in ${DEMO_VMS:-}; do [ "${p#*=}" = "$1" ] && echo "${p%%=*}"; done
  return 0
}

# reachable HOST and mounted HOST: quiet checks for wait_until (its timeout
# message still shows).
reachable() { on_host "$1" true 2>/dev/null; }
mounted() { on_host "$1" "mountpoint -q /mnt/chandy-logs" 2>/dev/null; }

# fix_mount VM HOST makes sure the shared log folder is mounted in VM.
# After a power off Multipass may list the mount while it is gone in the
# VM, and its sshfs process cannot be stopped: a clean restart of the VM
# mounts it again.
fix_mount() {
  local i
  # After a start Multipass mounts the folder by itself, sometimes only
  # after half a minute or more: wait for that first.
  for ((i = 0; i < 45; i++)); do
    mounted "$2" && return 0
    sleep 2
  done
  info "/mnt/chandy-logs not mounted in $1 after 90 s: mount again"
  multipass umount "$1:/mnt/chandy-logs" </dev/null >/dev/null 2>&1 || true
  multipass mount "$LOG_DIR" "$1:/mnt/chandy-logs" </dev/null >/dev/null 2>&1 || true
  for ((i = 0; i < 15; i++)); do
    mounted "$2" && return 0
    sleep 2
  done
  info "multipass restart $1 (its sshfs mount is stuck)"
  multipass restart "$1" </dev/null >/dev/null 2>&1 || true
  TIMEOUT=240 wait_until "/mnt/chandy-logs mounted in $1" mounted "$2" >/dev/null
}

# vms_up starts every VM of DEMO_VMS that is not running and waits for ssh.
vms_up() {
  local p
  [ -n "${DEMO_VMS:-}" ] && command -v multipass >/dev/null || return 0
  for p in $DEMO_VMS; do
    if ! multipass info "${p%%=*}" 2>/dev/null | grep -c '^State: *Running' >/dev/null; then
      info "multipass start ${p%%=*}"
      multipass start "${p%%=*}" >/dev/null
      wait_until "ssh to ${p%%=*}" reachable "${p#*=}" >/dev/null
    fi
    fix_mount "${p%%=*}" "${p#*=}"
  done
}

# restore makes the system whole again: unfreezes frozen nodes, sets
# every delay back to 0, revives killed nodes and starts missing ones
# with -join, then waits until it is healthy. On the VMs it also starts
# stopped VMs and brokers.
restore() {
  local n l h
  pkill -CONT -f 'bin/node' 2>/dev/null || true
  if [ -n "$DEMO_VM" ]; then
    vms_up
    brokers_up
    for h in $(hosts); do on_host "$h" "pkill -CONT -f 'bin/node ' || true" >/dev/null 2>&1 || true; done
  fi
  for n in "${IDS[@]}"; do
    alive "$n" && api POST "$n" "/setDelay?send=0s&recv=0s&jitter=0s" >/dev/null || true
  done
  l=$(leader)
  for n in "${IDS[@]}"; do
    [ "$n" = "$l" ] && continue
    if alive "$n" && killed "$n"; then
      api POST "$n" "/revive?via=$l" >/dev/null || true
    elif ! alive "$n"; then
      start_node "$n" "$l" >/dev/null
    fi
  done
  wait_until "the system healthy again" healthy >/dev/null
}
