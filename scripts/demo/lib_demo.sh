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
#                  chord 8081-8083; on the VMs deploy/topology-3vm.json)
#   STEP_INTERVAL  step of the nodes started by the demo, default 50ms
#   NODE_FLAGS     flags of nodes started again, default -v
#   DEMO_TIMEOUT   seconds per wait, default 90
#   LOG_DIR        as in lib.sh; NO_COLOR=1 turns the colours off
# shellcheck shell=bash

. "$(dirname "${BASH_SOURCE[0]}")/../lib.sh"

read -r -a IDS <<<"${DEMO_IDS:-127.0.0.1:8081 127.0.0.1:8082 127.0.0.1:8083 127.0.0.1:8084 127.0.0.1:8085}"
DEMO_TOPOLOGY=${DEMO_TOPOLOGY:-topologies/demo5.json}
export STEP_INTERVAL=${STEP_INTERVAL:-50ms}
export NODE_FLAGS=${NODE_FLAGS--v}
TIMEOUT=${DEMO_TIMEOUT:-90} # per wait; lib.sh has set its own 600 already
DEMO_STATE=${LOG_DIR}/demo-state # what 13a removed, for 13b

if [ -z "${AMQP_URL:-}" ] && [ -f .env ]; then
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

demo_end() {
  local rc=$? dt=$((SECONDS - DEMO_T0))
  trap - EXIT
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

# restore makes the system whole again: unfreezes frozen local nodes,
# sets every delay back to 0, revives killed nodes and starts missing
# ones with -join, then waits until it is healthy.
restore() {
  local n l
  pkill -CONT -f 'bin/node' 2>/dev/null || true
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
