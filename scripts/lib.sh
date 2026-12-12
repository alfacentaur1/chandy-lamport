# Helpers for the demo scripts (kill_revive.sh, delay_demo.sh,
# topology_demo.sh, scenario.sh). Source it, do not run it.
#
# The nodes are controlled through their REST APIs (curl). Log lines are
# read from $LOG_DIR/<id>.log (LOG_DIR from the environment or .env,
# default logs/ in the repository root). With every node writing its
# own file into a folder shared by all machines (e.g. a UTM shared
# directory, docs/DEPLOY.md), the log checks see the nodes of every
# machine. Needs bash 4+ (macOS: brew install bash) and curl; no jq.

if [ "${BASH_VERSINFO[0]:-0}" -lt 4 ]; then
  echo "ERROR: these scripts need bash 4 or newer, this is $BASH_VERSION." >&2
  echo "macOS: brew install bash, then put /opt/homebrew/bin first in PATH" >&2
  echo "       or run e.g. /opt/homebrew/bin/bash $0" >&2
  exit 1
fi

cd "$(dirname "${BASH_SOURCE[0]}")/.."

# LOG_DIR: exported, else from .env, else logs. Exported, so nodes started
# by the scripts (topology_demo.sh) write there too.
if [ -z "${LOG_DIR:-}" ] && [ -f .env ]; then
  LOG_DIR=$(grep -E '^LOG_DIR=' .env | tail -n 1 | cut -d= -f2- | tr -d '"'"'" || true)
fi
LOG_DIR=${LOG_DIR:-logs}
LOG_DIR=${LOG_DIR/#\~/$HOME}
export LOG_DIR

TIMEOUT=${TIMEOUT:-600}   # seconds to wait for one event

# step prints a numbered step heading.
STEP=0
step() {
  STEP=$((STEP + 1))
  printf '\n==> %d. %s\n' "$STEP" "$*"
}

# info prints an indented line.
info() { printf '    %s\n' "$*"; }

# die prints an error and stops the script.
die() {
  printf '\nERROR: %s\n' "$*" >&2
  exit 1
}

# need_nodes MIN ARGS... checks that at least MIN node IDs were given.
need_nodes() {
  local min=$1
  shift
  if [ $# -lt "$min" ]; then
    die "usage: $0 <node> <node> ... (at least $min node IDs, e.g. 127.0.0.1:8081)"
  fi
}

# --- REST ---------------------------------------------------------------

# api METHOD NODE PATH prints the response body and the HTTP status on
# the last line.
# A node on a machine that is down does not answer at all: the timeouts
# keep the scripts going (CURL_TIMEOUT seconds per request, default 20).
api() {
  curl -s --connect-timeout 3 --max-time "${CURL_TIMEOUT:-20}" -X "$1" -w '\n%{http_code}' "http://$2$3" || printf '\n000'
}

# call METHOD NODE PATH shows the request and its answer, and returns
# non-zero for an HTTP error.
call() {
  local out code
  out=$(api "$@")
  code=${out##*$'\n'}
  info "$1 http://$2$3 -> $code ${out%$'\n'*}"
  [ "$code" -ge 200 ] && [ "$code" -lt 300 ]
}

# get NODE PATH prints the body of GET PATH (empty if the node does not answer).
get() { curl -s --connect-timeout 3 --max-time 5 "http://$1$2" || true; }

# field NAME prints the first value of "NAME": from the JSON on stdin.
field() { grep -o "\"$1\":[^,}]*" | head -n 1 | cut -d: -f2- | tr -d '"'; }

# leader_of NODE prints the leader NODE knows (empty during an election
# or when NODE does not answer).
leader_of() { get "$1" /status | field leader; }

# compute NODE N starts the computation for board size N on NODE. Any
# node accepts POST /compute (the leader is not needed); the computation
# spreads to the others by itself.
compute() {
  call POST "$1" "/compute?n=$2"
}

# members NODE prints the number of members NODE knows.
members() {
  get "$1" /status | grep -o '"members":\[[^]]*\]' | grep -o '"[^"]*"' | grep -vc '"members"'
}

# expected N prints the number of solutions of n-queens for board size N.
expected() {
  case $1 in
    1) echo 1 ;; 2 | 3) echo 0 ;; 4) echo 2 ;; 5) echo 10 ;; 6) echo 4 ;;
    7) echo 40 ;; 8) echo 92 ;; 9) echo 352 ;; 10) echo 724 ;;
    *) die "no known total for N=$1" ;;
  esac
}

# status_all NODES... prints a one-line summary of every node.
status_all() {
  local node st
  for node in "$@"; do
    st=$(get "$node" /status)
    if [ -z "$st" ]; then
      info "$node: no answer (process stopped)"
      continue
    fi
    info "$node: leader=$(field leader <<<"$st") members=$(members "$node") epoch=$(field epoch <<<"$st")" \
      "pending=$(field pending <<<"$st") solutions=$(field solutions <<<"$st")" \
      "terminated=$(field terminated <<<"$st") total=$(field totalSolutions <<<"$st") killed=$(field killed <<<"$st")"
  done
}

# --- waiting --------------------------------------------------------------

# wait_until DESCRIPTION COMMAND... runs COMMAND every second until it
# succeeds, or stops the script after TIMEOUT seconds.
wait_until() {
  local what=$1 start=$SECONDS
  shift
  printf '    waiting for %s ' "$what"
  until "$@"; do
    if [ $((SECONDS - start)) -ge "$TIMEOUT" ]; then
      echo
      die "timeout after ${TIMEOUT}s waiting for $what"
    fi
    printf '.'
    sleep 1
  done
  printf ' ok (%ds)\n' $((SECONDS - start))
}

# --- logs -----------------------------------------------------------------

# Lines already in the logs when mark_logs ran are not shown or waited for.
# Files that appear later (a node started meanwhile, on any machine) are
# read from their start.
declare -A LOG_START
mark_logs() {
  local f
  LOG_START=()
  if ! [ -d "$LOG_DIR" ]; then
    info "log directory $LOG_DIR does not exist yet (LOG_DIR)"
  fi
  for f in "$LOG_DIR"/*.log; do
    [ -f "$f" ] || continue # no log yet: the glob stays unexpanded
    LOG_START[$f]=$(wc -l <"$f")
  done
}

# new_logs REGEX prints the log lines written since mark_logs that match
# REGEX, without the time stamp.
new_logs() {
  local f
  for f in "$LOG_DIR"/*.log; do
    [ -f "$f" ] || continue
    tail -n +$((${LOG_START[$f]:-0} + 1)) "$f" | grep -E -- "$1" | sed 's/^time=[^ ]* level=[A-Z]* //' || true
  done
}

# has_log REGEX succeeds if a new log line matches REGEX.
has_log() { [ -n "$(new_logs "$1")" ]; }

# wait_log DESCRIPTION REGEX waits for a new log line matching REGEX and prints the matches.
wait_log() {
  wait_until "$1" has_log "$2"
  new_logs "$2" | sed 's/^/      /'
}

# show_logs REGEX prints the new log lines matching REGEX.
show_logs() { new_logs "$1" | sed 's/^/      /'; }

# log_count REGEX prints how many new log lines match REGEX.
log_count() { new_logs "$1" | wc -l; }

# --- processes (freeze_demo.sh) -------------------------------------------

# node_pid ID finds the process of node ID: on this machine, else over
# ssh on the host of the ID (user: SSH_USER, or the whole target in
# FREEZE_SSH, e.g. ubuntu@192.168.64.3). Sets NODE_PID, and NODE_AT to ""
# (this machine) or the ssh target. Stops with instructions if it cannot.
node_pid() {
  local id=$1 host=${1%:*}
  NODE_AT=""
  NODE_PID=$(pgrep -f -- "-id $id( |\$)" | head -n 1 || true)
  [ -n "$NODE_PID" ] && return 0

  NODE_AT=${FREEZE_SSH:-${SSH_USER:+$SSH_USER@}$host}
  # The remote shell's own command line has "( |$)" after the ID, so it
  # does not match itself.
  if ! NODE_PID=$(remote "pgrep -f -- '-id $id( |\$)' | head -n 1"); then
    die "$id does not run on this machine and ssh $NODE_AT failed.
Either run this script on the machine of $id, or set up ssh without a password:
  ssh-copy-id <user>@$host        # once
  SSH_USER=<user> $0 ...          # or FREEZE_SSH=<user>@$host
Test first: ssh <user>@$host true"
  fi
  [ -n "$NODE_PID" ] || die "no process of $id on this machine nor on $NODE_AT (is it running?)"
}

# remote CMD runs CMD on NODE_AT over ssh, without asking for a password.
remote() { ${SSH:-ssh} -o BatchMode=yes -o ConnectTimeout=5 "$NODE_AT" "$@"; }

# is_local_host HOST succeeds if HOST is a loopback address or an address
# of this machine.
is_local_host() {
  case $1 in
    127.* | localhost | ::1) return 0 ;;
  esac
  { ifconfig 2>/dev/null || ip -4 addr 2>/dev/null; } | grep -qE "inet (addr:)?$(re "$1")( |/)"
}

# start_node ID VIA starts node ID with -join VIA on the machine of its
# ID: here (bin/node, AMQP_URL and LOG_DIR from the environment), or over
# ssh on the host of the ID (SSH_USER; in REMOTE_DIR there, default
# chandy-lamport in the home directory, with bin/node and .env as in
# docs/DEPLOY.md). NODE_FLAGS adds flags, e.g. NODE_FLAGS=-v so that the
# node logs every message like the others started with run.sh -v (needed
# for cmd/lclog -check). Stops with instructions if ssh does not work.
start_node() {
  local id=$1 via=$2 host=${1%:*} name=${1//:/_} exe
  if is_local_host "$host"; then
    exe=bin/node$(go env GOEXE 2>/dev/null || true)
    [ -x "$exe" ] || die "$exe not found, run scripts/run.sh once to build it"
    [ -n "${AMQP_URL:-}" ] || die "AMQP_URL is not set (export it or put it in .env)"
    mkdir -p logs
    # shellcheck disable=SC2086 # NODE_FLAGS is a list of flags
    "$exe" ${NODE_FLAGS:-} -id "$id" -join "$via" >>"logs/$name.out" 2>>"logs/$name.err" &
    echo $! >>logs/pids
    info "started $id here (pid $!), joining through $via"
    return
  fi
  NODE_AT=${SSH_USER:+$SSH_USER@}$host
  local dir=${REMOTE_DIR:-chandy-lamport}
  # nohup and no open descriptors: ssh returns while the node runs on.
  if ! remote "cd $dir && set -a && . ./.env && set +a && mkdir -p logs &&
      { ${STEP_INTERVAL:+STEP_INTERVAL=$STEP_INTERVAL} nohup bin/node ${NODE_FLAGS:-} -id '$id' -join '$via' >>logs/$name.out 2>&1 </dev/null & echo \$!; }"; then
    die "cannot start $id on $NODE_AT over ssh.
Either run this script on the machine of $id, or set up ssh without a password:
  ssh-copy-id <user>@$host        # once
  SSH_USER=<user> $0 ...
On $host, ~/$dir (REMOTE_DIR) must hold bin/node and .env (docs/DEPLOY.md).
Test first: ssh <user>@$host true"
  fi
  info "started $id on $NODE_AT, joining through $via"
}

# signal_node SIG sends SIG (STOP, CONT) to the process found by node_pid.
signal_node() {
  if [ -z "$NODE_AT" ]; then
    kill "-$1" "$NODE_PID"
  else
    remote "kill -$1 $NODE_PID"
  fi
}

# --- work distribution (cycle_demo.sh) -------------------------------------

# by_lc sorts log lines (from new_logs) by their Lamport time lc.
by_lc() { sed -E 's/^(.* lc=([0-9]+).*)$/\2 \1/' | sort -n -k1,1 -s | cut -d' ' -f2-; }

# find_cycle A B C reads TASK_SENT and TASK_RECV log lines (sorted by lc)
# and prints a cycle of work around the three nodes: a TASK X→Y, then,
# after Y received it, a TASK Y→Z, then, after Z received that, a TASK
# Z→X, in either direction, with the Lamport times of each send and
# receipt. The n-th TASK_SENT on a link is the n-th TASK_RECV on it
# (FIFO, both are logged only for TASKs with boards). Comparing times on
# the same node only, each step happened after the one before
# (happened-before). Fails if there is no such cycle.
find_cycle() {
  awk -v A="$1" -v B="$2" -v C="$3" '
  {
    msg = ""; node = ""; lc = ""; peer = ""; cnt = ""
    for (i = 1; i <= NF; i++) {
      eq = index($i, "="); if (eq == 0) continue
      k = substr($i, 1, eq - 1); v = substr($i, eq + 1)
      if (k == "msg") msg = v
      else if (k == "node" && node == "") node = v
      else if (k == "lc") lc = v + 0
      else if (k == "to" || k == "from") peer = v
      else if (k == "count") cnt = v
    }
    if (msg == "TASK_SENT") { key = node ">" peer; ns[key]++; S[key, ns[key]] = lc; SC[key, ns[key]] = cnt }
    if (msg == "TASK_RECV") { key = peer ">" node; nr[key]++; R[key, nr[key]] = lc }
  }
  function first_after(key, t,    j) {    # first TASK on key sent after t and received
    for (j = 1; j <= ns[key] && j <= nr[key]; j++) if (S[key, j] > t) return j
    return 0
  }
  function hop(x, y, key, j) {
    printf "    %s --TASK(%s boards)--> %s   sent at lc %d, received at lc %d\n", x, SC[key, j], y, S[key, j], R[key, j]
  }
  END {
    split(A " " B " " C " " A " " C " " B, o, " ")
    for (s = 0; s < 6; s++) {
      x = o[1 + s % 3 + (s >= 3 ? 3 : 0)]; y = o[1 + (s + 1) % 3 + (s >= 3 ? 3 : 0)]; z = o[1 + (s + 2) % 3 + (s >= 3 ? 3 : 0)]
      k1 = x ">" y; k2 = y ">" z; k3 = z ">" x
      for (i = 1; i <= ns[k1] && i <= nr[k1]; i++) {
        j = first_after(k2, R[k1, i]); if (!j) continue
        l = first_after(k3, R[k2, j]); if (!l) continue
        hop(x, y, k1, i); hop(y, z, k2, j); hop(z, x, k3, l)
        exit 0
      }
    }
    exit 1
  }'
}

# re ID prints ID escaped for grep -E (IDs contain dots).
re() { printf '%s' "$1" | sed 's/[.[\*^$()+?{}|]/\\&/g'; }
