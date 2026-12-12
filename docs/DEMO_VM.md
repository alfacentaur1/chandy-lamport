# Presentation on three VMs: commands per scenario

The same scenarios as `docs/DEMO_LOCAL.md`, on three Multipass VMs on the
Mac (layout: `deploy/TOPOLOGY.md`). One script sets everything up; the
scenarios then run from the Mac over REST and ssh, the logs of all VMs
land in `~/chandy-logs` on the Mac.

| VM | broker | nodes |
|---|---|---|
| vm1 | rabbit1 (seed) | 8081 (leader) |
| vm2 | rabbit2 | 8082 (successor), 8084 |
| vm3 | rabbit3 | 8083, 8085, collector |

## Once: install

```sh
brew install bash jq
brew install --cask multipass        # asks for the Mac password
```

## Before (every time)

```sh
caffeinate -dims &                   # the Mac must not sleep
scripts/vm/up.sh                     # VMs, Docker, log folder, binaries, .env, brokers, nodes
. .vm/demo.env                       # in every shell for the scenarios
```

`up.sh` can run any number of times; the first run creates the VMs (a
few minutes), later runs only start what is not running and take about a
minute. At the end it runs `scripts/demo/00_start.sh`: 5 nodes with
`-v`, 50 ms steps, the collector, all healthy.

On the VMs the nodes run with `FAILURE_TIMEOUT=10s` and
`ELECTION_TIMEOUT=6s` (locally 6 s and 3 s): a VM that dies takes its
broker with it, and the quorum queues it led need a few seconds for new
leaders (`deploy/rabbitmq/advanced.config`); no node may be declared dead
meanwhile.

`.vm/demo.env` sets `DEMO_IDS` (the VMs' addresses), `LOG_DIR`, the ssh
key, and `N1` … `N5` = the node IDs of ports 8081 … 8085, so a command
by hand is `curl -s "$N4/status"`.

Handy by hand (after `. .vm/demo.env`):

```sh
st()  { curl -s "$1/status" | jq -c "${2:-.}"; }                 # st $N1 '{leader,members}'
all() { local f=${1:-'{leader,n,solutions,totalSolutions,terminated}'}; for n in $N1 $N2 $N3 $N4 $N5; do printf '%s ' $n; st $n "$f"; done; }
ev()  { go run ./cmd/lclog -match "msg=($1)( |$)" "$LOG_DIR"/*.log | tail -n "${2:-20}"; }
# .vm/vm vm2 docker ps      a command on a VM over ssh (.vm/vm vm2 alone: a shell)
```

Viewer: `https://localhost:8443/?load` (`up.sh` points it at
`~/chandy-logs`). Management UI of a broker: `http://<vm1 address>:15672`.

Something went wrong: `scripts/demo/99_reset.sh` (starts stopped VMs and
brokers, unfreezes, revives, restarts missing nodes);
`scripts/demo/99_reset.sh --hard` starts all nodes anew.

## Scenarios

`scripts/demo.sh` lists them, `scripts/demo.sh 08` runs one. The scripts
are the same as locally; with `.vm/demo.env` they talk to the VMs.

| No. | Script | By hand |
|---|---|---|
| 01 status | `scripts/demo.sh 01` | `st $N1 '{leader,members,neighbors}'` |
| 02 flood | `scripts/demo.sh 02` | `curl -s -XPOST "$N4/compute?n=6"`; `ev COMPUTE_START` |
| 03 work request | `scripts/demo.sh 03` | `curl -s -XPOST "$N1/compute?n=8"`; `ev 'TASK_SENT\|TASK_RECV'` |
| 04 termination | `scripts/demo.sh 04` | `curl -s -XPOST "$N1/compute?n=6"`; `ev 'SNAPSHOT_REPORT\|TERMINATION_DETECTED'`; `all` |
| 05 snapshot | `scripts/demo.sh 05` | `curl -s -XPOST "$N1/compute?n=8"`; `curl -s -XPOST "$N2/snapshot"`; `curl -s "$N1/snapshot/last" \| jq .report` |
| 06 delay | `scripts/demo.sh 06` | `curl -s -XPOST "$N1/setDelay?send=1000ms&recv=0s&jitter=0s"`, compute, snapshot, `…send=0s` |
| 07 cycle | `scripts/demo.sh 07` | (the script; triangle 8081 – 8082 – 8083, one node per VM) |
| 08 kill | `scripts/demo.sh 08` | compute, snapshot, `curl -s -XPOST "$N4/kill"`; `ev 'NODE_DOWN\|ROLLBACK_START'` |
| 09 revive | `scripts/demo.sh 09` | `curl -s -XPOST "$N4/revive?via=$N1"` |
| 10 leave | `scripts/demo.sh 10` | `curl -s -XPOST "$N5/leave"` during a computation |
| 11 join | `scripts/demo.sh 11` | after a leave: see "start a node by hand" below |
| 12 kill leader | `scripts/demo.sh 12` | `curl -s -XPOST "$N1/kill"`; `st $N2 .leader`; `curl -s -XPOST "$N1/revive?via=$N2"` |
| 13a / 13b | `scripts/demo.sh 13a`, `13b` | 5 → 1 → 5 |
| 14 concurrent | `scripts/demo.sh 14` | two `/compute` at once (with 1000 ms send delay on both) |
| 15 freeze | `scripts/demo.sh 15` | `.vm/vm vm3 pkill -STOP -f 'bin/node .*:8085'`, ~10 s, `.vm/vm vm3 pkill -CONT -f 'bin/node .*:8085'` |
| 16 broker | `scripts/demo.sh 16` | `.vm/vm vm1 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env stop rabbit'` (and `up -d`) |
| 17 lclog | `scripts/demo.sh 17` | `go run ./cmd/lclog -check "$LOG_DIR"/*.log` |
| **18 VM down** | `scripts/demo.sh 18` | below |

### 18 A whole VM goes down and comes back

The VM of the leader (vm1: the leader 8081, the seed broker rabbit1, one
of the two keepers of the snapshot) is powered off without warning.

```sh
scripts/demo.sh 18
```

By hand:

```sh
curl -s -XPOST "$N3/compute?n=8"
curl -s -XPOST "$N2/snapshot"
multipass stop --force vm1                     # power off
ev 'LEADER_DOWN|NODE_DOWN|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|RABBITMQ_CONNECTED'
all                                            # N1 empty (down); 92 on the four others, leader N2
```

What happens: after the failure timeout (10 s on the VMs) the others
see no heartbeat, the election makes 8082 (vm2) the leader, it holds the last
snapshot (it was the successor) and rolls everyone back to it; the work
of 8081 is split among the four. Two brokers of three are a majority, the
quorum queues go on; nodes that were connected to rabbit1 move to another
broker.

Back:

```sh
multipass start vm1                            # rabbit1 starts with Docker (restart: unless-stopped) and rejoins
.vm/vm vm1 'cd chandy-lamport && set -a && . ./.env && set +a && { nohup bin/node -v -id '"$N1"' -join '"$N2"' >>logs/8081.out 2>&1 </dev/null & }'
st $N2 .members                                 # 5 again, the leader stays 8082
```

`/revive` is **not** the way back here: it is for a node stopped by
`/kill`, whose process still runs. After a power-off the process is gone,
so the node is started again with `-join` (not `-topology`): its old
queue is purged and it joins at the end of the succession order.

### Start a node by hand (join, a VM back)

```sh
.vm/vm vm3 'cd chandy-lamport && set -a && . ./.env && set +a && { nohup bin/node -v -id '"$N5"' -join '"$N1"' >>logs/8085.out 2>&1 </dev/null & }'
```

## After

```sh
scripts/demo/99_reset.sh          # healthy again
scripts/vm/down.sh                # nodes stopped, VMs stopped (up.sh starts them again)
scripts/vm/down.sh --delete       # VMs deleted for good
```
