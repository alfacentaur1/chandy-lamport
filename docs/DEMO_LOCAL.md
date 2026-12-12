# Presentation on one machine: commands per scenario

A cheat sheet for the short scenarios of `scripts/demo/` on the local
machine: five nodes `127.0.0.1:8081` … `8085` (`topologies/demo5.json`, a
ring with the chord 8081 – 8083), three RabbitMQ brokers in Docker, logs
in `logs/`. For every scenario: the script, the same thing by hand with
curl, and what to point at (log lines, the viewer).

All commands from the repository root.

## Before

```sh
export PATH=/opt/homebrew/bin:$PATH          # bash 4+ for the scripts
caffeinate -dims &                           # the Mac must not sleep
docker compose up -d                         # rabbit1..3 (wait for "healthy": docker compose ps)
docker compose --profile viewer up -d viewer # log viewer on https://localhost:8443/?load
scripts/demo/00_start.sh                     # 5 nodes with -v, 50 ms steps, the collector
```

Handy by hand:

```sh
st()  { curl -s "127.0.0.1:$1/status" | jq -c "${2:-.}"; }       # st 8081 '{leader,members}'
all() { local f=${1:-'{leader,n,solutions,totalSolutions,terminated}'}; for p in 8081 8082 8083 8084 8085; do printf '%s ' $p; st $p "$f"; done; }
ev()  { go run ./cmd/lclog -match "msg=($1)( |$)" logs/*.log | tail -n "${2:-20}"; }   # ev 'NODE_DOWN|ROLLBACK_START'
```

`all` shows every node in one line each; a stopped node prints nothing
after its port. `ev` prints the log lines of all nodes in Lamport order.

The viewer: `https://localhost:8443/?load` (Load logs from server again
after each scenario). The diagram over time, the topology panel on the
right at the time under the cursor, the events below.

Something went wrong: `scripts/demo/99_reset.sh` (revives, restarts,
delays 0, unfreezes); `scripts/demo/99_reset.sh --hard` starts anew.

## Scenarios

`scripts/demo.sh` lists them, `scripts/demo.sh 08` runs one,
`scripts/demo.sh all` runs all with a table at the end.

### 01 Status

```sh
scripts/demo.sh 01
st 8081 '{leader,members,neighbors,graph}'
st 8081 '{heartbeatInterval,failureTimeout,electionTimeout,clock}'
```

Leader = the smallest ID (8081), successor 8082. Graph: ring + chord.

### 02 Start on a node that is not the leader (flood)

```sh
scripts/demo.sh 02
curl -s -XPOST '127.0.0.1:8084/compute?n=6'     # or /startWork?n=6
ev 'COMPUTE_START' 10
all
```

The reply holds the computation ID `{clock, node, n}`: the Lamport time of
the start. `COMPUTE_START` goes along the edges to every node.

### 03 Asking for work

```sh
scripts/demo.sh 03
curl -s -XPOST '127.0.0.1:8081/compute?n=8'
ev 'TASK_SENT|TASK_RECV' 15
go run ./cmd/lclog -match 'type=WORK_REQUEST' logs/*.log | tail -n 5   # the requests (SEND/RECV lines of -v)
```

Only 8081 has boards at first; idle nodes send `WORK_REQUEST` to a
neighbor, it hands over half of its boards in a `TASK`. In the viewer
the blue TASK arrows (empty answers are under Work request, off).

### 04 Termination detection

```sh
scripts/demo.sh 04
curl -s -XPOST '127.0.0.1:8081/compute?n=6'
ev 'SNAPSHOT_START|SNAPSHOT_REPORT|TERMINATION_DETECTED' 10
all                                    # terminated true, totalSolutions 4
```

### 05 Snapshot and its invariant

```sh
scripts/demo.sh 05
curl -s -XPOST '127.0.0.1:8081/compute?n=8'
curl -s -XPOST 127.0.0.1:8082/snapshot          # any node can start one
curl -s 127.0.0.1:8081/snapshot/last | jq .report
```

`solutions + remaining = 92` (N=8) in every snapshot. Viewer: the red
cut line, green MARK arrows, the Snapshots tab.

### 06 Delay, boards in a channel

```sh
scripts/demo.sh 06
curl -s -XPOST '127.0.0.1:8081/setDelay?send=1000ms&recv=0s&jitter=0s'
curl -s -XPOST '127.0.0.1:8081/compute?n=7'
curl -s -XPOST 127.0.0.1:8084/snapshot          # right after 8081 sent a TASK
curl -s 127.0.0.1:8081/snapshot/last | jq .report   # inChannels > 0
curl -s -XPOST '127.0.0.1:8081/setDelay?send=0s&recv=0s&jitter=0s'
```

Viewer: a long arrow across the cut with a gold band, a gold diamond =
recorded in the channel (`RECORDED`).

### 07 Cycle of work

```sh
scripts/demo.sh 07        # less logs/demo-cycle.out for the whole output
```

On the triangle 8081 – 8082 – 8083 a board goes A → B → C → A. It does no
harm: a board is either held or in a channel, never both, so nothing is
counted twice.

### 08 Kill a node

```sh
scripts/demo.sh 08
curl -s -XPOST '127.0.0.1:8081/compute?n=8'
curl -s -XPOST 127.0.0.1:8081/snapshot
curl -s -XPOST 127.0.0.1:8084/kill
ev 'KILLED|NODE_DOWN|ROLLBACK_START|ROLLBACK_APPLIED' 15   # after ~6 s
all                                                          # 92 on the others
```

The process keeps running but does nothing (no heartbeats, no consuming).
After the failure timeout (6 s) the leader declares it dead, the graph is
repaired and everyone rolls back to the last snapshot.

### 09 Revive

```sh
scripts/demo.sh 09
curl -s -XPOST '127.0.0.1:8084/revive?via=127.0.0.1:8081'
ev 'REVIVED|QUEUE_PURGED|JOIN_SENT|NODE_JOINED|JOINED' 10
st 8081 .members
```

New incarnation, its old queue purged, joins again through the leader.

### 10 Leave

```sh
scripts/demo.sh 10
curl -s -XPOST '127.0.0.1:8081/compute?n=8'
curl -s -XPOST 127.0.0.1:8085/leave
ev 'LEAVE_START|WORK_HANDED_OVER|NODE_LEFT|LEFT' 10
```

The boards go to a neighbor, no rollback, the process ends; still 92.

### 11 Join

```sh
scripts/demo.sh 11
curl -s -XPOST 127.0.0.1:8085/leave              # free the ID first
set -a; . ./.env; set +a
bin/node -v -id 127.0.0.1:8085 -join 127.0.0.1:8081 >>logs/127.0.0.1_8085.out 2>&1 &
ev 'JOIN_SENT|NODE_JOINED|EDGE_ADDED|JOINED' 10
st 8085 .neighbors
```

The leader picks the neighbors: the node it joined through and the node
with the fewest neighbors.

### 12 Kill the leader

```sh
scripts/demo.sh 12
curl -s -XPOST '127.0.0.1:8083/compute?n=8'
curl -s -XPOST 127.0.0.1:8083/snapshot
curl -s -XPOST 127.0.0.1:8081/kill
ev 'LEADER_DOWN|ELECTION_START|LEADER_ELECTED|ROLLBACK_START' 15
st 8082 '{leader,lastSnapshotId}'
curl -s -XPOST '127.0.0.1:8081/revive?via=127.0.0.1:8082'
```

Bully election, 8082 (the successor) already holds the snapshot and
leads the rollback.

### 13a / 13b Topology 5 → 1 → 5

```sh
scripts/demo.sh 13a       # 8085 leave, 8084 kill, 8083 leave, 8082 kill
scripts/demo.sh 13b       # back: revive the killed ones, -join for those that left
```

After every step the neighbors of every node and a computation N=5 → 10.
Viewer: hover over the diagram step by step, the topology panel changes.

### 14 Concurrent start

```sh
scripts/demo.sh 14
curl -s -XPOST '127.0.0.1:8082/setDelay?send=1000ms'
curl -s -XPOST '127.0.0.1:8084/setDelay?send=1000ms'
curl -s -XPOST '127.0.0.1:8082/compute?n=6' & curl -s -XPOST '127.0.0.1:8084/compute?n=6' & wait
curl -s -XPOST '127.0.0.1:8082/setDelay?send=0s'; curl -s -XPOST '127.0.0.1:8084/setDelay?send=0s'
all '.compute'
```

Both starts are accepted; everyone keeps the one with the larger
`(clock, node)`, the other is never counted.

### 15 Freeze and fencing (like a hung VM)

```sh
scripts/demo.sh 15
curl -s -XPOST '127.0.0.1:8081/compute?n=8'
curl -s -XPOST 127.0.0.1:8082/snapshot
kill -STOP "$(pgrep -f -- '-id 127.0.0.1:8085')"
ev 'NODE_DOWN|ROLLBACK_APPLIED' 5                 # after ~6 s
kill -CONT "$(pgrep -f -- '-id 127.0.0.1:8085')"
ev 'FENCED_SENT|FENCED|QUEUE_PURGED|JOINED' 10
```

Unlike kill, the node does not know it was declared dead; when it goes
on it gets `FENCED`, drops its old state and joins again.

### 16 Broker failure

```sh
scripts/demo.sh 16
curl -s -XPOST '127.0.0.1:8083/compute?n=8'
docker compose stop rabbit1
ev 'RABBITMQ_DISCONNECTED|RABBITMQ_CONNECTED|TRANSPORT_DOWN|TRANSPORT_UP' 15
all                                               # 92, nobody declared dead
docker compose start rabbit1
```

Quorum queues live on in the two other brokers, the nodes reconnect to
the next URL of `AMQP_URL`.

### 17 Lamport order, the viewer

```sh
scripts/demo.sh 17
go run ./cmd/lclog -check logs/*.log              # 0 violations
go run ./cmd/lclog logs/*.log | less              # all logs merged by lc
open 'https://localhost:8443/?load'
```

## After

```sh
scripts/demo/99_reset.sh       # 5 healthy nodes again
pkill -f bin/node              # stop the nodes (the cluster stays)
docker compose stop            # stop the brokers too
```
