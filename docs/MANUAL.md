# Manual testing

Copy-paste commands for driving the running system by hand. Full API:
`docs/openapi.yaml`.

## Setup

VMs (`scripts/vm/up.sh`):

```sh
. .vm/demo.env     # N1..N5 = nodes 8081..8085, LOG_DIR = ~/chandy-logs
```

| | N1 | N2 | N3 | N4 | N5 |
|---|---|---|---|---|---|
| VM | vm1 | vm2 | vm3 | vm2 | vm3 |

Local (`scripts/demo/00_start.sh`):

```sh
export N1=127.0.0.1:8081 N2=127.0.0.1:8082 N3=127.0.0.1:8083 N4=127.0.0.1:8084 N5=127.0.0.1:8085 LOG_DIR=logs
```

## Watch

State of every node, once a second:

```sh
while true; do clear; date +%T; for n in $N1 $N2 $N3 $N4 $N5; do curl -s --max-time 2 $n/status | jq -c '{id, leader, members: (.members|length), killed, N: .n, pending, solutions, terminated, totalSolutions, epoch, snap: .lastCompleteSnapshotId}' || echo "$n down"; done; sleep 1; done
```

Key events of all nodes in Lamport order:

```sh
go run ./cmd/lclog -match 'msg=(COMPUTE_START|SNAPSHOT_START|SNAPSHOT_COMPLETE|RECORDED|KILLED|REVIVED|NODE_DOWN|LEADER_DOWN|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|LEAVE_START|WORK_HANDED_OVER|NODE_LEFT|NODE_JOINED|JOINED|FENCED|TERMINATION_DETECTED)( |$)' $LOG_DIR/*.log | tail -25
```

Viewer: `https://localhost:8443/?load`, then *Load logs from server*.

## API

| Call | Effect |
|---|---|
| `curl -s $N1/status \| jq` | node state |
| `curl -s -XPOST "$N3/compute?n=8"` | start N-queens on any node; spreads to all (alias `/startWork`) |
| `curl -s -XPOST $N2/snapshot` | start a Chandy-Lamport snapshot |
| `curl -s $N1/snapshot/last \| jq` | last complete snapshot (ask the leader) |
| `curl -s -XPOST "$N1/setDelay?send=1000ms&recv=0s&jitter=0s"` | message delays of a node |
| `curl -s -XPOST $N4/kill` | cut the node's messaging; its API keeps running |
| `curl -s -XPOST "$N4/revive?via=$N1"` | restore a killed node; it rejoins through `via` |
| `curl -s -XPOST $N5/leave` | leave gracefully; the process exits |
| `curl -s -XPOST "$N5/join?via=$N1"` | add a running lone node to the system |

Errors are `{"error":{"code","message"}}`, e.g. `COMPUTE_RUNNING`
(wait for `terminated`), `NOT_KILLED` (revive on a live node),
`NO_SNAPSHOT`/`NOT_KEEPER` (ask the leader).

Failure detection: 10 s on the VMs, 6 s locally. Wait that long after a
kill.

## Snapshot

Consistent cut and its invariant:

```sh
curl -s -XPOST "$N1/compute?n=8"; sleep 3
curl -s -XPOST $N2/snapshot; sleep 2
curl -s $N1/snapshot/last | jq '{snapshot, epoch, report}'
```

`report.total` (solutions + solutions reachable from the remaining boards)
is always 92; `inChannels` counts boards caught in transit.

Channel state, with a delayed sender:

```sh
curl -s -XPOST "$N1/setDelay?send=1000ms&recv=0s&jitter=0s"
curl -s -XPOST "$N1/compute?n=8"; sleep 4
curl -s -XPOST $N4/snapshot; sleep 3
curl -s $N1/snapshot/last | jq .report          # inChannels > 0; else snapshot again
curl -s -XPOST "$N1/setDelay?send=0s&recv=0s&jitter=0s"
```

## Kill and revive

```sh
curl -s -XPOST "$N1/compute?n=8"
curl -s -XPOST $N2/snapshot
curl -s -XPOST $N4/kill
# ~10 s: NODE_DOWN, graph repair, ROLLBACK_APPLIED on every node; still 92
curl -s -XPOST "$N4/revive?via=$N1"
# REVIVED, QUEUE_PURGED, NODE_JOINED, JOINED
```

Killing the leader (`$N1`): election, 8082 (the successor, holding a copy
of the snapshot) leads the rollback. Revive it with `via=$N2`.

## Leave and rejoin

```sh
curl -s -XPOST $N5/leave
# LEAVE_START, WORK_HANDED_OVER, NODE_LEFT; no rollback; the process exits
```

The process is gone, so revive does not apply. Start it alone, then join
over REST (VM of the node from the table above):

```sh
.vm/vm vm3 "cd chandy-lamport && set -a && . ./.env && set +a && { nohup bin/node -v -id $N5 >>logs/8085.out 2>&1 </dev/null & }"
sleep 2; curl -s -XPOST "$N5/join?via=$N1"
```

Local: `set -a; . ./.env; set +a; bin/node -v -id $N5 >>logs/127.0.0.1_8085.out 2>&1 &`

## 5 → 1 → 5

After each step wait until all live nodes agree on the leader and member
count, then check:

```sh
curl -s -XPOST "$N1/compute?n=5"; echo; sleep 8; for n in $N1 $N2 $N3 $N4 $N5; do curl -s --max-time 2 $n/status | jq -c '{id, killed, leader, members: (.members|length), neighbors, terminated, totalSolutions}' || echo "$n down"; done
```

Every live, non-killed node: `terminated: true`, `totalSolutions: 10`.

| Step | Command |
|---|---|
| 5 → 4 | `curl -s -XPOST $N5/leave` |
| 4 → 3 | `curl -s -XPOST $N4/kill` |
| 3 → 2 | `curl -s -XPOST $N3/leave` |
| 2 → 1 | `curl -s -XPOST $N2/kill` |
| 1 → 2 | `curl -s -XPOST "$N2/revive?via=$N1"` |
| 2 → 3 | start 8083 alone on vm3, then `curl -s -XPOST "$N3/join?via=$N1"` |
| 3 → 4 | `curl -s -XPOST "$N4/revive?via=$N1"` |
| 4 → 5 | start 8085 alone on vm3, then `curl -s -XPOST "$N5/join?via=$N1"` |

Automated: `scripts/demo.sh 13a`, `13b`.

## Reset

```sh
scripts/demo/99_reset.sh          # undo delays, unfreeze, revive, restart missing nodes
scripts/demo/99_reset.sh --hard   # restart everything
```
