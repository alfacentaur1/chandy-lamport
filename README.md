# Chandy-Lamport global snapshot in a distributed computation

A distributed N-queens computation in Go on a general undirected graph of
nodes. The nodes exchange messages through a RabbitMQ cluster. A
Chandy-Lamport snapshot detects the end of the computation and is the
state the system rolls back to after a node fails. The topology can be
changed at run time over REST (join, leave, kill, revive), messages can
be delayed, and every log line carries a Lamport timestamp.

The short report for the submission: [`REPORT.md`](REPORT.md).

Repository: https://gitlab.fel.cvut.cz/B261_B2M32DSVA/kopecfi3/-/tree/release/1.0
(branch `release/1.0`, tag `1.0`).

## Requirements

- Go 1.27 or newer. The libraries are in `vendor/`, so building needs no internet access.
- Docker with `docker compose` (Colima or Docker Desktop on a Mac) for RabbitMQ.
- bash 4 or newer, `curl`, `jq` (on a Mac: `brew install bash jq`).
- For three VMs: Multipass (`brew install --cask multipass`).

## Layout

| Path | Contents |
|---|---|
| `cmd/node` | the node: event loop, REST API, transport |
| `cmd/collector` | collects snapshot results and evaluates them (`SNAPSHOT_REPORT`) |
| `cmd/lclog` | merges the logs of all nodes in Lamport order and checks the clock condition |
| `cmd/gentopo` | topology generator |
| `internal/node` | the algorithm: snapshot, membership, election, rollback, join/leave, kill, computation |
| `internal/transport` | RabbitMQ, in-memory transport (tests), delays |
| `internal/api` | REST API (described in `docs/openapi.yaml`) |
| `topologies/` | topologies for one machine (`demo5.json` is the test topology) |
| `deploy/` | RabbitMQ and topologies for three VMs, Caddy for the log viewer |
| `scripts/` | starting the system, test scenarios, VMs |
| `web/logviewer` | log viewer in the browser |
| `docs/` | detailed documentation (see the end) |

## Configuration

Everything is set in `.env` in the repository root. It is not in git; make it from the template:

```sh
cp .env.example .env
# fill in the password (openssl rand -hex 16) and the cookie (openssl rand -hex 32)
```

| Variable | Default | Meaning |
|---|---|---|
| `AMQP_URL` | (required) | the brokers, comma separated; a node uses the first one, the others are fallbacks |
| `RABBITMQ_DEFAULT_USER`, `_PASS`, `RABBITMQ_CLUSTER_COOKIE` | | RabbitMQ login and the cluster's shared cookie |
| `LOG_DIR` | `logs` | folder with every node's `<id>.log` |
| `HEARTBEAT_INTERVAL` | `1s` | heartbeat to the leader |
| `FAILURE_TIMEOUT` | `6s` (VMs `10s`) | silence after which a node is declared dead |
| `ELECTION_TIMEOUT` | `3s` (VMs `6s`) | wait for OK and COORDINATOR in an election |
| `STEP_INTERVAL` | `500ms` (scenarios `50ms`) | one board per step |

The three timeouts must be the same on every node. Message delays must
satisfy `send + recv + jitter < min(ELECTION_TIMEOUT/2, (FAILURE_TIMEOUT − HEARTBEAT_INTERVAL)/2)`,
i.e. under 1.5 s locally and under 3 s on the VMs; `/setDelay` refuses
larger values with 400.

## Test topology

Five nodes in a ring with the chord 8081–8083 (`topologies/demo5.json`;
on the VMs `deploy/topology-3vm.json`): a general graph with the
triangle 8081–8082–8083.

```
        8082
       /    \
   8081 ---- 8083        node ID = IP:port; the port is its REST API
     |         |
   8085 ---- 8084
```

- **One machine:** all five nodes on `127.0.0.1:8081–8085`, three brokers
  in Docker (AMQP ports 5672, 5673, 5674).
- **Three VMs:** one broker per VM:

  | VM | Broker | Nodes |
  |---|---|---|
  | vm1 | rabbit1 (seed) | 8081 (leader) |
  | vm2 | rabbit2 | 8082 (successor), 8084 |
  | vm3 | rabbit3 | 8083, 8085, collector |

  The leader and the successor keep the last snapshot and are on
  different VMs. No VM has more than two nodes, so losing one VM leaves
  at least three. Details: `deploy/TOPOLOGY.md`.

Nodes do not talk to each other directly. Each has a queue `node.<id>`
in RabbitMQ, replicated on all three brokers (quorum queue). The graph
edges are logical: they only say who is whose neighbor.

## Running

### One machine

```sh
export PATH=/opt/homebrew/bin:$PATH        # bash 4+ on a Mac
docker compose up -d                       # three brokers
docker compose --profile viewer up -d viewer   # optional log viewer: https://localhost:8443/?load
scripts/demo/00_start.sh                   # five nodes + collector
```

### Three VMs (Multipass)

```sh
caffeinate -dims &                         # the Mac must not sleep, or the broker cluster splits
scripts/vm/up.sh                           # VMs, Docker, brokers, binaries, .env, nodes; safe to run again
. .vm/demo.env                             # in every shell: N1–N5, DEMO_IDS, LOG_DIR, SSH
```

The scenarios and the manual commands are the same for both setups;
only whether `.vm/demo.env` is loaded decides.

### Stopping

```sh
pkill -f bin/node; pkill -f bin/collector; docker compose stop   # one machine
scripts/vm/down.sh                                               # VMs (--delete removes them)
```

## Before every test

```sh
scripts/demo/99_reset.sh --hard
```

It stops every node, purges the queues, archives the logs and starts the
system anew from the topology. Then 8081 is the leader and 8082 the
successor, as the examples and scenarios assume. Failures and rejoins
change the succession order, so without a reset the leader and the
successor may end up on the same VM.

A quicker repair without a restart: `scripts/demo/99_reset.sh` without
`--hard` sets delays back to 0, unfreezes and revives nodes, and starts
missing ones.

## Tests

### Scenarios (`scripts/demo.sh`)

Each scenario shows one thing in about a minute, checks its result
itself (PASS/FAIL) and leaves the system healthy.

```sh
scripts/demo.sh            # list
scripts/demo.sh 08         # one scenario
scripts/demo.sh all        # all of them from a fresh system, with a table at the end
```

| No. | What it shows |
|---|---|
| 00 | start: five nodes, collector, health check |
| 01 | the running system: nodes, leader, succession order, graph, Lamport clocks |
| 02 | computation started on a node that is not the leader; COMPUTE_START floods along the edges |
| 03 | idle nodes ask a neighbor for work (WORK_REQUEST), it hands over half its boards (TASK) |
| 04 | termination detection: idle reports in heartbeats, then an automatic snapshot |
| 05 | a Chandy-Lamport snapshot during the computation and its invariant (solutions + remaining = 92) |
| 06 | 1000 ms delay on one node: a snapshot catches boards in a channel |
| 07 | a cycle in the work distribution on the triangle 8081–8082–8083 |
| 08 | `/kill` during the computation: failure detected, rollback to the snapshot, still 92 |
| 09 | `/revive`: new incarnation, purged queue, joins again through the leader |
| 10 | `/leave`: work handed over, no rollback |
| 11 | a new process with `-join`: the leader picks its neighbors |
| 12 | the leader killed: bully election, the successor holds the snapshot and leads the rollback |
| 13a / 13b | topology 5 → 1 → 5 (alternately leave/kill, then revive/join) |
| 14 | two computations started at once: the larger Lamport timestamp wins |
| 15 | a frozen process (SIGSTOP) is declared dead; back, it is FENCED |
| 16 | a RabbitMQ broker fails: the nodes reconnect to another one |
| 17 | logs in Lamport order, check of lc(RECV) > lc(SEND) |
| 18 | a whole VM powered off (VMs only; `DOWN_VM=vm2` takes two nodes and the successor) |
| 19 | different send/recv/jitter delays on every node: limits, snapshots, no false failure |
| 20 | two brokers down (`BROKERS=3`: all three) for 20 s: the nodes wait without false failures and go on, still 92 |
| 99 | reset to a healthy system (`--hard`: start anew) |

### Unit tests

```sh
go test ./...              # no RabbitMQ needed (in-memory transport)
scripts/test_rabbit.sh     # integration tests against running brokers
```

### Other scripts

| Script | What it does |
|---|---|
| `scripts/run.sh [-v] <topology> [N]` | builds the binaries and starts the collector and every node of a topology in the background (PIDs in `logs/pids`) |
| `scripts/demo/00_start.sh` | brokers, purged queues and archived logs, `run.sh` with `topologies/demo5.json`, waits for a healthy system |
| `scripts/demo/99_reset.sh [--hard]` | repair to a healthy system, or start anew |
| `scripts/vm/up.sh [--no-nodes]` | the whole deployment on three VMs from the Mac |
| `scripts/vm/down.sh [--nodes \| --delete]` | stops the nodes and the VMs |
| `scripts/kill_revive.sh`, `freeze_demo.sh`, `delay_demo.sh`, `cycle_demo.sh`, `topology_demo.sh`, `scenario.sh` | longer stand-alone demos on any nodes (arguments in each script's header) |
| `scripts/lib.sh`, `scripts/demo/lib_demo.sh` | shared functions of the scripts (not run on their own) |

## Manual control (REST)

```sh
export N1=127.0.0.1:8081 N2=127.0.0.1:8082 N3=127.0.0.1:8083 N4=127.0.0.1:8084 N5=127.0.0.1:8085 LOG_DIR=logs
```

| Call | Effect |
|---|---|
| `curl -s $N1/status \| jq` | node state |
| `curl -s -XPOST "$N1/compute?n=8"` | starts N-queens on any node |
| `curl -s -XPOST $N2/snapshot` | starts a snapshot |
| `curl -s "$(curl -s $N1/status \| jq -r .leader)/snapshot/last" \| jq` | last complete snapshot (only the leader returns it) |
| `curl -s -XPOST "$N1/setDelay?send=1000ms&recv=0s&jitter=0s"` | message delays of a node |
| `curl -s -XPOST $N4/kill` / `"$N4/revive?via=$N1"` | cut the node off from messages / bring it back |
| `curl -s -XPOST $N5/leave` / `"$N5/join?via=$N1"` | the node leaves / joins |

More examples: `docs/MANUAL.md`; the whole API: `docs/openapi.yaml`.

## Logs

Every node logs to the console and to `$LOG_DIR/<id>.log`; every line
has `lc=` (Lamport time). On the VMs it is the shared folder `~/chandy-logs`.

```sh
go run ./cmd/lclog $LOG_DIR/*.log | tail          # logs of all nodes in Lamport order
go run ./cmd/lclog -check $LOG_DIR/*.log          # checks lc(RECV) > lc(SEND) (nodes run with -v)
```

Viewer: `https://localhost:8443/?load`.

## Documentation

- `docs/DEMO_LOCAL.md`, `docs/DEMO_VM.md`: short guides to running it.
- `docs/MANUAL.md`: manual testing with commands.
- `docs/DEPLOY.md`: manual deployment on three machines.
- `docs/FACTS.md`: detailed behavior (messages, timing, logs).
- `deploy/TOPOLOGY.md`: topology and diagrams.
