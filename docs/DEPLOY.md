# Deployment on three machines

This guide runs the system on three virtual machines: one RabbitMQ
broker per machine, forming one cluster with quorum queues, and five
nodes plus the collector spread over the machines. When one machine
fails completely (broker and nodes), the computation still ends with the
right total.

`docker-compose.yml` in the repository root runs all three brokers on one
machine and stays the setup for local development. Everything here uses
`deploy/rabbitmq/compose-node.yml` instead.

The addresses below are examples (`192.168.56.11`–`13`, a VirtualBox
host-only network). Replace them everywhere, also in
`deploy/topology-3vm.json`.

## 1. Layout

| Machine | IP | Broker | Nodes | Other |
|---|---|---|---|---|
| VM1 | 192.168.56.11 | `rabbit1` (seed) | `192.168.56.11:8081` (leader) | |
| VM2 | 192.168.56.12 | `rabbit2` | `192.168.56.12:8082` (successor), `192.168.56.12:8084` | |
| VM3 | 192.168.56.13 | `rabbit3` | `192.168.56.13:8083`, `192.168.56.13:8085` | collector |

Why this placement:
- The first leader is the first node of the succession order, which is
  the sorted list of the topology's IDs; its successor is the second.
  They are the two **keepers** of the last complete snapshot, which a
  rollback needs. With the IDs above the leader is on VM1 and the
  successor on VM2, so losing one machine never loses both keepers.
  (If VM1 had two nodes, `…11:8081` and `…11:8084` would be the first
  two in the order and both keepers would be on VM1.)
- Each machine runs at most two nodes, so the loss of one machine leaves
  at least three of the five.
- After VM1 fails, the new leader (`…12:8082`) and its successor
  (`…12:8084`) are both on VM2. A second machine failure is beyond this
  setup anyway: with one broker of three left, the quorum queues have no
  majority and stop.

The ring topology is in `deploy/topology-3vm.json`:
`8081 – 8082 – 8083 – 8084 – 8085 – 8081`, so every edge connects two
machines.

## 2. Prerequisites on every machine

- Docker Engine with the Compose plugin, version 2.24 or newer
  (`docker compose version`).
- A copy of the repository (the `deploy/` directory, `topologies/` is not
  needed) and the binaries `bin/node` and `bin/collector`. Build them
  once on the development machine for Linux and copy them:

  ```sh
  GOOS=linux GOARCH=amd64 go build -o bin/node ./cmd/node
  GOOS=linux GOARCH=amd64 go build -o bin/collector ./cmd/collector
  scp -r bin deploy user@192.168.56.11:chandy-lamport/   # and .12, .13
  ```

  (Or install Go 1.27 on the machines and build there.)
- No clock synchronization is needed: timeouts use the local clock, the
  logs are ordered by the Lamport clock (`cmd/lclog`).

## 3. `.env` on every machine

`.env` lives in the repository root on each machine. It is git-ignored;
never commit it.

Generate the secrets once and use the same values on all three machines:

```sh
openssl rand -hex 32   # RABBITMQ_CLUSTER_COOKIE
openssl rand -hex 16   # RABBITMQ_DEFAULT_PASS
```

VM1 (`192.168.56.11`):

```sh
RABBIT_NAME=rabbit1
RABBIT1_IP=192.168.56.11
RABBIT2_IP=192.168.56.12
RABBIT3_IP=192.168.56.13
RABBITMQ_CLUSTER_COOKIE=<the same 64 hex characters everywhere>
RABBITMQ_DEFAULT_USER=chandy
RABBITMQ_DEFAULT_PASS=<the same password everywhere>
AMQP_URL=amqp://chandy:<password>@192.168.56.11:5672/,amqp://chandy:<password>@192.168.56.12:5672/,amqp://chandy:<password>@192.168.56.13:5672/
```

VM2 and VM3: the same, except

| Variable | VM2 | VM3 |
|---|---|---|
| `RABBIT_NAME` | `rabbit2` | `rabbit3` |
| `AMQP_URL` | `…@192.168.56.12:5672/,…@192.168.56.11:5672/,…@192.168.56.13:5672/` | `…@192.168.56.13:5672/,…@192.168.56.11:5672/,…@192.168.56.12:5672/` |

What the variables do:
- `RABBIT_NAME` becomes the container's hostname, so the broker is
  `rabbit@rabbit1` etc. It must match the names in
  `deploy/rabbitmq/rabbitmq.conf`.
- `RABBIT1_IP`–`RABBIT3_IP` go to `extra_hosts`: every broker resolves
  `rabbit1`–`rabbit3` to the machines.
- `RABBITMQ_CLUSTER_COOKIE`: brokers with different cookies cannot talk
  to each other. `entrypoint.sh` writes it before RabbitMQ starts.
- `RABBITMQ_DEFAULT_USER` / `_PASS`: the user the nodes log in with. Only
  the broker that creates the cluster uses them; the others take the
  users from the cluster.
- `AMQP_URL` lists all three brokers. A node connects to the first one
  that answers and moves to the next one when its broker fails. Putting
  the local broker first spreads the connections, so a machine failure
  breaks only the connections of that machine.
- `RABBIT_SEED` (optional, default `rabbit1`): see step 5.
- `HEARTBEAT_INTERVAL`, `FAILURE_TIMEOUT`, `ELECTION_TIMEOUT` (optional,
  default `1s`, `6s`, `3s`): the timing of the nodes. If you set them,
  set the **same** values on all three machines; different values cause
  false failure detections. The defaults allow message delays
  (`/setDelay`) up to 1.5 s in total; for a demo with 2 s delays use
  `FAILURE_TIMEOUT=10s` and `ELECTION_TIMEOUT=6s`. Check with
  `curl -s http://<node>/status` (`heartbeatInterval`, `failureTimeout`,
  `electionTimeout`) on every node.

## 4. Firewall

Open these TCP ports on every machine:

| Port | From | What |
|---|---|---|
| 5672 | the three machines | AMQP: nodes and collector to the brokers |
| 4369 | the other two machines | epmd (Erlang port mapper), between the brokers |
| 25672 | the other two machines | Erlang distribution, between the brokers |
| 15672 | your workstation | management UI (optional) |
| 8081–8085 (the node ports of that machine) | your workstation | REST API of the nodes (curl, scripts) |

The nodes do not talk to each other directly; all their messages go
through RabbitMQ. 4369 and 25672 give full control over the broker to
anyone who knows the cookie: never open them to the internet.

Docker publishes ports by its own iptables rules, which bypass `ufw`. To
restrict them, use the `DOCKER-USER` chain, e.g. allow the broker ports
only from the three machines:

```sh
sudo iptables -I DOCKER-USER -p tcp -m multiport --dports 4369,25672,5672 \
  ! -s 192.168.56.0/24 -j DROP
```

or a firewall in front of the machines (cloud security group).

## 5. Start the brokers

On every machine, from the repository root:

```sh
alias rmq='docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env'
rmq up -d
rmq logs -f rabbit
```

**Any order works.** On its first start (empty data volume) a broker
other than the seed (`rabbit1`) waits until the seed answers on port
5672, then starts and joins it:

```
entrypoint: first start of rabbit2, waiting for the seed rabbit1 (port 5672), at most 1800s
entrypoint: seed rabbit1 is up after 41s, starting
```

The reason: RabbitMQ's peer discovery (`classic_config`) retries only
for a limited time (2 minutes with our `rabbitmq.conf`, about 5 s by
default) and then starts a new node alone. Brokers started minutes apart
would form separate clusters. With the seed rule the cluster always forms
around `rabbit1`. After 30 minutes without the seed the container exits
and `restart: unless-stopped` starts the wait again.

A broker that is already initialized (its volume has data) never waits:
after a restart or a machine failure it rejoins the cluster by itself.

## 6. Check the cluster

On any machine:

```sh
rmq exec rabbit rabbitmqctl cluster_status
```

`Running Nodes` must list `rabbit@rabbit1`, `rabbit@rabbit2` and
`rabbit@rabbit3`. If a broker shows only itself, it formed its own
cluster; see Troubleshooting.

The quorum queues exist once the nodes run (step 7). Every queue must
have 3 members, all online:

```sh
rmq exec rabbit rabbitmqctl list_queues name type leader members online
rmq exec rabbit rabbitmq-queues quorum_status node.192.168.56.12:8082
```

`quorum_status` lists the three members of one queue (`rabbit@rabbit1`
to `rabbit@rabbit3`) with their Raft state; one of them is the leader. A
queue declared while a broker was still missing gets that member added
automatically (`quorum_queue.continuous_membership_reconciliation` in
`rabbitmq.conf`). The management UI shows the same at
`http://192.168.56.11:15672` → Queues.

## 7. Start the nodes and the collector

On every machine, from the repository root (where `logs/` will be
written):

```sh
set -a; . ./.env; set +a        # AMQP_URL for the programs
mkdir -p logs
```

VM1:

```sh
nohup bin/node -id 192.168.56.11:8081 -topology deploy/topology-3vm.json \
  > logs/192.168.56.11_8081.out 2>&1 &
```

VM2:

```sh
for p in 8082 8084; do
  nohup bin/node -id 192.168.56.12:$p -topology deploy/topology-3vm.json \
    > logs/192.168.56.12_$p.out 2>&1 &
done
```

VM3:

```sh
for p in 8083 8085; do
  nohup bin/node -id 192.168.56.13:$p -topology deploy/topology-3vm.json \
    > logs/192.168.56.13_$p.out 2>&1 &
done
nohup bin/collector -topology deploy/topology-3vm.json > logs/collector.out 2>&1 &
```

Add `-v` to the nodes to log every message (needed for
`go run ./cmd/lclog -check`).

From your workstation, every node must agree on the leader `…11:8081`
and see five members:

```sh
for id in 192.168.56.11:8081 192.168.56.12:8082 192.168.56.13:8083 192.168.56.12:8084 192.168.56.13:8085; do
  curl -s http://$id/status | jq -c '{id, leader, members: (.members|length), connected}'
done
```

(`jq` is optional; without it read `leader`, `members` and `connected`
in the JSON.)

## 8. Machine failure: VM1 goes down, the result is still 92

VM1 has the leader, the seed broker and one of the two snapshot keepers.

1. Start the computation on any node and take a snapshot, so the
   rollback has a state to go back to (without one the computation is
   restarted from scratch, which also ends with 92, only later):

   ```sh
   curl -X POST "http://192.168.56.13:8083/compute?n=8"
   sleep 10
   curl -X POST "http://192.168.56.12:8082/snapshot"
   curl -s http://192.168.56.12:8082/snapshot/last | jq .report   # 200 = complete, on the successor
   ```

   With the default 500 ms step, N = 8 runs for a few minutes on five
   nodes, so there is time for the next step.

2. Take VM1 down. Either switch the machine off:

   ```sh
   sudo poweroff                   # on VM1
   ```

   or stop the broker and the node on it:

   ```sh
   rmq stop                        # on VM1: rabbit1
   pkill -f 'bin/node -id 192.168.56.11:8081'
   ```

3. Watch the rest (on VM2 or VM3, or from the workstation):

   ```sh
   rmq exec rabbit rabbitmqctl cluster_status       # rabbit1 no longer running
   rmq exec rabbit rabbitmq-queues quorum_status node.192.168.56.12:8082   # 2 of 3 members, a leader
   grep -hE 'msg=(LEADER_DOWN|NODE_DOWN|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|RABBITMQ_(DIS)?CONNECTED)' logs/*.log
   ```

   Within about 6–10 s (`failureTimeout` 6 s, then the election) the
   nodes detect the dead leader:
   `LEADER_DOWN` and `NODE_DOWN node=192.168.56.11:8081`, the election
   makes `…12:8082` the leader (`LEADER_ELECTED`), and it rolls back to
   the last complete snapshot, which it keeps (`ROLLBACK_START
   snapshot=<id> dead=[192.168.56.11:8081]`, `ROLLBACK_APPLIED` on every
   node). The work of the dead node is split among the four live ones.

   The two remaining brokers are a majority, so the quorum queues keep
   working; queues whose Raft leader was on `rabbit1` elect a new one.
   The nodes on VM2 and VM3 were connected to their local broker and
   notice nothing; a node that was connected to `rabbit1` logs
   `RABBITMQ_DISCONNECTED`, then `RABBITMQ_CONNECTED broker=<n>` (the
   position of the new broker in its `AMQP_URL`), and
   its messages sent meanwhile are delivered from its outgoing buffer.

4. Wait for the end. Every live node reports the total:

   ```sh
   for id in 192.168.56.12:8082 192.168.56.12:8084 192.168.56.13:8083 192.168.56.13:8085; do
     curl -s http://$id/status | jq -c '{id, leader, epoch, terminated, totalSolutions}'
   done
   ```

   Expected: `leader` `192.168.56.12:8082`, `epoch` 1, `terminated` true,
   `totalSolutions` 92 on all four, and `TERMINATION_DETECTED … solutions=92`
   in the leader's log on VM2. The collector on VM3 logs `computation
   finished … solutions=92`.

5. Bring VM1 back:

   ```sh
   rmq up -d                       # rabbit1 is initialized: it rejoins at once, no seed wait
   set -a; . ./.env; set +a
   nohup bin/node -id 192.168.56.11:8081 -join 192.168.56.12:8082 \
     > logs/192.168.56.11_8081.out 2>&1 &
   ```

   Start a node that comes back with `-join`, not `-topology`: it purges
   what waited in its queue, joins through a live node and goes to the
   end of the succession order (the leader stays `…12:8082`). Started with
   `-topology` it would be fenced by the leader and join anyway.

To see the whole run in causal order, copy `logs/*.log` of the three
machines into one directory and run `go run ./cmd/lclog logs/*.log`
(section 7 of `docs/FACTS.md`).

## 9. Troubleshooting

- **A broker formed its own cluster** (`cluster_status` shows only
  itself). It started from scratch without reaching the others, e.g. its
  volume was deleted while the seed was down. Reset it and let it join:

  ```sh
  rmq exec rabbit rabbitmqctl stop_app
  rmq exec rabbit rabbitmqctl reset
  rmq exec rabbit rabbitmqctl join_cluster rabbit@rabbit1
  rmq exec rabbit rabbitmqctl start_app
  ```

- **The seed machine is gone for good** before the first start of the
  others: set `RABBIT_SEED=rabbit2` in `.env` on all machines. If a
  broker is replaced (new empty volume) while the cluster still lists
  its old self, remove the old member first on a running broker:
  `rabbitmqctl forget_cluster_node rabbit@rabbit1`.
- **`PRECONDITION_FAILED` when a node declares its queue**: the queue
  exists with other arguments (an older classic queue). Delete it in the
  management UI or with `rmq down -v` (deletes all queues).
- **Brokers cannot connect** (`cluster_status` lists them as not
  running, `rabbitmq-diagnostics ping -n rabbit@rabbit2` fails): check
  ports 4369 and 25672, the cookie, and that `RABBIT1_IP`–`RABBIT3_IP`
  are the same on all machines. Each broker also resolves its own name
  to its machine's IP (`extra_hosts`) and reaches itself through the
  published ports; this needs Docker's default port publishing
  (userland proxy or hairpin NAT).
- **Two machines down**: the last broker has no majority and stops
  (`pause_minority`), so the nodes cannot send. This is the limit of three
  brokers; the nodes go on when a second broker is back.
