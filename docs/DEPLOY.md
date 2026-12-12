# Deployment on three machines

Two variants:

- **Three VMs** (sections 1–9): one broker and up to two nodes on each
  of three Linux machines.
- **Mac host + two UTM VMs** (section 10, the presentation setup):
  `rabbit1` in Colima and the leader on the Mac, the other brokers and
  nodes in two Linux VMs, the logs of all nodes in one folder shared by
  UTM. Read sections 1–9 first; section 10 lists what differs.

This guide runs the system on three virtual machines: one RabbitMQ
broker per machine, forming one cluster with quorum queues, and five
nodes plus the collector spread over the machines. When one machine
fails completely (broker and nodes), the computation still ends with the
right total.

`docker-compose.yml` in the repository root runs all three brokers on one
machine and stays the setup for local development. Everything here uses
`deploy/rabbitmq/compose-node.yml` instead.

The addresses below are examples (`192.168.56.11`–`13`, a VirtualBox
host-only network). Replace them everywhere. `deploy/topology-3vm.json`
holds the addresses of section 10 (`192.168.64.1`–`3`); for this variant
make a copy with yours, keeping the ports:

```sh
sed -e 's/192\.168\.64\.1:/192.168.56.11:/g' -e 's/192\.168\.64\.2:/192.168.56.12:/g' \
    -e 's/192\.168\.64\.3:/192.168.56.13:/g' deploy/topology-3vm.json > deploy/topology.json
```

The commands below use `deploy/topology.json`.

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

The ring topology (`deploy/topology-3vm.json`, as `deploy/topology.json`
with your addresses):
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
nohup bin/node -id 192.168.56.11:8081 -topology deploy/topology.json \
  > logs/192.168.56.11_8081.out 2>&1 &
```

VM2:

```sh
for p in 8082 8084; do
  nohup bin/node -id 192.168.56.12:$p -topology deploy/topology.json \
    > logs/192.168.56.12_$p.out 2>&1 &
done
```

VM3:

```sh
for p in 8083 8085; do
  nohup bin/node -id 192.168.56.13:$p -topology deploy/topology.json \
    > logs/192.168.56.13_$p.out 2>&1 &
done
nohup bin/collector -topology deploy/topology.json > logs/collector.out 2>&1 &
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

## 10. Variant: Mac host + two UTM VMs

The presentation setup: the Mac runs `rabbit1` in Colima, the leader,
the collector and the scripts; two Linux VMs in UTM run the other two
brokers and four nodes. Every node writes its log into one folder of
the Mac that UTM shares with the VMs, so the scripts on the Mac see the
logs of all nodes. `deploy/topology-3vm.json` has exactly these
addresses.

### 10.1 Layout

| Machine | IP (UTM "Shared Network") | Broker | Nodes | Other |
|---|---|---|---|---|
| Mac | 192.168.64.1 | `rabbit1` in Colima (seed) | `192.168.64.1:8081` (leader) | collector, scripts, the log folder |
| VM2 | 192.168.64.2 | `rabbit2` | `192.168.64.2:8082` (successor), `192.168.64.2:8084` | |
| VM3 | 192.168.64.3 | `rabbit3` | `192.168.64.3:8083`, `192.168.64.3:8085` | |

The succession order is the sorted IDs: `…64.1:8081` (leader, on the
Mac), `…64.2:8082` (successor, on VM2), then the rest. So the two
keepers of the last complete snapshot are on different machines, as in
section 1. Check the addresses before you start: on the Mac
`ipconfig getifaddr bridge100` (the host's address in UTM's shared
network, normally `192.168.64.1`; the interface exists while a VM
runs), in each VM `ip -4 addr`. UTM's DHCP may hand out other addresses
than `.2` and `.3`: then fix the VMs' addresses (static in netplan, or
the same MAC address so the lease stays) or edit the topology, `.env`
and the IDs below.

### 10.2 The shared log folder

On the Mac:

```sh
mkdir -p ~/chandy-logs
chmod 777 ~/chandy-logs   # the VMs write as their own users
```

In UTM, for each VM (VM stopped): Edit → **Sharing** → Directory Share
Mode, then add `~/chandy-logs` as the shared directory. The mode depends
on the VM's backend:

- QEMU backend: **VirtFS**. Mount in the VM:

  ```sh
  sudo mkdir -p /mnt/chandy-logs
  sudo mount -t 9p -o trans=virtio,version=9p2000.L share /mnt/chandy-logs
  # permanently, in /etc/fstab:
  # share /mnt/chandy-logs 9p trans=virtio,version=9p2000.L,rw,_netdev,nofail 0 0
  ```

- Apple Virtualization backend: **VirtioFS**. Mount in the VM:

  ```sh
  sudo mkdir -p /mnt/chandy-logs
  sudo mount -t virtiofs share /mnt/chandy-logs
  # /etc/fstab: share /mnt/chandy-logs virtiofs rw,nofail 0 0
  ```

Check from each VM that the Mac sees what it writes:

```sh
echo "hello from $(hostname)" > /mnt/chandy-logs/test-$(hostname).txt   # in the VM
cat ~/chandy-logs/test-*.txt && rm ~/chandy-logs/test-*.txt            # on the Mac
```

Every node writes only its own `<id>.log` (`-log-dir`, from `LOG_DIR`),
the collector `collector.log`; nothing is written to the same file from
two machines.

### 10.3 `.env`

The same as section 3 with `RABBIT1_IP=192.168.64.1`,
`RABBIT2_IP=192.168.64.2`, `RABBIT3_IP=192.168.64.3`, plus `LOG_DIR`:

| Variable | Mac | VM2 | VM3 |
|---|---|---|---|
| `RABBIT_NAME` | `rabbit1` | `rabbit2` | `rabbit3` |
| `LOG_DIR` | `/Users/<you>/chandy-logs` (an absolute path, no `~`) | `/mnt/chandy-logs` | `/mnt/chandy-logs` |
| `AMQP_URL` | `…@192.168.64.1:5672/,…@192.168.64.2:5672/,…@192.168.64.3:5672/` | `…@192.168.64.2:5672/,…@192.168.64.1:5672/,…@192.168.64.3:5672/` | `…@192.168.64.3:5672/,…@192.168.64.1:5672/,…@192.168.64.2:5672/` |

`RABBITMQ_CLUSTER_COOKIE`, `RABBITMQ_DEFAULT_USER`, `RABBITMQ_DEFAULT_PASS`
and any timing variables: the same everywhere.

### 10.4 `rabbit1` in Colima on the Mac

```sh
colima start --cpu 2 --memory 4         # Colima, the docker CLI and its compose plugin installed
alias rmq='docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env'
rmq up -d
```

The other brokers must reach `rabbit1` at `192.168.64.1` on 5672, 4369
and 25672. Colima forwards the published ports of its containers to the
Mac, but whether they listen on all interfaces or only on `127.0.0.1`
depends on the Colima/Lima version. **Check from VM2:**

```sh
for p in 5672 4369 25672; do nc -zv -w 3 192.168.64.1 $p; done
```

If they are refused, forward them on the Mac from UTM's network to the
local ports (keep it running during the presentation):

```sh
brew install socat
for p in 5672 4369 25672 15672; do
  socat TCP-LISTEN:$p,bind=192.168.64.1,fork,reuseaddr TCP:127.0.0.1:$p &
done
```

and check again from VM2. The macOS firewall (System Settings → Network
→ Firewall) must allow incoming connections for `socat` (or Colima) and
for `bin/node` if it is on.

`rabbit1` itself must reach the VMs (outgoing from Colima's VM through
the Mac). Check after the brokers in the VMs run:

```sh
rmq exec rabbit bash -c 'for h in rabbit2 rabbit3; do (exec 3<>/dev/tcp/$h/4369) && echo "$h ok"; done'
```

### 10.5 Brokers in the VMs, then the cluster

In VM2 and VM3 as in section 5 (`rmq up -d`); any order, `rabbit2` and
`rabbit3` wait for `rabbit1` on their first start. Check as in section 6
(`rmq exec rabbit rabbitmqctl cluster_status` on any machine: three
running nodes).

### 10.6 Nodes and collector

Binaries: the Mac builds its own; UTM VMs on Apple Silicon are arm64:

```sh
go build -o bin/node ./cmd/node && go build -o bin/collector ./cmd/collector     # Mac
GOOS=linux GOARCH=arm64 go build -o bin-linux/node ./cmd/node                    # VMs (uname -m: aarch64)
scp -r bin-linux deploy <user>@192.168.64.2:chandy-lamport/                        # and .3, then mv bin-linux bin
```

On every machine `set -a; . ./.env; set +a` (exports `AMQP_URL` and
`LOG_DIR`), then:

```sh
# Mac
nohup bin/node -id 192.168.64.1:8081 -topology deploy/topology-3vm.json > logs/node.out 2>&1 &
nohup bin/collector -topology deploy/topology-3vm.json > logs/collector.out 2>&1 &
# VM2
for p in 8082 8084; do nohup bin/node -id 192.168.64.2:$p -topology deploy/topology-3vm.json > /tmp/node-$p.out 2>&1 & done
# VM3
for p in 8083 8085; do nohup bin/node -id 192.168.64.3:$p -topology deploy/topology-3vm.json > /tmp/node-$p.out 2>&1 & done
```

(`mkdir -p logs` on the Mac first.) `ls ~/chandy-logs` on the Mac now
shows six files: five nodes and the collector. A node that logs
`ID_NOT_LOCAL` was started with an ID that is not its machine's address.

### 10.7 Scripts, from the Mac

Run everything from the repository root on the Mac. The scripts need
bash 4+; macOS `/bin/bash` is 3.2 and `/usr/bin/env bash` may pick it:

```sh
brew install bash
export PATH=/opt/homebrew/bin:$PATH        # or run /opt/homebrew/bin/bash scripts/….sh
export LOG_DIR=/Users/<you>/chandy-logs    # or LOG_DIR in .env
IDS="192.168.64.1:8081 192.168.64.2:8082 192.168.64.3:8083 192.168.64.2:8084 192.168.64.3:8085"
scripts/scenario.sh $IDS       # computation from 8081, snapshots
scripts/kill_revive.sh $IDS    # kills and revives 192.168.64.3:8083 (REST only)
scripts/delay_demo.sh $IDS     # delays 192.168.64.2:8082 (REST only)
```

They talk to the nodes only over REST and read the logs from `LOG_DIR`,
so it does not matter on which machine a node runs.

`scripts/freeze_demo.sh $IDS` freezes the last node, `192.168.64.3:8085`
on VM3. It does that over ssh, so set up ssh from the Mac to VM3 without
a password first:

```sh
ssh-copy-id <user>@192.168.64.3
ssh <user>@192.168.64.3 true            # must not ask for anything
SSH_USER=<user> scripts/freeze_demo.sh $IDS
```

`scripts/topology_demo.sh` restarts nodes that left on the machine it
runs on, so it does not fit this setup (it would start a VM's node on
the Mac); use it on one machine only.

### 10.8 Machine failure

Switch a whole VM off: in UTM, the VM's window → Stop (force), or
`sudo poweroff` in the VM. VM3 takes a broker and two nodes:

```sh
curl -X POST "http://192.168.64.1:8081/compute?n=8"
sleep 10
curl -X POST "http://192.168.64.1:8081/snapshot"
curl -s http://192.168.64.1:8081/snapshot/last | jq .report     # complete
# now stop VM3 in UTM
grep -hE 'msg=(NODE_DOWN|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED)' ~/chandy-logs/*.log
for id in 192.168.64.1:8081 192.168.64.2:8082 192.168.64.2:8084; do
  curl -s http://$id/status | jq -c '{id, leader, epoch, terminated, totalSolutions}'
done
```

Expected: `NODE_DOWN` of `…64.3:8083` and `…64.3:8085`, one rollback,
then `terminated` true and `totalSolutions` 92 on the three live nodes;
`rmq exec rabbit rabbitmqctl cluster_status` on the Mac shows `rabbit3`
down, the quorum queues run on two of three brokers.

The leader's failure can be shown on the Mac without switching the Mac
off: stop its node and its broker,

```sh
pkill -f 'bin/node -id 192.168.64.1:8081'
rmq stop
```

then `…64.2:8082` becomes the leader, rolls back from the snapshot it
keeps and the computation ends with 92 on the four VM nodes. Bring the
Mac's part back with `rmq up -d` and
`bin/node -id 192.168.64.1:8081 -join 192.168.64.2:8082`.

To see the whole run in causal order, all logs are already in one place:

```sh
go run ./cmd/lclog ~/chandy-logs/*.log | less
```

### 10.9 The day before

- The addresses (`bridge100` on the Mac, `ip -4 addr` in the VMs) match
  the topology, `.env` and the IDs.
- Every VM writes into `~/chandy-logs` (10.2).
- `nc -zv 192.168.64.1 5672/4369/25672` from both VMs (10.4).
- `cluster_status`: three running brokers; `quorum_status` of a node
  queue: three members (section 6).
- `ssh <user>@192.168.64.3 true` without a prompt (10.7).
- The VMs have pulled `rabbitmq:4.1-management` (no internet needed then).
- One full run: `scripts/scenario.sh`, then the machine failure (10.8),
  each ending with 92.
