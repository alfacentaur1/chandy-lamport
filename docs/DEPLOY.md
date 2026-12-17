# Deployment on three machines

This guide runs the system on three machines: one RabbitMQ broker per
machine, forming one cluster with quorum queues, and five nodes plus the
collector spread over them. When one machine fails completely (broker and
nodes), the computation still ends with the right total.

**Recommended (sections 1–12): three Linux VMs on the Mac.** Each VM runs
a broker and one or two nodes; the Mac runs only the scripts and curl and
holds the folder with the logs of all nodes, shared into the VMs. Nothing
of the system runs on the Mac itself, so there are no questions of how
Colima exposes ports to the VMs. The VMs can be made with UTM or with
Multipass (section 2).

**Alternative (section 13): Mac + two VMs**, with `rabbit1` in Colima and
the leader on the Mac. It needs the Mac's ports to be reachable from the
VMs, which has to be checked first.

The same steps work on three ordinary Linux machines (lab PCs); there is
just no shared folder, so each machine keeps its logs.

`docker-compose.yml` in the repository root runs all three brokers on one
machine and stays the setup for local development. Everything here uses
`deploy/rabbitmq/compose-node.yml`.

## 1. Layout

| Machine | IP (example) | Broker | Nodes | Other |
|---|---|---|---|---|
| VM1 | 192.168.64.2 | `rabbit1` (seed) | `192.168.64.2:8081` (leader) | |
| VM2 | 192.168.64.3 | `rabbit2` | `192.168.64.3:8082` (successor), `192.168.64.3:8084` | |
| VM3 | 192.168.64.4 | `rabbit3` | `192.168.64.4:8083`, `192.168.64.4:8085` | collector |
| Mac | 192.168.64.1 | — | — | scripts, curl, the log folder `~/chandy-logs` |

A drawing of this layout (Mermaid and ASCII): `deploy/TOPOLOGY.md`.

`192.168.64.x` is the network of UTM's "Shared Network" and usually of
Multipass on macOS; the Mac is `.1`. `deploy/topology-3vm.json` has these
addresses: a ring `8081 – 8082 – 8083 – 8084 – 8085 – 8081` plus the chord
`8081 – 8083`, so the graph is general (not a plain ring) and has the
triangle 8081 – 8082 – 8083, one node per machine, for the cycle demo;
every edge connects two machines. If your VMs got other addresses, make a copy
with yours (keep the ports) and use it instead:

```sh
sed -e 's/192\.168\.64\.2:/<VM1 IP>:/g' -e 's/192\.168\.64\.3:/<VM2 IP>:/g' \
    -e 's/192\.168\.64\.4:/<VM3 IP>:/g' deploy/topology-3vm.json > deploy/topology.json
```

(Replace in the order shown, so a new address is not replaced again.)

Why this placement:
- The first leader is the first node of the succession order, which is
  the sorted list of the topology's IDs; its successor is the second.
  They are the two **keepers** of the last complete snapshot, which a
  rollback needs. Here the leader is on VM1 and the successor on VM2, so
  losing one machine never loses both keepers. (If VM1 had two nodes,
  both would be first in the order and both keepers would be on VM1.)
- Each machine runs at most two nodes, so the loss of one machine leaves
  at least three of the five.
- After VM1 fails, the new leader (`…64.3:8082`) and its successor
  (`…64.3:8084`) are both on VM2. A second machine failure is beyond this
  setup anyway: with one broker of three left, the quorum queues have no
  majority and stop.

## 2. Create the VMs

Ubuntu Server 24.04, 2 CPUs, 2 GB RAM, 10 GB disk each. On a Mac with
Apple Silicon the VMs are arm64.

### 2.1 With UTM

- New VM → Virtualize → Linux → the Ubuntu Server arm64 ISO; network:
  **Shared Network** (default). Install with OpenSSH server.
- Sharing (VM stopped): Directory Share Mode **VirtFS** (QEMU backend) or
  **VirtioFS** (Apple Virtualization backend), shared directory
  `~/chandy-logs` (section 3).
- Address: `ip -4 addr` in the VM. UTM's DHCP may change it between
  boots; fix it (static address in netplan) or check it before the
  presentation.

### 2.2 With Multipass (alternative to UTM)

```sh
brew install --cask multipass
for vm in vm1 vm2 vm3; do
  multipass launch 24.04 --name $vm --cpus 2 --memory 2G --disk 10G
done
multipass list                     # the IPv4 column: the VMs' addresses
multipass shell vm1                # a shell in the VM (user ubuntu)
```

Multipass mounts a folder of the Mac without settings in the VM. Use a
native mount (QEMU 9p): it is there at every boot, also right after a
hard power off (section 11); the default sshfs mount can take minutes
to come back then.

```sh
mkdir -p ~/chandy-logs
for vm in vm1 vm2 vm3; do
  multipass stop $vm      # a native mount is added to a stopped VM
  multipass mount --type native ~/chandy-logs $vm:/mnt/chandy-logs
  multipass start $vm
done
```

For ssh from the Mac (the scripts need it, section 10) add your public
key to the default user `ubuntu`:

```sh
for vm in vm1 vm2 vm3; do
  multipass exec $vm -- bash -c "echo '$(cat ~/.ssh/id_ed25519.pub)' >> ~/.ssh/authorized_keys"
done
```

Files go to the VMs with `scp` (with the key) or `multipass transfer`.

### 2.3 Docker in every VM

```sh
sudo apt update && sudo apt install -y docker.io docker-compose-v2
sudo usermod -aG docker $USER      # then log out and in
docker compose version             # 2.24 or newer
docker pull rabbitmq:4.1-management
```

## 3. The shared log folder

Every node writes only its own `<id>.log` into `LOG_DIR`, the collector
`collector.log`; nothing is written to the same file from two machines.
With `LOG_DIR` pointing to one folder of the Mac in every VM, the scripts
on the Mac see the logs of all nodes, and `go run ./cmd/lclog` merges
them in Lamport order without copying anything.

On the Mac:

```sh
mkdir -p ~/chandy-logs
chmod 777 ~/chandy-logs   # the VMs write as their own users
```

In every VM, mount it at `/mnt/chandy-logs`:

- Multipass: `multipass mount` above, nothing more.
- UTM, VirtFS (QEMU backend):

  ```sh
  sudo mkdir -p /mnt/chandy-logs
  sudo mount -t 9p -o trans=virtio,version=9p2000.L share /mnt/chandy-logs
  # permanently, in /etc/fstab:
  # share /mnt/chandy-logs 9p trans=virtio,version=9p2000.L,rw,_netdev,nofail 0 0
  ```

- UTM, VirtioFS (Apple Virtualization backend):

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

## 4. Binaries and files

On the Mac, in the repository:

```sh
GOOS=linux GOARCH=arm64 go build -o bin-linux/node ./cmd/node          # uname -m in a VM: aarch64
GOOS=linux GOARCH=arm64 go build -o bin-linux/collector ./cmd/collector
for ip in 192.168.64.2 192.168.64.3 192.168.64.4; do
  ssh ubuntu@$ip 'mkdir -p chandy-lamport/bin'
  scp bin-linux/* ubuntu@$ip:chandy-lamport/bin/
  scp -r deploy ubuntu@$ip:chandy-lamport/
done
```

(`GOARCH=amd64` for x86 machines. Use your VM user instead of `ubuntu`.)
Every VM then has `~/chandy-lamport` with `bin/`, `deploy/` and, from
the next step, `.env`. The scripts that start nodes over ssh expect this
directory (`REMOTE_DIR`, default `chandy-lamport`).

## 5. `.env` on every VM

`~/chandy-lamport/.env` on each VM. It is git-ignored; never commit it.
Generate the secrets once and use the same values on all three:

```sh
openssl rand -hex 32   # RABBITMQ_CLUSTER_COOKIE
openssl rand -hex 16   # RABBITMQ_DEFAULT_PASS
```

VM1 (`192.168.64.2`):

```sh
RABBIT_NAME=rabbit1
RABBIT1_IP=192.168.64.2
RABBIT2_IP=192.168.64.3
RABBIT3_IP=192.168.64.4
RABBITMQ_CLUSTER_COOKIE=<the same 64 hex characters everywhere>
RABBITMQ_DEFAULT_USER=chandy
RABBITMQ_DEFAULT_PASS=<the same password everywhere>
AMQP_URL=amqp://chandy:<password>@192.168.64.2:5672/,amqp://chandy:<password>@192.168.64.3:5672/,amqp://chandy:<password>@192.168.64.4:5672/
LOG_DIR=/mnt/chandy-logs
```

VM2 and VM3: the same, except

| Variable | VM2 | VM3 |
|---|---|---|
| `RABBIT_NAME` | `rabbit2` | `rabbit3` |
| `AMQP_URL` | `…@192.168.64.3:5672/,…@192.168.64.2:5672/,…@192.168.64.4:5672/` | `…@192.168.64.4:5672/,…@192.168.64.2:5672/,…@192.168.64.3:5672/` |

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
- `LOG_DIR`: where the node and the collector write their logs, the
  shared folder (section 3).
- `RABBIT_SEED` (optional, default `rabbit1`): see section 7.
- `HEARTBEAT_INTERVAL`, `FAILURE_TIMEOUT`, `ELECTION_TIMEOUT` (optional,
  default `1s`, `6s`, `3s`): the timing of the nodes. If you set them,
  set the **same** values on all three machines; different values cause
  false failure detections. The defaults allow message delays
  (`/setDelay`) up to 1.5 s in total; for a demo with 2 s delays use
  `FAILURE_TIMEOUT=10s` and `ELECTION_TIMEOUT=6s`. Check with
  `curl -s http://<node>/status` (`heartbeatInterval`, `failureTimeout`,
  `electionTimeout`) on every node.

## 6. Firewall

Ubuntu's `ufw` is off by default, and the VMs see each other and the Mac
on their own network. If you turn a firewall on, open these TCP ports:

| Port | From | What |
|---|---|---|
| 5672 | the three VMs | AMQP: nodes and collector to the brokers |
| 4369 | the other two VMs | epmd (Erlang port mapper), between the brokers |
| 25672 | the other two VMs | Erlang distribution, between the brokers |
| 15672 | the Mac | management UI (optional) |
| 8081–8085 (the node ports of that VM) | the Mac | REST API of the nodes (curl, scripts) |
| 22 | the Mac | ssh (scripts that freeze or start nodes) |

The nodes do not talk to each other directly; all their messages go
through RabbitMQ. 4369 and 25672 give full control over the broker to
anyone who knows the cookie: never open them to the internet.

Docker publishes ports by its own iptables rules, which bypass `ufw`. To
restrict them, use the `DOCKER-USER` chain, e.g. allow the broker ports
only from the VMs' network:

```sh
sudo iptables -I DOCKER-USER -p tcp -m multiport --dports 4369,25672,5672 \
  ! -s 192.168.64.0/24 -j DROP
```

## 7. Start the brokers

In every VM, in `~/chandy-lamport`:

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

## 8. Check the cluster

In any VM:

```sh
rmq exec rabbit rabbitmqctl cluster_status
```

`Running Nodes` must list `rabbit@rabbit1`, `rabbit@rabbit2` and
`rabbit@rabbit3`. If a broker shows only itself, it formed its own
cluster; see Troubleshooting.

The quorum queues exist once the nodes run (section 9). Every queue must
have 3 members, all online:

```sh
rmq exec rabbit rabbitmqctl list_queues name type leader members online
rmq exec rabbit rabbitmq-queues quorum_status node.192.168.64.3:8082
```

`quorum_status` lists the three members of one queue (`rabbit@rabbit1`
to `rabbit@rabbit3`) with their Raft state; one of them is the leader. A
queue declared while a broker was still missing gets that member added
automatically (`quorum_queue.continuous_membership_reconciliation` in
`rabbitmq.conf`). The management UI shows the same at
`http://192.168.64.2:15672` → Queues.

## 9. Start the nodes and the collector

In every VM, in `~/chandy-lamport`:

```sh
set -a; . ./.env; set +a        # AMQP_URL and LOG_DIR for the programs
mkdir -p logs                   # stdout of the programs; the logs go to LOG_DIR
```

VM1:

```sh
nohup bin/node -id 192.168.64.2:8081 -topology deploy/topology-3vm.json > logs/8081.out 2>&1 &
```

VM2:

```sh
for p in 8082 8084; do
  nohup bin/node -id 192.168.64.3:$p -topology deploy/topology-3vm.json > logs/$p.out 2>&1 &
done
```

VM3:

```sh
for p in 8083 8085; do
  nohup bin/node -id 192.168.64.4:$p -topology deploy/topology-3vm.json > logs/$p.out 2>&1 &
done
nohup bin/collector -topology deploy/topology-3vm.json > logs/collector.out 2>&1 &
```

Add `-v` to the nodes to log every message (needed for
`go run ./cmd/lclog -check`). A node that logs `ID_NOT_LOCAL` was started
with an ID that is not its VM's address.

On the Mac, `ls ~/chandy-logs` shows six files, and every node must
agree on the leader `…64.2:8081` and see five members:

```sh
for id in 192.168.64.2:8081 192.168.64.3:8082 192.168.64.4:8083 192.168.64.3:8084 192.168.64.4:8085; do
  curl -s http://$id/status | jq -c '{id, leader, members: (.members|length), connected}'
done
```

(`jq` is optional; without it read `leader`, `members` and `connected`
in the JSON.)

## 10. Scripts, from the Mac

Run them from the repository root on the Mac. They need bash 4+; macOS
`/bin/bash` is 3.2, and `/usr/bin/env bash` may pick it (`lib.sh` then
stops with a message):

```sh
brew install bash
export PATH=/opt/homebrew/bin:$PATH        # or run /opt/homebrew/bin/bash scripts/….sh
export LOG_DIR=$HOME/chandy-logs           # the shared folder
export SSH_USER=ubuntu                     # your VM user
IDS="192.168.64.2:8081 192.168.64.3:8082 192.168.64.4:8083 192.168.64.3:8084 192.168.64.4:8085"
```

The scripts control the nodes over REST and read the logs from
`LOG_DIR`, so it does not matter on which VM a node runs. Two of them
also need ssh from the Mac to the VMs without a password:

```sh
for ip in 192.168.64.2 192.168.64.3 192.168.64.4; do
  ssh-copy-id ubuntu@$ip           # not needed with Multipass and the key from 2.2
  ssh -o BatchMode=yes ubuntu@$ip true && echo "$ip ok"
done
```

| Script | What it shows | Result |
|---|---|---|
| `scripts/scenario.sh $IDS` | computation from `…:8081`, snapshots | 92 |
| `scripts/kill_revive.sh $IDS` | kill and revive of the third node, `…64.4:8083` (REST only) | 92 |
| `scripts/delay_demo.sh $IDS` | 1000 ms delay on the second node, snapshots catch boards in channels | N=6: 4 |
| `scripts/freeze_demo.sh $IDS` | the last node, `…64.4:8085`, frozen over ssh (`kill -STOP` on VM3), fenced when it goes on | 92 |
| `scripts/topology_demo.sh $IDS` | 5 → 1 → 5: nodes removed with `/leave` and `/kill` alternately, then added back; a node that left is started again on its VM over ssh with `-join`; after every step the neighbors of every node and a computation | N=5: 10 |

`scripts/cycle_demo.sh` (a cycle of work A → B → C → A, FAQ) needs three
nodes that are all neighbors of each other: the triangle
8081 – 8082 – 8083 of `deploy/topology-3vm.json`, on the running system:

```sh
MAX_RUNS=3 N=7 DELAY=0s scripts/cycle_demo.sh 192.168.64.2:8081 192.168.64.3:8082 192.168.64.4:8083   # N=7: 40
```

(A separate three-node ring is still possible: `deploy/topology-ring3-3vm.json`,
locally `topologies/ring3.json`.)

**For the presentation use the short scenarios of `scripts/demo/`**
(each at most about a minute, one thing, on one running system): see
section 16.

`topology_demo.sh` starts a node that left with
`cd ~/chandy-lamport && . ./.env && nohup bin/node -id <id> -join <first>`
on the VM of its ID (section 4 and 5 must be done on every VM). Run with
all nodes on the Mac (local development, `scripts/run.sh`), it starts
them locally without ssh.

## 11. Machine failure: VM1 goes down, the result is still 92

VM1 has the leader, the seed broker and one of the two snapshot keepers.

1. Start the computation on any node and take a snapshot, so the
   rollback has a state to go back to (without one the computation is
   restarted from scratch, which also ends with 92, only later):

   ```sh
   curl -X POST "http://192.168.64.4:8083/compute?n=8"
   sleep 10
   curl -X POST "http://192.168.64.3:8082/snapshot"
   curl -s http://192.168.64.3:8082/snapshot/last | jq .report   # 200 = complete, on the successor
   ```

   With the default 500 ms step, N = 8 runs for a few minutes on five
   nodes, so there is time for the next step.

2. Take VM1 down: in UTM, the VM's window → Stop (force); with Multipass
   `multipass stop --force vm1`; or `sudo poweroff` in the VM.

3. Watch the rest, on the Mac:

   ```sh
   grep -hE 'msg=(LEADER_DOWN|NODE_DOWN|LEADER_ELECTED|ROLLBACK_START|ROLLBACK_APPLIED|RABBITMQ_(DIS)?CONNECTED)' ~/chandy-logs/*.log
   ssh ubuntu@192.168.64.3 'cd chandy-lamport && docker compose -f deploy/rabbitmq/compose-node.yml --env-file .env exec rabbit rabbitmqctl cluster_status'
   ```

   Within about 6–10 s (`failureTimeout` 6 s, then the election) the
   nodes detect the dead leader: `LEADER_DOWN` and
   `NODE_DOWN node=192.168.64.2:8081`, the election makes `…64.3:8082`
   the leader (`LEADER_ELECTED`), and it rolls back to the last complete
   snapshot, which it keeps (`ROLLBACK_START snapshot=<id>
   dead=[192.168.64.2:8081]`, `ROLLBACK_APPLIED` on every node). The work
   of the dead node is split among the four live ones.

   The two remaining brokers are a majority, so the quorum queues keep
   working; queues whose Raft leader was on `rabbit1` elect a new one.
   The nodes on VM2 and VM3 were connected to their local broker and
   notice nothing; a node that was connected to `rabbit1` logs
   `RABBITMQ_DISCONNECTED`, then `RABBITMQ_CONNECTED broker=<n>` (the
   position of the new broker in its `AMQP_URL`), and its messages sent
   meanwhile are delivered from its outgoing buffer.

4. Wait for the end. Every live node reports the total:

   ```sh
   for id in 192.168.64.3:8082 192.168.64.3:8084 192.168.64.4:8083 192.168.64.4:8085; do
     curl -s http://$id/status | jq -c '{id, leader, epoch, terminated, totalSolutions}'
   done
   ```

   Expected: `leader` `192.168.64.3:8082`, `epoch` 1, `terminated` true,
   `totalSolutions` 92 on all four, `TERMINATION_DETECTED … solutions=92`
   in the leader's log, and `computation finished … solutions=92` in
   `~/chandy-logs/collector.log`.

5. Bring VM1 back (start it in UTM or `multipass start vm1`; mount the
   shared folder again if it is not in `/etc/fstab`), then in VM1:

   ```sh
   rmq up -d                       # rabbit1 is initialized: it rejoins at once, no seed wait
   set -a; . ./.env; set +a
   nohup bin/node -id 192.168.64.2:8081 -join 192.168.64.3:8082 > logs/8081.out 2>&1 &
   ```

   Start a node that comes back with `-join`, not `-topology`: it purges
   what waited in its queue, joins through a live node and goes to the
   end of the succession order (the leader stays `…64.3:8082`). Started
   with `-topology` it would be fenced by the leader and join anyway.

The whole run in causal order, all logs being in one place:

```sh
go run ./cmd/lclog ~/chandy-logs/*.log | less
```

## 12. Troubleshooting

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
- **No log of a VM on the Mac**: the shared folder is not mounted (after
  a reboot without `/etc/fstab`), or `LOG_DIR` is missing in that VM's
  `.env`. The node then writes to `logs/` in `~/chandy-lamport` instead.
- **A script stops at "cannot start … over ssh" or "ssh … failed"**:
  `ssh -o BatchMode=yes <user>@<ip> true` must work without a prompt, and
  `SSH_USER` must be the VM user.
- **Two machines down**: the last broker has no majority and stops
  (`pause_minority`), so the nodes cannot send. This is the limit of three
  brokers; the nodes go on when a second broker is back. With only the
  brokers down (two or all three), the nodes wait without declaring each
  other dead and finish the computation afterwards (`scripts/demo.sh 20`,
  `BROKERS=3`).

## 13. Alternative: Mac + two VMs

The Mac runs `rabbit1` in Colima, the leader and the collector; two VMs
run the other two brokers and four nodes. `deploy/topology-mac2vm.json`
has these addresses.

| Machine | IP | Broker | Nodes |
|---|---|---|---|
| Mac | 192.168.64.1 (`ipconfig getifaddr bridge100`) | `rabbit1` in Colima (seed) | `192.168.64.1:8081` (leader), collector |
| VM2 | 192.168.64.2 | `rabbit2` | `192.168.64.2:8082` (successor), `192.168.64.2:8084` |
| VM3 | 192.168.64.3 | `rabbit3` | `192.168.64.3:8083`, `192.168.64.3:8085` |

Differences from sections 1–12:

- `.env` with `RABBIT1_IP=192.168.64.1`, `RABBIT2_IP=192.168.64.2`,
  `RABBIT3_IP=192.168.64.3`; on the Mac `LOG_DIR=/Users/<you>/chandy-logs`
  (an absolute path, no `~`), in the VMs `/mnt/chandy-logs`.
- On the Mac: `colima start --cpu 2 --memory 4`, then `rmq up -d` with
  `RABBIT_NAME=rabbit1`; the Mac's own binaries (`go build -o bin/node
  ./cmd/node`, also `bin/collector`).
- **First check that the VMs reach the Mac's broker ports.** Colima
  forwards the published ports to the Mac, but whether they listen on
  all interfaces or only on `127.0.0.1` depends on the Colima/Lima
  version. From VM2:

  ```sh
  for p in 5672 4369 25672; do nc -zv -w 3 192.168.64.1 $p; done
  ```

  If they are refused, forward them on the Mac (keep it running):

  ```sh
  brew install socat
  for p in 5672 4369 25672 15672; do
    socat TCP-LISTEN:$p,bind=192.168.64.1,fork,reuseaddr TCP:127.0.0.1:$p &
  done
  ```

  and check again. The macOS firewall must allow incoming connections
  for `socat` (or Colima) and `bin/node`. `rabbit1` must also reach the
  VMs:

  ```sh
  rmq exec rabbit bash -c 'for h in rabbit2 rabbit3; do (exec 3<>/dev/tcp/$h/4369) && echo "$h ok"; done'
  ```

- Nodes: on the Mac `bin/node -id 192.168.64.1:8081 -topology
  deploy/topology-mac2vm.json` and the collector; VM2 `…64.2:8082`,
  `…64.2:8084`; VM3 `…64.3:8083`, `…64.3:8085`, all with
  `-topology deploy/topology-mac2vm.json`.
- Scripts from the Mac with `IDS="192.168.64.1:8081 192.168.64.2:8082
  192.168.64.3:8083 192.168.64.2:8084 192.168.64.3:8085"`; nodes on the
  Mac are frozen and started locally, the others over ssh.
- Machine failure: stop VM3 (a broker and two nodes); the leader's
  failure on the Mac without switching it off:
  `pkill -f 'bin/node -id 192.168.64.1:8081'` and `rmq stop`, back with
  `rmq up -d` and `bin/node -id 192.168.64.1:8081 -join 192.168.64.2:8082`.

## 14. Log viewer behind Caddy

`web/logviewer/index.html` draws a run from the logs (Lamport space-time
diagram, snapshots, failures). Caddy serves it over HTTPS together with
the log folder: the button **Load logs from server** reads every `.log`
of `/logs/` (the JSON listing of Caddy's file browser) and handles them
like files dropped on the page; drag & drop and "Open logs" still work.
`https://<viewer>/?load` opens the page with the server's logs already
loaded (handy as the presentation link).
The fonts are part of the page (`web/logviewer/fonts`), so it needs no
internet. Configuration: `deploy/caddy/Caddyfile`, service `viewer` of
`docker-compose.yml` in the profile `viewer` (the brokers are not
touched).

**Where:** on the machine that has the log folder, i.e. the Mac
(`~/chandy-logs`, Colima mounts `/Users` by default). Start **only** the
viewer there; `--profile viewer up -d` without the service name would
also start the three brokers of `docker-compose.yml`:

```sh
colima start                                      # Docker on the Mac
LOG_DIR=$HOME/chandy-logs docker compose --profile viewer up -d viewer
open https://localhost:8443/
```

Locally (`scripts/run.sh`, logs in `./logs`) with the brokers already
running: `docker compose --profile viewer up -d`. `LOG_DIR` for the
viewer must be an absolute path or start with `./` (a bare `logs` would
be a Docker volume name); default `./logs`. `VIEWER_PORT` (default 8443)
is the HTTPS port.

### TLS, variant A (default): Caddy's own CA

`VIEWER_TLS=internal`: Caddy issues the certificate for `VIEWER_DOMAIN`
(default `localhost`) from its own CA, through ACME inside Caddy. Trust
that CA once on the Mac, then the browser shows no warning:

```sh
docker compose cp viewer:/data/caddy/pki/authorities/local/root.crt ./caddy-local-root.crt
sudo security add-trusted-cert -d -r trustRoot -k /Library/Keychains/System.keychain ./caddy-local-root.crt
```

(`caddy trust` does the same for a Caddy that runs directly on the Mac,
`brew install caddy`; in the container it would trust the CA only inside
the container. The CA stays in the volume `caddy-data`, so this is done
once.) Without it, `curl -k` and the browser's "proceed" work too.

### TLS, variant B: Let's Encrypt through DNS-01 (Cloudflare)

A real certificate for a name that points to a private address, e.g.
`viewer.example.com` → `192.168.64.1`: Let's Encrypt checks a TXT record
in the DNS, not a connection to the machine.

1. In Cloudflare: an `A` record `viewer` → `192.168.64.1` (DNS only, not
   proxied), and an API token with **Zone → DNS → Edit** for the zone.
2. Build Caddy with the module `caddy-dns/cloudflare`:

   ```sh
   docker build -t chandy-caddy-cloudflare deploy/caddy
   ```

3. In `.env`:

   ```sh
   VIEWER_DOMAIN=viewer.example.com
   VIEWER_TLS=cloudflare
   VIEWER_IMAGE=chandy-caddy-cloudflare
   CF_API_TOKEN=<token>
   ACME_EMAIL=<you@example.com>
   VIEWER_PORT=443
   ```

4. `docker compose --profile viewer up -d viewer`, then
   `https://viewer.example.com/`. Some routers drop DNS answers with
   private addresses ("DNS rebinding protection"); then add the name to
   `/etc/hosts` on the Mac.

### Login (optional)

```sh
docker run --rm caddy:2 caddy hash-password -p '<password>'
```

and in `.env` (single quotes: the hash contains `$`):

```sh
VIEWER_AUTH=basic
VIEWER_USER=dsva
VIEWER_HASH='<the hash>'
```

### What Caddy adds

HTTPS with HSTS, `Content-Security-Policy` (only this server; the page's
own inline script and styles), `X-Content-Type-Options`, `X-Frame-Options`,
`Referrer-Policy`, `Permissions-Policy`, no `Server` header; zstd and
gzip; `/logs/` read-only, listed as HTML or, with
`Accept: application/json`, as JSON, never cached.

Checks:

```sh
curl -k https://localhost:8443/ | head -3                                      # the page
curl -k -H 'Accept: application/json' https://localhost:8443/logs/ | head -c 300  # the listing
```

## 16. Short presentation scenarios (`scripts/demo/`)

`scripts/demo.sh` lists them with what they show and their time;
`scripts/demo.sh 08` runs one, `scripts/demo.sh all` runs them all and
prints a table. Each prints a heading with the FAQ question it answers,
the key log lines in Lamport order (lc, node, coloured), and PASS or FAIL
with its time. They run on one system of five nodes all the time and
leave it healthy; `13a` (5 → 1) is followed by `13b` (1 → 5).

The nodes run with `-step-interval 50ms` (`STEP_INTERVAL`), so N=5 or 6
takes a few seconds and N=8 about 25 s; this changes only the speed of
the computation, not the failure detection (6 s locally, 10 s on the
VMs of `scripts/vm/up.sh`) or the delay limit.

Locally:

```sh
export PATH=/opt/homebrew/bin:$PATH     # bash 4+
scripts/demo/00_start.sh                # cluster check, nodes of topologies/demo5.json, -v
scripts/demo.sh                         # the list
scripts/demo.sh 01                      # …
scripts/demo/99_reset.sh                # back to 5 healthy nodes (--hard: start anew)
```

On the three VMs: `scripts/vm/up.sh` sets everything up and writes
`.vm/demo.env`; see `docs/DEMO_VM.md`.

```sh
scripts/vm/up.sh
. .vm/demo.env
scripts/demo.sh 01
```

With node IDs that are not on this machine the scenarios run in VM
mode: `00_start.sh`, `99_reset.sh` and `demo.sh all` stop and start the
nodes on the VMs over ssh with `DEMO_TOPOLOGY`, which must exist on the
VMs too (`up.sh` copies `deploy/topology.json` there). On VMs set up by
hand as in sections 2-9, export `DEMO_IDS`, `DEMO_TOPOLOGY` (a topology
file present in `~/chandy-lamport` on every VM), `LOG_DIR` and
`SSH_USER` the same way before running a scenario.

## 17. The day before

- The VMs' addresses (`ip -4 addr`, `multipass list`) match the topology,
  `.env` and the IDs.
- Every VM writes into `~/chandy-logs` (section 3).
- `cluster_status`: three running brokers; `quorum_status` of a node
  queue: three members (section 8).
- `ssh -o BatchMode=yes <user>@<ip> true` works for every VM (section 10).
- The VMs have pulled `rabbitmq:4.1-management` (no internet needed then).
- One full run of every script in section 10, then the machine failure
  (section 11), each with the expected result.
- Alternative of section 13 only: `nc -zv 192.168.64.1 5672/4369/25672`
  from both VMs.
