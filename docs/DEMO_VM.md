# Demo on three VMs

Three Multipass VMs on the Mac, one RabbitMQ broker each, five nodes
(`deploy/TOPOLOGY.md`). Scripts run on the Mac; logs of all VMs land in
`~/chandy-logs`. Manual commands: `docs/MANUAL.md`.

| VM | Broker | Nodes |
|---|---|---|
| vm1 | rabbit1 (seed) | 8081 (leader) |
| vm2 | rabbit2 | 8082 (successor), 8084 |
| vm3 | rabbit3 | 8083, 8085, collector |

## Once

```sh
brew install bash jq
brew install --cask multipass
```

## Each time

```sh
caffeinate -dims &
scripts/vm/up.sh       # VMs, Docker, shared logs, binaries, .env, brokers, nodes; idempotent
. .vm/demo.env         # in every shell
```

The first run creates the VMs (a few minutes); later runs take about a
minute. Changed binaries are uploaded and the nodes start again with
them; a changed broker config restarts all three brokers. With
`--no-nodes` the running nodes keep the old binaries until
`scripts/demo/99_reset.sh --hard`. After a Mac
restart run `up.sh` again: the VMs may get new addresses.

The shared log folder is a native Multipass mount (QEMU 9p): it is
there at every boot, also right after a hard power off; the classic
sshfs mount came back only minutes later. `up.sh` switches a VM to it
(restarting the VM once).

Keep the Mac awake (`caffeinate`): while it sleeps the VMs stand still,
the brokers lose each other and the cluster splits. `up.sh` notices a
split cluster and restarts all three brokers.

On the VMs the nodes use `FAILURE_TIMEOUT=10s`, `ELECTION_TIMEOUT=6s`:
when a VM dies, the quorum queues it led need ~6 s for new leaders
(`net_ticktime = 4` in `deploy/rabbitmq/rabbitmq.conf`).

## Scenarios

```sh
scripts/demo.sh        # list
scripts/demo.sh 05     # one
scripts/demo.sh all    # all, from a fresh system, with a table
```

The scenarios are the same as locally. With `.vm/demo.env` loaded they
start, stop and freeze nodes and brokers over ssh. Only `18_vm_down` needs
the VMs:
1. powers off the leader's VM (`multipass stop --force`), which takes the
   leader, a broker and a snapshot keeper with it;
2. checks for a new leader on another VM, the rollback and 92 on the rest;
3. starts the VM, waits for the broker to rejoin and starts the node
   again with `-join`.

A node lost with its VM has no process left, so `/revive` does not apply;
it comes back with `-join`.

## Helpers

```sh
.vm/vm vm2                 # shell on a VM
.vm/vm vm2 docker ps       # command on a VM
scripts/demo/99_reset.sh   # healthy again (also starts stopped VMs and brokers)
scripts/vm/down.sh         # stop nodes and VMs; --delete removes the VMs
```
