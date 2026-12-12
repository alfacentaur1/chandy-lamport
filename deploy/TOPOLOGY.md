# Topology of the presentation

Three Linux VMs on the Mac (the recommended setup of `docs/DEPLOY.md`),
five nodes in the graph of `deploy/topology-3vm.json`, three RabbitMQ
brokers in one cluster, and the Mac with the scripts and the shared log
folder.

- **Graph edges** (undirected, from `deploy/topology-3vm.json`): a ring
  8081 – 8082 – 8083 – 8084 – 8085 – 8081 and the chord 8081 – 8083, so it
  is a general graph with the triangle 8081 – 8082 – 8083 (one node per
  VM, used by the cycle demo); every edge connects two VMs.
- **Succession order** = the sorted IDs: `192.168.64.2:8081` (**leader**),
  `192.168.64.3:8082` (**successor**), `192.168.64.3:8084`,
  `192.168.64.4:8083`, `192.168.64.4:8085`. The leader and the successor
  are the two keepers of the last complete snapshot, on different VMs.
- **Brokers**: `rabbit1` (seed) on VM1, `rabbit2` on VM2, `rabbit3` on
  VM3; quorum queues `node.<id>` replicated on all three. A node talks to
  its local broker first (`AMQP_URL`); the graph edges are logical, every
  message goes through RabbitMQ.
- **Mac** (`192.168.64.1`): runs the scripts and curl over REST (ports
  8081–8085) and ssh (freeze, restart of nodes); `~/chandy-logs` is
  mounted in every VM at `/mnt/chandy-logs` (`LOG_DIR`), every node writes
  its own `<id>.log` there.

## Diagram (Mermaid)

```mermaid
flowchart TB
  subgraph MAC["Mac 192.168.64.1"]
    scripts["scripts/*.sh · curl · lclog"]
    logs[("~/chandy-logs<br/>shared folder")]
  end

  subgraph VM1["VM1 192.168.64.2"]
    r1[["rabbit1 (seed)"]]
    n1(["8081 · LEADER"])
  end

  subgraph VM2["VM2 192.168.64.3"]
    r2[["rabbit2"]]
    n2(["8082 · SUCCESSOR"])
    n4(["8084"])
  end

  subgraph VM3["VM3 192.168.64.4"]
    r3[["rabbit3"]]
    n3(["8083"])
    n5(["8085"])
    col["collector"]
  end

  %% graph edges of deploy/topology-3vm.json (ring + chord 8081-8083)
  n1 --- n3
  n1 --- n2
  n2 --- n3
  n3 --- n4
  n4 --- n5
  n5 --- n1

  %% RabbitMQ cluster (quorum queues on all three)
  r1 <-.-> r2
  r2 <-.-> r3
  r3 <-.-> r1

  %% REST and ssh from the Mac; logs into the shared folder
  scripts -. "REST 8081-8085, ssh" .-> VM1
  scripts -. "REST, ssh" .-> VM2
  scripts -. "REST, ssh" .-> VM3
  VM1 -. "/mnt/chandy-logs" .-> logs
  VM2 -. "/mnt/chandy-logs" .-> logs
  VM3 -. "/mnt/chandy-logs" .-> logs
```

Solid lines: edges of the node graph. Dotted: the broker cluster, REST
and ssh from the Mac, the shared log folder.

## Diagram (ASCII)

```
                      Mac 192.168.64.1
            scripts/*.sh, curl, ssh, go run ./cmd/lclog
            ~/chandy-logs  (mounted in every VM as /mnt/chandy-logs)
                 |  REST 8081-8085, ssh       ^  <id>.log of every node
                 v                            |
 +----------------------+  +-------------------------+  +-------------------------+
 | VM1 192.168.64.2     |  | VM2 192.168.64.3        |  | VM3 192.168.64.4        |
 |                      |  |                         |  |                         |
 |  [rabbit1] seed  <======>  [rabbit2]          <======>  [rabbit3]              |
 |      ^               |  |      ^                  |  |      ^      collector   |
 |      | local broker  |  |      | local broker     |  |      | local broker      |
 |  (8081) LEADER       |  |  (8082) SUCCESSOR       |  |  (8083)       (8085)    |
 |                      |  |  (8084)                 |  |                         |
 +----------------------+  +-------------------------+  +-------------------------+
   rabbit1 <=> rabbit3 too: one cluster, quorum queues replicated on all three

 Node graph (deploy/topology-3vm.json: ring + chord, every edge between two VMs):

                 8082 (VM2, successor)
                /                    \
   8081 (VM1, leader) ----------- 8083 (VM3)      <- the chord 8081-8083
          |                           |
       8085 (VM3) --------------- 8084 (VM2)

 Triangle 8081 - 8082 - 8083 (one node per VM): the cycle demo.

 Succession order: 8081 < 8082 < 8084 < 8083 < 8085   (sorted IDs)
   leader 192.168.64.2:8081, successor 192.168.64.3:8082
```

## For the cycle demo (`scripts/cycle_demo.sh`, `scripts/demo/07_cycle.sh`)

The triangle 8081 – 8082 – 8083 of the graph above. (A separate
three-node system is also possible, `deploy/topology-ring3-3vm.json`.)

```mermaid
flowchart LR
  a(["192.168.64.2:8081 (VM1)"]) --- b(["192.168.64.3:8082 (VM2)"])
  b --- c(["192.168.64.4:8083 (VM3)"])
  c --- a
```

```
   8081 (VM1) ---- 8082 (VM2)
        \            /
         8083 (VM3)
```
