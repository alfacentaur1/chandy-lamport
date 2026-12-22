# Chandy-Lamport snapshot – distributed N-queens

Go, RabbitMQ (a cluster of three brokers, quorum queues), REST API. Five nodes on three VMs.
Running and testing: `README.md`.
Repository: https://gitlab.fel.cvut.cz/B261_B2M32DSVA/kopecfi3/-/tree/release/1.0 (branch `release/1.0`, tag `1.0`).

## What a node remembers

- **Identity:** ID = `IP:port` (the port is also its REST API), its incarnation and message sequence number (against duplicates and stale messages), a Lamport clock.
- **Topology:** its neighbors (and neighbors lost to a failure until the repair), the live members, the leader, the succession order, the nodes declared dead. Only the leader holds the whole graph, built from the neighbors every node sends in its heartbeats.
- **Computation:** the computation ID `(Lamport time of the start, node, N)`, a stack of unfinished boards, the solutions found, the epoch (raised by every rollback).
- **Snapshot:** the saved local state and the incoming channels being recorded. The leader and its successor (the *keepers*) also hold the last complete snapshot.

## How nodes are connected

Every node has its own queue `node.<id>` in RabbitMQ, replicated on all brokers. Messages between nodes go through the broker, not directly, and the queue keeps the FIFO order Chandy-Lamport needs. A node connects to the broker on its own VM; the others are fallbacks.

The graph from the topology file is a logical layer over the queues. MARKs, work (TASK, WORK_REQUEST) and the start of a computation travel along its edges. Membership and election messages go straight to node IDs, so they work even when the graph is split.

## Computation

`POST /compute?n=N` works on any node; the start floods along the edges. An idle node asks a random neighbor for work, which hands over half its boards. Boards are handed over, never copied, so a cycle in the graph cannot count them twice. If two nodes start a computation at the same time, everyone keeps the one with the larger Lamport timestamp.

## Snapshot (the implemented algorithm)

**When it starts:**
- by hand with `POST /snapshot` on any node;
- automatically on the leader when every node reports in its heartbeats that it has no work (termination detection).

**How it runs:**
1. The initiator saves its state, starts recording all incoming channels and sends MARK to every neighbor.
2. On its **first** MARK a node saves its state, takes the channel the MARK came on as empty, records the other channels and sends MARK on.
3. **Each later** MARK closes the recording of its channel.
4. When all channels are closed, the node sends its result (state and the messages caught in the channels) to the keepers and the collector.

Invariant: solutions in the snapshot + solutions of the remaining boards (also those caught in channels) = the correct result (92 for N = 8). A snapshot with no work left means the computation has ended; the leader then sends everyone `Terminated` and the total.

## Failures and topology recovery

- **Detection:** nodes send the leader a heartbeat every second. A node silent for longer than `FAILURE_TIMEOUT` (6 s, 10 s on the VMs) is declared dead by the leader, which broadcasts NODE_DOWN. When the leader fails, the others notice and run a bully election, won by the first node in the succession order.
- **Graph repair:** computed by the leader. The live neighbors of the dead node are connected through the one with the smallest ID (the hub). The leader sends REPAIR to each of them; a node told to connect to the hub sends it CONNECT. Nodes lost by a failure are reported in heartbeats until repaired, so a new leader (which starts knowing only its own neighbors) learns them and finishes the repair.
- **Rollback:** the leader raises the epoch and sends everyone the last complete snapshot; the work of the dead nodes is split among the live ones. Messages from an older epoch are dropped. Without a snapshot the computation starts again.
- **Kill / revive:** `/kill` cuts the node off from messages while its REST keeps running. `/revive` creates a new incarnation, purges the queue, and the node joins again through the leader.
- **Join / leave:** on a join the leader gives the new node the two neighbors with the fewest edges. On a leave the node hands its work to a neighbor, and no rollback is needed.
- **Fencing:** a node that was only frozen or cut off, and was declared dead meanwhile, gets FENCED when it comes back. It drops its old state and joins again, so there are never two leaders and no work is counted twice.
- **A broker or a whole VM fails:** the quorum queues keep working while two of the three brokers run, and the nodes reconnect to another broker. With two or all three brokers down, no messages flow: the nodes notice the lost connection, suspend failure detection and elections, keep outgoing messages in a buffer and go on when the brokers are back. Nobody is declared dead and the result stays correct (tested with an outage of 20–40 s; messages wait in the queues for at most 10 minutes).

## Delays and logs

`POST /setDelay?send=…&recv=…&jitter=…` delays the messages of a node while keeping their FIFO order. A limit on `send + recv + jitter` (1.5 s locally, 3 s on the VMs) prevents false failure detection. Every log line carries the Lamport time; `cmd/lclog` merges the logs of all nodes and checks `lc(RECV) > lc(SEND)`.

## Limitations

- Lamport clocks order the computations but cannot tell which ones were concurrent. The system does not need that: it only needs every node to pick the same one.
- Failures and rejoins change the succession order, so both keepers can end up on one VM. If that VM then fails, the computation restarts: the result is still correct, but finished work is lost. Before each test we therefore run `scripts/demo/99_reset.sh --hard`.
