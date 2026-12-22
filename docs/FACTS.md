# Fact sheet for the user documentation

Everything here is taken from the code and scripts in this repository. References name the file (and the function where it helps). "not found" means the repository has no such thing. The REST API is also described in `docs/openapi.yaml` (OpenAPI 3.1).

## 1. Setup

**Go**
- Go version: `go 1.27` (`go.mod:3`). Module name: `chandy-lamport-global-snapshot` (`go.mod:1`).
- The only dependency is `github.com/rabbitmq/amqp091-go v1.17.0` (`go.mod:5`).
- CI image: `golang:1.27` (`.gitlab-ci.yml`).

**RabbitMQ cluster (`docker-compose.yml`, `deploy/rabbitmq/`)**
- Three brokers `rabbit1`, `rabbit2`, `rabbit3`, image `rabbitmq:4.1-management`, one cluster (`docker-compose.yml`).
- Ports on the host: AMQP `5672`, `5673`, `5674`; management UI `15672`, `15673`, `15674`.
- Cluster formation: `classic_config` with the three node names, `cluster_partition_handling = pause_minority` (the minority side of a network partition stops) (`deploy/rabbitmq/rabbitmq.conf`, mounted as `conf.d/20-cluster.conf`).
- `deploy/rabbitmq/entrypoint.sh` (bash) writes the shared Erlang cookie from `RABBITMQ_CLUSTER_COOKIE` (default `chandy-lamport-cluster-cookie` here; set your own in `.env`), then the image's entrypoint runs. On a broker's first start (empty data directory) a broker other than the seed (`RABBIT_SEED`, default `rabbit1`) first waits until the seed answers on port 5672 (at most `RABBIT_SEED_WAIT` = 1800 s, then it exits and is restarted), so the brokers can be started in any order without forming separate clusters; an initialized broker never waits. The seed itself, on its first start, checks whether any other broker of the `classic_config` list already answers: if none does, it writes `conf.d/30-seed-first-start.conf` (one discovery attempt) and starts at once; otherwise it keeps the discovery and joins them. Without that the seed's discovery retried for about 4 minutes before it started alone (measured: the local cluster took over 4 minutes to start, now about 25 s).
- `rabbitmq.conf` also sets `cluster_formation.discovery_retry_limit = 60` × `discovery_retry_interval = 2000` ms, and continuous membership reconciliation of quorum queues to 3 members.
- On three machines (one broker each): `deploy/rabbitmq/compose-node.yml` and `docs/DEPLOY.md`.
- User setup: `env_file: .env` (optional) with `RABBITMQ_DEFAULT_USER` and `RABBITMQ_DEFAULT_PASS`.
- A named volume per broker (`rabbit1-data` …), a healthcheck (`rabbitmq-diagnostics check_port_connectivity`), `restart: unless-stopped`.
- Start: `docker compose up -d --remove-orphans` (removes the old single `rabbitmq` service). Fail one broker: `docker compose stop rabbit1`; back: `docker compose start rabbit1`. Delete the queues: `docker compose down -v`.
- Queues declared by an older version (classic, not durable) have other arguments; declaring them again fails with `PRECONDITION_FAILED`. Delete them first (`docker compose down -v`, or in the management UI).
- The cluster was written for this branch but not run in this environment (no Docker daemon); `docker compose config` validates both compose files, and the seed wait of `entrypoint.sh` was tested with stubs.

**`.env` variable names** (values are not copied here)
- `RABBITMQ_DEFAULT_USER`, `RABBITMQ_DEFAULT_PASS`, `AMQP_URL`; optional `RABBITMQ_CLUSTER_COOKIE`, `AMQP_QUEUE_TYPE`.
- `.env` is git-ignored (`.gitignore:1`). Not found: `.env.example`.

**How the AMQP URL is given** (`transport.RabbitConfigFromEnv`, `internal/transport/rabbitenv.go`)
- Node and collector read `AMQP_URL`. It is one URL or the brokers of the cluster separated by commas: `amqp://u:p@localhost:5672/,amqp://u:p@localhost:5673/,amqp://u:p@localhost:5674/`.
- If it is missing, the program exits with "AMQP_URL is not set". An invalid URL gives "AMQP_URL: URL <i> is not valid" without the URL (it contains the password).
- `AMQP_QUEUE_TYPE`: `quorum` (default) or `classic`.
- The URLs are logged with the password redacted (`connecting to RabbitMQ`, `urls`).
- `scripts/run.sh` loads `.env` only when `AMQP_URL` is not exported (`scripts/run.sh`).

**How the RabbitMQ transport is used** (`internal/transport/rabbit.go`)
- Every node has a queue named `node.<id>`. The collector's queue is `node.collector` (`internal/transport/msg.go`).
- Queues: durable, not auto-delete, not exclusive, `x-queue-type` = `quorum` (replicated on the brokers with Raft; it works while a majority runs), `x-message-ttl` = 10 min (messages for a node that never comes back), `x-max-length` = 100 000 with `x-overflow = drop-head` (`DefaultRabbitConfig`).
- Messages are published to the default exchange, with the queue name as the routing key, persistent, and the broker confirms each one (publisher confirms); `Send` waits for the confirm up to 5 s. A confirmed message is stored in the quorum queue.
- Consuming: manual acknowledgement after the message is handed to the node, prefetch 16. A message that was not handed over goes back to the queue when the consumer stops or the connection breaks.
- Connection: AMQP heartbeat 1 s, dial timeout 2 s per broker. When the connection is lost (`RABBITMQ_DISCONNECTED`), a background goroutine connects to the next broker in turn, pausing 250 ms doubling to 5 s, declares the queues again and resumes consuming (`RABBITMQ_CONNECTED broker=<i>`). Meanwhile `Send` keeps the messages in an outgoing buffer (at most 10 000, the oldest dropped first) and publishes them in order after the reconnect (`RABBITMQ_BUFFER_FLUSHED`); a publish that fails because the connection broke, or that the broker does not confirm within 5 s (a quorum queue without a ready leader just after the brokers came back), goes to the buffer too. While connected, a background tick every second publishes what is left in the buffer and starts the consumer if it could not start. `Connected` turns true only after the buffer flush and the consumer start of a reconnect, so `TRANSPORT_UP` means the messages flow again. (Before this retry a single unconfirmed message after an outage of all brokers left the buffer stuck while the connection was up: the node's heartbeats never left, it was declared dead and elected itself.) `Purge` fails with `ErrDisconnected`, `Connected` is false, and the channel from `Consume` stays open.
- A message handed to the node just before a connection break may come again (its ack was lost), and a buffered message whose confirm was lost may be published twice. The node drops such duplicates (section 5, "Incarnations and duplicates").
- `StopConsuming` (POST /kill) cancels the consumer: messages stay in the queue. `Purge` (revive, fencing, start with `-join`) empties the queue.

## 2. Running

### `cmd/node` flags (`cmd/node/main.go`)

| Flag | Default | Meaning |
|---|---|---|
| `-id` | `""` (required) | Node ID, e.g. `10.0.0.5:8081`. |
| `-neighbors` | `""` | Comma-separated neighbor IDs. |
| `-topology` | `""` | Topology JSON file. The neighbors of `-id` come from it, and the node learns all members; it keeps only its own edges (`main.go`). |
| `-join` | `""` | Join a running system through this node ID. Cannot be combined with `-topology` or `-neighbors` (`main.go`). |
| `-v` | `false` | Debug log level: also logs every sent and received message. |
| `-log-dir` | `logs` (env `LOG_DIR`) | Directory for `<id>.log`. May be a folder shared by several machines (section 7). |
| `-listen` | `""` | REST address, e.g. `:8081`. By default `":" + port` of `-id` (`main.go`). |
| `-send-delay` | `0` | Delay before each message is sent. |
| `-recv-delay` | `0` | Delay before each received message is handled. |
| `-jitter` | `0` | Random extra delay up to this value, added to both. |
| `-step-interval` | `500ms` (env `STEP_INTERVAL`) | How often the node processes one board. Only the speed of the computation: heartbeats, failure detection and the delay limit do not depend on it (`TestStepIntervalIndependent`). `50ms` for the short demos. |
| `-heartbeat` | `1s` (env `HEARTBEAT_INTERVAL`) | Heartbeat interval. Must be the same on every node (section 8). |
| `-failure-timeout` | `6s` (env `FAILURE_TIMEOUT`) | Silence after which a node is declared dead. Must be the same on every node. |
| `-election-timeout` | `3s` (env `ELECTION_TIMEOUT`) | How long an election waits for OK and for COORDINATOR. Must be the same on every node. |
| `-compute` | `0` | Start n-queens with this board size at startup on this node (any node can). A joining node (`-join`) tries again every 500 ms for up to 15 s (`computeWait`) until it has joined; otherwise it logs `compute not started` (`main.go`). |

- `-neighbors` and `-topology` together are an error (`main.go`). So are negative delays, or delays over the CheckDelays limit (`main.go`).
- With neither `-topology` nor `-join`, the node knows only itself and its neighbors (`internal/node/node.go`).
- If `-id` has no port and `-listen` is not given, the node exits with an error (`main.go`).

### `cmd/collector` flags (`cmd/collector/main.go`)

| Flag | Default | Meaning |
|---|---|---|
| `-topology` | `""` | Optional. Used only for results that carry no member list. |
| `-nodes` | `0` | Optional node count, instead of `-topology`. Same use. |
| `-timeout` | `30s` | Give up on a snapshot this long after its first result. |
| `-v` | `false` | Debug log level. |
| `-log-dir` | `logs` (env `LOG_DIR`) | Directory for `collector.log`. |

- `-topology` and `-nodes` together are an error (`main.go`).
- Nodes always send their member list (`internal/node/snapshot.go`), so the collector normally waits for the members named in the first result (`collector/main.go`).

### `cmd/gentopo` flags (`cmd/gentopo/main.go`)

| Flag | Default | Meaning |
|---|---|---|
| `-type` | `ring` | `single`, `pair`, `line`, `ring`, `mesh` or `tree`. |
| `-n` | `5` | Number of nodes. Ignored for `single` (1) and `pair` (2). |
| `-k` | `2` | Children per node for `tree`. |
| `-host` | `127.0.0.1` | Host part of every ID. One host for all nodes. |
| `-base-port` | `8081` | Port of the first node. The others get +1, +2, … |
| `-o` | `""` | Output file. Default is stdout. |

### `scripts/run.sh`
- Usage: `scripts/run.sh [-v] <topology.json> [N]`. N (default `8`) is used only in the printed curl examples. `-v` is passed to every node and the collector (Debug level).
- Changes to the repo root (`run.sh`). Needs `AMQP_URL`, either exported or in `.env` (`run.sh`).
- Refuses to start if `logs/pids` is not empty (`run.sh`).
- Builds `bin/node` and `bin/collector` (`run.sh`).
- Takes the node IDs from the topology file's keys with grep (`run.sh`).
- Starts in the background (`run.sh`):
  - `bin/collector [-v] -topology <file>`;
  - `bin/node [-v] -id <id> -topology <file>` for every ID.
- Where output goes:
  - stdout (the same lines as the log) goes to `logs/collector.out` and `logs/<id with ':' replaced by '_'>.out`;
  - stderr goes to `logs/collector.err` and `logs/<id with ':' replaced by '_'>.err`;
  - each program writes its own log to `logs/<name>.log`;
  - PIDs are appended to `logs/pids`.
- Finally it prints example commands: compute (on the smallest ID, the first leader), snapshot, status, join of a new node on port `8090`, leave, a grep for events, and stop (`run.sh`).
- `-v` sets the level to Debug (`internal/logging/logger.go`), which adds the Debug events from section 7 (SEND, RECV, RECORDED, …).

### Batch scripts
All of them take the node IDs as arguments (no hard-coded ports), start the computation on the first node (`compute` in `lib.sh`; any node accepts it), call the REST APIs of nodes that are already running (start them with `run.sh`), print every step and then the matching log lines from `$LOG_DIR/*.log` (only lines written since the step started; a file that appears later is read from its start). `LOG_DIR` is taken from the environment, else from `.env`, else `logs`; with a folder shared by all machines the log checks see every node. Shared helpers are in `scripts/lib.sh` (curl, JSON fields with grep/sed, no jq). `TIMEOUT` (default 600 s) limits every wait. They need bash 4+; `lib.sh` stops with a message on an older one (macOS `/bin/bash` is 3.2: `brew install bash`).

- `scripts/scenario.sh <node>...`: status, `POST /compute` on the first node, `SNAPSHOTS` (default 3) snapshots `PAUSE` (default 2) seconds apart with the next free ID, status again. `N` default 8.
- `scripts/kill_revive.sh <node> <node> <node>...`: computes `N` (default 8) from the first node, takes a snapshot from the first node, kills the third node, waits for `NODE_DOWN` and `ROLLBACK_APPLIED`, revives it, waits for its `JOINED` and for `TERMINATION_DETECTED`, compares the total with the expected one and prints the status of all nodes.
- `scripts/delay_demo.sh <node> <node>...`: sets `send=1000ms` (`DELAY`) on the second node, computes `N` (default 6) from the first node, takes snapshots from the first node until one reports `inChannels > 0` (reads `GET /snapshot/last` from the leader), sets the delay back to 0, waits for termination, checks that no `NODE_DOWN`/`LEADER_DOWN` was logged and prints the reports.
- `scripts/topology_demo.sh <node>...` (the scenario 5 → 1 → 5 with 5 nodes): removes the nodes from the last one to the second, alternating `/leave` and `/kill`, then adds them back in reverse order: `/revive?via=<first>` for a killed node; a node that left (its process ended) is started again with `bin/node -id <id> -join <first>` on the machine of its ID (`start_node` in `lib.sh`): here if the host is a loopback or local address (`is_local_host`), otherwise over ssh without a password (`SSH_USER`, `BatchMode`; in `REMOTE_DIR`, default `~/chandy-lamport`, with `bin/node` and `.env` as in `docs/DEPLOY.md`), and without ssh it stops with instructions. After every step it waits until every live node knows the expected members and a leader, prints every live node's neighbors and leader from `/status`, and runs a computation from the first node (`N` default 5, expected 10) that must end with that total on every live node.
- `scripts/freeze_demo.sh <node> <node>...`: computes `N` (default 8) from the first node, takes a snapshot, freezes the last node's process with `SIGSTOP` for `FREEZE` (default 10) seconds (like a hung machine or a cut network), waits for its `NODE_DOWN` and `ROLLBACK_START`, lets it go on (`SIGCONT`) with its old state, waits for `FENCED` and its `NODE_JOINED`, and checks the total on every node (nothing counted twice). A node that does not run on this machine is found and frozen over ssh on the host of its ID (`node_pid`, `signal_node` in `lib.sh`; ssh without a password, `SSH_USER=<user>` or `FREEZE_SSH=<user>@<host>`); without ssh it stops with instructions. An `EXIT` trap unfreezes the node if the script stops early.
- `scripts/cycle_demo.sh <A> <B> <C>` (three nodes that are each other's neighbors: `topologies/ring3.json`, on VMs `deploy/topology-ring3-3vm.json`): a cycle in the work distribution. B and C get a send delay (`DELAY`, default 300ms), the computation (`N` default 6, 4 solutions) starts on A; the script prints the TASK_SENT/TASK_RECV events of the computation from `LOG_DIR` sorted by `lc` and finds in them a cycle X→Y→Z→X in which each TASK was sent after its sender had received the one before, comparing Lamport times on the same node only (`find_cycle`, `by_lc` in `lib.sh`; the n-th TASK_SENT on a link is its n-th TASK_RECV). The total must be right every time. The neighbor a node asks for work is chosen at random and cannot be set over REST, so the order is not forced: without a cycle it runs another computation, up to `MAX_RUNS` (default 5).
- Log viewer: `web/logviewer/index.html` (Lamport space-time diagram of a run; open files or drop them on it). Behind Caddy (`docker compose --profile viewer up -d viewer`, `deploy/caddy/Caddyfile`, `docs/DEPLOY.md` section 14) it also reads the logs of `LOG_DIR` from `/logs/` (button "Load logs from server", or `/?load`). HTTPS with Caddy's own CA (default) or Let's Encrypt through Cloudflare DNS-01 (`deploy/caddy/Dockerfile`), optional basic auth, security headers, zstd/gzip. The fonts are in `web/logviewer/fonts` (no internet needed).
- `go run ./cmd/lclog logs/*.log` merges the logs in Lamport order; `-check` checks the clock condition (section 7).
- **Short presentation scenarios** `scripts/demo/NN_*.sh`, listed and started by `scripts/demo.sh` (`scripts/demo.sh 08`, `scripts/demo.sh all`): 00 start (cluster check, nodes of `topologies/demo5.json` with `-v` and `STEP_INTERVAL=50ms`, old logs archived), 01 status, 02 start on a non-leader (flood), 03 asking for work, 04 termination detection, 05 snapshot and its invariant, 06 setDelay 1000 ms (boards in a channel), 07 cycle on the triangle, 08 kill, 09 revive, 10 leave, 11 join, 12 kill the leader, 13a topology 5 → 1, 13b 1 → 5, 14 concurrent start, 15 freeze and fencing, 16 broker failure, 17 `lclog -check` and the viewer link, 18 a whole VM down (VMs only), 19 delays on every node, 20 two or all three brokers down (`BROKERS=2|3`), 99 reset. Each answers one FAQ question in at most about 60 s, prints the key log lines with lc and node in colour (`events` in `scripts/demo/lib_demo.sh`) and ends with PASS or FAIL and its time; each expects a healthy system and leaves it healthy (13a leaves 13b to restore). `topologies/demo5.json` and `deploy/topology-3vm.json`: a ring of five with the chord 8081-8083 (a general graph with a triangle).
- Expected totals for N = 1..10: 1, 0, 0, 2, 10, 4, 40, 92, 352, 724.
- A script that stops nodes: not found (only the printed `kill $(cat logs/pids) && rm logs/pids`).

### Topology file format
- A JSON object mapping each node ID to the list of its neighbor IDs (`internal/topology/topology.go`).
- On load it is checked (`topology.go`): every neighbor is a node, edges are symmetric, there are no self-loops and no duplicates, and the graph is connected.
- Example (`topologies/pair.json`):
  ```json
  {
    "127.0.0.1:8081": ["127.0.0.1:8082"],
    "127.0.0.1:8082": ["127.0.0.1:8081"]
  }
  ```
- Files in `topologies/`: `line5.json`, `mesh5.json`, `pair.json`, `ring5.json`, `single.json`, `tree7.json`. They all use `127.0.0.1` with ports from `8081`.
- `README.md` is empty.

## 3. REST API (`internal/api`)

**General**
- Routes are listed in one table, `routes()` in `internal/api/server.go`. `docs/openapi.yaml` describes the same routes; `TestOpenAPIRoutes` fails when they differ, `TestOpenAPIStatusFields` checks the `/status` fields and `TestOpenAPIErrorCodes` the error codes of `writeErr` against the spec.
- Every response is JSON (`server.go`).
- Error format, for every error (`internal/api/errors.go`):
  ```json
  {"error": {"code": "SNAPSHOT_RUNNING", "message": "snapshot already running"}}
  ```
- Error codes (`errors.go`):

  | Code | HTTP status |
  |---|---|
  | `BAD_REQUEST` | 400 |
  | `NODE_STOPPED` | 503 |
  | `COMPUTE_RUNNING` | 409 |
  | `JOINING` | 409 |
  | `SNAPSHOT_RUNNING` | 409 |
  | `SNAPSHOT_OLD` | 409 |
  | `ALREADY_MEMBER` | 409 |
  | `LEAVING` | 409 |
  | `JOIN_TIMEOUT` | 504 |
  | `NO_SNAPSHOT` | 404 |
  | `NOT_KEEPER` | 404 |
  | `KILLED` | 409 |
  | `NOT_KILLED` | 409 |
  | `NOT_FOUND` | 404 |
  | `INTERNAL` | 500 (message "internal error"; details go only to the log) |

- A panic in a handler becomes a 500 response (`internal/api/middleware.go`).
- Every request is logged as `API request` (`middleware.go`).
- `NODE_STOPPED` comes from any endpoint that goes through the event loop (`Do`) after the node has stopped.
- Unknown paths go to the catch-all `/` and get 404 `NOT_FOUND` (`server.go`). An existing path with the wrong method also matches `/`, so it gets 404 too. That follows from Go's ServeMux rules; no test covers it.

**`GET /status`** (`server.go`)
- Returns the node's state plus this node's transport delays. Errors: 503.
- Every field (`internal/node/status.go`, `server.go`):

  | Field | Meaning |
  |---|---|
  | `id` | Node ID. |
  | `neighbors` | Sorted neighbor IDs. |
  | `clock` | Lamport clock. |
  | `n` | Board size. |
  | `pending` | Number of boards waiting. |
  | `solutions` | Solutions found on this node. |
  | `waitingForWork` | A WORK_REQUEST is out, no answer yet. |
  | `snapshotActive` | A snapshot is running here. |
  | `snapshotId` | Running snapshot, 0 if none. |
  | `lastSnapshotId` | Last finished or aborted snapshot. |
  | `leader` | Current leader, `""` during an election. |
  | `isLeader` | This node is the leader. |
  | `members` | Live nodes as this node knows them. |
  | `electing` | ELECTION sent, waiting for OK. |
  | `waitingCoordinator` | Got OK, waiting for COORDINATOR. |
  | `heartbeatInterval` | e.g. `"1s"`. |
  | `failureTimeout` | e.g. `"6s"`. |
  | `electionTimeout` | e.g. `"3s"`. |
  | `graph` | On the leader the whole graph of live nodes; on other nodes only their own entry. |
  | `lastSnapshotAborted` | ID of the last aborted snapshot, 0 if none. |
  | `epoch` | Raised by every rollback. |
  | `lastCompleteSnapshotId` | Set only on the leader and its successor; 0 if none. |
  | `leaving` | The node is leaving. |
  | `joining` | JOIN sent, no JOIN_ACK yet. |
  | `order` | Succession order. |
  | `terminated` | The computation has ended (detected by the leader). |
  | `totalSolutions` | All solutions of the ended computation, 0 before. |
  | `killed` | `POST /kill`: cut off from the other nodes until `/revive`. |
  | `compute` | The newest computation the node knows: `{"clock":17,"node":"<id>","n":8}`, all zero if none (section 6). |
  | `connected` | The transport reaches RabbitMQ (section 5, "Losing the connection"). |
  | `delays` | `{"send":"0s","recv":"0s","jitter":"0s"}` |

**`POST /compute?n=<int>`**, alias **`POST /startWork?n=<int>`** (`server.go`)
- `/startWork` is the name used in the assignment's FAQ: the same handler, parameters and answers (`TestStartWorkAlias`; in `docs/openapi.yaml` both share the components `BoardSize`, `ComputeStarted`, `ComputeBadN`, `ComputeRefused`).
- Works on any node, also during an election.
- Success: 200 `{"started":true,"n":8,"compute":{"clock":17,"node":"<this id>","n":8}}`; `compute` is the ID of the new computation (section 6).
- Errors:
  - 400 if `n` is missing or not a positive integer (`errors.go`);
  - 409 `COMPUTE_RUNNING` if this node still has boards, or knows of a computation that has not terminated (`computeRunning`, `internal/node/compute.go`);
  - 409 `JOINING` while the node waits for its JOIN_ACK;
  - 409 `LEAVING`;
  - 409 `KILLED`;
  - 503.
- On the node: see section 6.

**`POST /snapshot`, `POST /snapshot?id=<int>`** (`server.go`)
- Without `id` the node takes the next free ID (newer than every snapshot it knows).
- Success: 202 `{"snapshot":3,"started":true}`.
- Errors:
  - 400 if `id` is given but not a positive integer;
  - 409 `KILLED`;
  - 409 `SNAPSHOT_RUNNING` if a snapshot runs on this node;
  - 409 `SNAPSHOT_OLD` if `id` ≤ this node's `lastSnapshotId` (`internal/node/snapshot.go`);
  - 503.
- On the node:
  - Saves its state, starts recording all incoming channels and sends MARK to every neighbor (`snapshot.go`).
  - The ID is checked only against this node's own last ID.

**`GET /snapshot/last`** (`server.go`, `internal/node/lastsnapshot.go`)
- On a keeper (the leader or its successor) with a complete snapshot, it returns 200 with:
  - `id`;
  - `epoch`, the epoch the snapshot was taken in;
  - `report` from `collector.Evaluate`: `solutions`, `remaining`, `inChannels`, `total`, `terminated`;
  - `nodes`, one entry per node: `node`, `pending`, `solutions`, `inChannels`.
- 404 `NO_SNAPSHOT` on a keeper with no complete snapshot, none yet or forgotten by a new computation.
- 404 `NOT_KEEPER` on any other node; the message names the leader.
- Keepers copy the snapshot to a new keeper with `KEEPER_SYNC` (`keepersync.go`).

**`POST /setDelay?send=&recv=&jitter=`** (`server.go`)
- Success: 200 `{"send":"200ms","recv":"100ms","jitter":"50ms"}`.
- Errors: 400 for a bad duration, a negative one, or one over the CheckDelays limit. Details are in section 8.

**`POST /join?via=<id>`** (`server.go`)
- Success: 200 `{"joined":true,"via":"10.0.0.5:8081"}`, sent after the JOIN_ACK arrives.
- Errors:
  - 400 if `via` is missing;
  - 409 `ALREADY_MEMBER` if the node knows more than one member;
  - 409 `LEAVING`;
  - 504 `JOIN_TIMEOUT` after `JoinTimeout` = 15 s;
  - 503.
- Details are in section 4.

**`POST /leave`** (`server.go`)
- Success: 202 `{"leaving":true}`.
- Errors: 409 `LEAVING` if the node is already leaving; 503.
- Details are in section 4.

**`POST /kill`** (`server.go`, `internal/node/kill.go`)
- 200 `{"killed":true}`; a second `/kill` gives 409 `KILLED`.
- The process and the REST API keep running. The node stops consuming its queue (`StopConsuming`; the event loop no longer reads the transport), so messages for it stay in the queue on the broker, as for a crashed process or a switched-off machine. It drops every outgoing message (`send`). `step` and `heartbeatTick` (join, election, leave, termination) do nothing. It logs `KILLED`, and `/status` shows `"killed": true`.
- No message is sent to anyone: to the others this is a crash.
- While killed: `/compute`, `/snapshot`, `/join` and `/leave` give 409 `KILLED`.
- The process is stopped with Ctrl+C or its PID.

**`POST /revive?via=<ID>`** (`via` optional)
- 202 `{"revived":true,"via":"..."}`. It does not wait for the JOIN_ACK.
- Like a restarted process: it purges its queue (the waiting messages were for the old incarnation; `QUEUE_PURGED`), consumes again, starts a new incarnation (`inc`), clears the computation, the snapshots, partials, `lastComplete`, the deferred messages, termination, backoff and membership, logs `REVIVED` and joins through `via`. Without `via` it goes through the last leader it knew, else its first former neighbor.
- If that node is dead, JOIN keeps being resent to it. `POST /join?via=<live node>` switches the join to the live node (section 4).
- Errors:
  - 409 `NOT_KILLED`;
  - 400 `BAD_REQUEST` if there is no `via` to use or `via` is the node itself.
- Before failure detection, the leader's `onJoin` removes the node as failed (NODE_DOWN, rollback) and adds it again. After detection it is an ordinary join.

## 4. Join and leave

### Join (`internal/node/join.go`)

**How it starts**
- At startup with `-join <via>`: `Run` calls `startJoin` instead of an election (`node.go`, `join.go`).
- With `POST /join?via=` on a running lone node (`join.go`).
- A join that gets no answer from `via` within `failureTimeout` sends the next JOIN to the next candidate (former members and neighbors of a revived or fenced node, and nodes named in JOIN_REDIRECT): `via` may be dead or gone (`joinTick`).
- `POST /join?via=` on a node that is already joining does not start a second join: it waits for the same JOIN_ACK. With a different `via` the join switches to it (JOIN goes there at once, resends go there too); with the same `via` nothing changes (`join.go`).

**Message flow**
1. The new node X sends `JOIN{Node: via}` to `via` and sets the retry deadline to now + `failureTimeout` (`join.go`). While joining, its leader is `""` (`join.go`).
2. A node that is not the leader answers `JOIN_REDIRECT{Node: its leader}` (`join.go`).
   - X sends JOIN to that leader (`join.go`).
   - If the redirect names no leader (an election is running), X waits `elect.timeout` (3 s) and tries again (`join.go`).
   - A node that is joining itself answers `JOIN_REDIRECT{Joining: true, Node: its via, Members: the nodes it may join through}` (`join.go`, log `JOIN_ANSWERED_JOINING`). X notes it as a joining peer, adds the named nodes to its candidates and sends JOIN to every candidate not asked yet (`JOIN_PEER_JOINING`). A fenced node's candidates are also its former members and neighbors (`fence.go`).
   - **Join deadlock** (after a total split all nodes are fenced and join through each other): once every candidate answered "joining", or after 3 × `failureTimeout` with at least one such answer, the smallest ID among X and the joining peers stops joining, becomes the leader of a new system and tells the peers to join it (`JOIN_DEADLOCK_RESOLVED`); any other node joins through that smallest one (`JOIN_DEADLOCK_WAIT`). Without any "joining" answer X keeps retrying: silence may be a slow or restarting system (`resolveJoin`, `join.go`).
3. The leader handles it (`join.go`):
   - If X is still a member (it restarted before its failure was detected), the leader first removes it as failed and broadcasts NODE_DOWN, which leads to a rollback (`join.go`).
   - Aborts a running snapshot (`join.go`).
   - Adds X to the members and puts it at the end of the succession order (`join.go`).
   - Picks X's neighbors (see below) and adds the edges. It connects itself directly if it is one of them; otherwise it sends `CONNECT{Node: X}` (`join.go`).
   - Sends `JOIN_ACK` with epoch, members, order, graph, X's neighbors, the computation (`compute`), whether it has ended and its total, and the newest snapshot ID (`join.go`). X takes the end at once (`onTerminationAck`), so it accepts a new computation right after joining, and its snapshots get newer IDs than the system's.
   - A second JOIN of the incarnation it already admitted (resent, or sent to several candidates) gets the same JOIN_ACK again and nothing else (`JOIN_REPEATED`); it is not handled as a restart.
   - Logs `NODE_JOINED`.
4. A node that gets CONNECT adds X as a neighbor, aborts its running snapshot and logs `EDGE_ADDED reason=join` (`join.go`).
5. X handles JOIN_ACK (`join.go`):
   - takes over leader, members, order, graph and neighbors;
   - takes the epoch and the computation (`compute`, so also N);
   - does not run an election;
   - logs `JOINED`;
   - then handles the messages it held back.

**Who picks the two neighbors**
- The leader does, in `pickNeighbors` (`join.go`).
- First `via`, if it is a live member and not X itself.
- Then the live members (the leader included) with the fewest neighbors in the leader's graph, smallest ID on a tie, until there are 2. With too few members there are fewer neighbors.

**While joining** (`join.go`)
- TASK, WORK_REQUEST, MARK and SNAPSHOT_RESULT are held back until JOIN_ACK.
- Every other message is dropped (Debug `JOINING, message dropped`).

**Timeouts and constants**
- `JoinTimeout = 15 s`: how long `POST /join` waits (`join.go`).
- JOIN is resent to `via` when there is no answer within `failureTimeout` = 6 s. This is checked on every heartbeat tick, every 1 s (`join.go`, `internal/node/membership.go`).
- After `JOIN_TIMEOUT` the join is not cancelled: `joining` stays set and JOIN keeps being resent to the same `via`, until a `/join` with another `via` (`join.go`).

**Boards and solutions**
- The new node starts with no boards. It takes N from JOIN_ACK if it has no boards (`join.go`).
- It gets work only through its own WORK_REQUESTs (section 6).
- Keepers reject a snapshot taken while members changed (`rollback.go`).

**Errors**
- `ErrAlreadyMember` (409): the node knows more than 1 member (`join.go`).
- `ErrLeaving` (409).
- `ErrJoinTimeout` (504).
- `ErrStopped` (503).
- A second Join while one is running waits for the same ACK (`join.go`).

### Leave (`internal/node/leave.go`)

**Message flow**
1. `POST /leave` → `startLeave` (`leave.go`):
   - sets `leaving`;
   - logs `LEAVE_START`;
   - aborts a running snapshot;
   - picks the heir.
2. Heir = the neighbor with the smallest ID; if there is none, the leader; if the node is alone, none (`leave.go`).
3. Handover: one `TASK{Boards: all pending, Solutions: all solutions, N}` goes to the heir, if there is anything to send. Then the node's pending and solutions are cleared and `WORK_HANDED_OVER` is logged (`leave.go`).
4. Next step depends on the node (`leave.go`):
   - **Alone:** it ends at once.
   - **Leader:** it sends `NODE_LEFT{Node: itself}` to all members, logs `NODE_LEFT … leader=true`, and ends after `failureTimeout`. It sends no LEAVE.
   - **WORK_REQUEST still unanswered:** LEAVE goes out after the answer arrives (`leave.go`) or after `failureTimeout`.
   - **Otherwise:** it sends LEAVE at once.
5. `LEAVE{Node: X}` goes to the heir, or to the leader if there is no heir, and is logged `LEAVE_SENT` (`leave.go`). It goes after the TASK with the boards, so both wait in the heir's queue in this order: the heir has the boards before it learns of the leave. It is resent every `failureTimeout` until LEAVE_ACK (`leave.go`).
6. The heir forwards LEAVE to the leader (`LEAVE_FORWARDED`). During an election it drops it, and the leaving node sends it again later (`leave.go`).
7. The leader (`leave.go`):
   - calls `removeMember(X, failed=false)`;
   - sends `NODE_LEFT{Node: X}` to all other members;
   - answers `LEAVE_ACK` to X.
8. Other nodes remove X on NODE_LEFT. If X was the leader, they start an election, with no rollback (`leave.go`).
9. X logs `LEAVE_ACK` and sets the end time to now + `failureTimeout` (`leave.go`).
10. After that time `Run` logs `LEFT` and returns (`node.go`). The `cmd/node` process then exits.

**Forwarding period** (`leave.go`): from `startLeave` until the end, the leaving node:
- forwards every TASK with boards or solutions to the heir (`TASK_FORWARDED`); a TASK from the heir itself (it leaves too and handed its boards to us) goes to another neighbor, else the leader, so boards never bounce between two leaving nodes;
- passes a LEAVE of a node leaving through it on to the leader (`onLeave`);
- on NODE_DOWN of its heir picks another one (`HEIR_CHANGED`) and sends LEAVE again;
- resends LEAVE (every `failureTimeout` until LEAVE_ACK) to the leader directly, not to the heir, which may be dead or leaving;
- answers WORK_REQUEST with an empty TASK;
- applies a ROLLBACK and then hands everything over again, to a member the ROLLBACK lists: if the heir is not among them (e.g. it was the dead leader), first to a live neighbor, else to the leader (`HEIR_CHANGED reason=rollback`);
- takes the sender of a COORDINATOR as the new leader;
- ignores all other messages (Debug);
- takes no new work in `step` (`app.go`);
- sends no heartbeats (`membership.go`).

**Constants**
- `failureTimeout` = 6 s: retry interval, forwarding period, and the wait for the WORK_REQUEST answer.
- `leaveTick` runs on every heartbeat tick, every 1 s.

**Errors**
- `ErrLeaving` (409) on a second call (`leave.go`).
- `ErrStopped` (503).
- If there is no heir, a forwarded TASK is dropped with the Warn `TASK dropped, no heir` (`leave.go`).

## 5. Removing a node: `removeMember` and `cleanupAfter`

**`removeMember(id, failed)`** (`internal/node/membership.go`), in order:
1. Deletes `id` from the members and from the leader's `lastSeen`.
2. If `failed`, marks `id` as down and logs `NODE_DOWN`. Otherwise it logs `NODE_LEFT`.
3. Calls `repairAfter(id)`.
4. Calls `cleanupAfter(id, failed)`.

**Who calls it with `failed = true`**
- The leader, when `failureTimeout` passes without a heartbeat. It then broadcasts NODE_DOWN (`membership.go`).
- A node getting HEARTBEAT_ACK whose `Down` list contains another member (`membership.go`). If the list contains the node itself and `Members` does not, the node was declared dead: it is fenced (see below).
- A node getting NODE_DOWN (`membership.go`). NODE_DOWN about the node itself is ignored with a Warn.
- An election winner, for each smaller member that did not answer (`internal/node/election.go`).
- A node that saw no HEARTBEAT_ACK for `failureTimeout`, for the old leader (`election.go`).
- The leader, on a JOIN from a node that is still a member (`join.go`).

**Who calls it with `failed = false`**
- The leader on LEAVE (`leave.go`).
- Every node on NODE_LEFT (`leave.go`).

**Graph repair** (`internal/node/repair.go`), computed by the leader
- A node knows only its own neighbors. Only the leader holds the graph: every HEARTBEAT carries the sender's neighbors, and the leader adds the edges it decides itself (join, repair).
- `dropNeighbor(dead)` on every node: if `dead` was a neighbor, it is removed and kept as *lost* (`NEIGHBOR_DOWN`). Lost neighbors go in every HEARTBEAT (`Down`) until the leader repairs them.
- `noteGone(dead)` on the leader: records the nodes that had `dead` as a neighbor (from its graph) and removes `dead` from the graph. Reports of lost neighbors in heartbeats are added (`noteLost`).
- `repairIfNeeded` on the leader after every event, once it has heard a HEARTBEAT from every member since it became the leader: S = the live nodes that lost any of the dead nodes, sorted (all dead nodes in one batch, so a parent and its child dying together do not split a tree). The hub is the smallest ID in S. Logs `REPAIR_START`.
- Every other node of S gets REPAIR with the hub; it adds the hub and sends it CONNECT, so the hub adds the edge too. The hub gets REPAIR last, without a new neighbor. Logs `EDGE_ADDED` (`reason="repair after <dead>"` and `reason="repair"` on the hub), `REPAIR_RECV`.
- A lost neighbor reported after its repair (an older heartbeat, or a node that learned of the failure later) gets REPAIR with the same hub.
- A new leader starts with only its own neighbors and repairs once all members have sent a heartbeat.
- It is the same for failed nodes and nodes that left.

**`cleanupAfter(dead, failed)`** (`repair.go`)
- If this node's WORK_REQUEST was sent to `dead`, it stops waiting for the answer, so the next step asks another neighbor. Logs `WORK_REQUEST lost, will ask another neighbor`.
- Aborts a running snapshot (`SNAPSHOT_ABORTED reason="node <dead> removed"`).
- If the node failed: `markForRollback(dead)`. This sets `needRollback`. If this node knows of no computation (`computeN == 0`), `dead` is also removed from `epochMembers` (`internal/node/rollback.go`).
- If the node left: `dead` is only removed from `epochMembers`. There is no rollback.

**After the event, only for a failure** (`node.go`, `rollback.go`)
- On the leader, `rollbackIfNeeded` → `startRollback` (`rollback.go`):
  - Uses `lastComplete`. Without a usable one (none, or N = 0) it uses `computeN` and an empty snapshot. If that is also 0, it logs `ROLLBACK skipped, no computation`.
  - Work of the dead nodes = their saved boards + the boards in their recorded incoming TASKs + their solutions.
  - New epoch = epoch + 1. The dead nodes' boards are split round-robin over the live members, in sorted order.
  - Sends `ROLLBACK` to every member in sorted order. The leader applies its own copy directly; it alone also takes the dead nodes' solutions.
  - Without a snapshot (`snap.id == 0`), every node clears its state and the leader calls `beginCompute(N)` again.
- Every node in `onRollback` (`rollback.go`):
  - Ignores a ROLLBACK that is not newer than its epoch.
  - Sets the epoch and `epochMembers`, clears the partial snapshots and aborts a running snapshot.
  - Replaces its state with its saved part, plus the boards and solutions from TASKs in its recorded channels, plus the assigned boards.
  - Stops waiting for work.
  - Logs `ROLLBACK_APPLIED`.
  - Handles the messages it deferred.
- Epoch filter (`rollback.go`): TASK, WORK_REQUEST, MARK and SNAPSHOT_RESULT from an older epoch are dropped (Debug `STALE_EPOCH`). From a newer epoch they wait for the ROLLBACK (Debug `EPOCH_DEFERRED`).
- `mem.down`: every message from a node this node declared dead is dropped (`DEAD_NODE_MESSAGE dropped`), except JOIN; the leader answers it with FENCED (below). A node is taken off the down list when it joins again (`addMember`).

**Fencing a node that was declared dead** (`internal/node/fence.go`)
- A node cut off for longer than the failure timeout (network, broker, frozen process) is declared dead and its work goes to the others (rollback), but it still has its old state. Going on with it would count work twice and could make two leaders.
- The first node that knows it is dead and hears from it fences it: the leader answers its HEARTBEAT, ELECTION, COORDINATOR or any other message with `FENCED` (at most once per heartbeat interval per node; logs `FENCED_SENT`). A HEARTBEAT_ACK that lists the node in `Down` but not in `Members`, and a ROLLBACK whose `Members` lack it, prove the same.
- The fenced node restarts like a revived one: new incarnation, `QUEUE_PURGED`, clears its state, joins through the node that fenced it (else the last leader or a former neighbor); logs `FENCED` (reason, via, inc). A joining or killed node ignores FENCED.
- A node that was cut off only briefly (no NODE_DOWN) goes on: the messages waited in its queue.
- **Lone leader** (`probeDead`): a leader cut off without its transport noticing (all its messages lost, e.g. a starved process) declares every member dead and is left alone, while the others elect a new leader and declare it dead. Alone it sends nothing and the others drop its messages, so this would never heal. Therefore a leader that is alone but has nodes in its down list sends them COORDINATOR once per failure timeout (`LONE_LEADER_PROBE`); a leader among them fences it and it joins again (`TestLoneLeaderRejoins`). Two lone leaders that probe each other: only the one first in the succession order fences the other. FENCED is accepted also from a node in the down list (it is the others' verdict on this node), and a restart forgets the dead incarnations it knew (`deadInc`), so the JOIN_ACK of the leader it once declared dead is not dropped.
- A restarted process with `-topology` (instead of `-join`) is fenced the same way when the others know it is dead; it joins at the end of the succession order, so an old leader that comes back does not take the leadership back (`TestOldLeaderRestarts`).

**Losing the connection** (`checkTransport`, `fence.go`)
- On every heartbeat tick the node asks the transport whether it is connected. When not: `TRANSPORT_DOWN`, and until it is back the node does no failure detection, elections, joins, termination work or work requests (it still processes its own boards): silence then says nothing about the others. What it sends meanwhile (e.g. a TASK answering an earlier WORK_REQUEST) waits in the transport's outgoing buffer, so no boards are lost in a short cut (`TestShortCutOff`).
- Back: `TRANSPORT_UP outage=…`; every timeout starts again (`lastAck`, `lastSeen`, election and join deadlines), and a leader sends COORDINATOR to all members again (`LEADER_ANNOUNCED`). If a new leader was elected meanwhile, it fences the old one.

**Incarnations and duplicates** (`fence.go`, `node.go`)
- Every message carries `inc` (the sender's incarnation: its creation time in ns, new after revive or fencing) and `seq` (1, 2, … per incarnation).
- Messages of one sender arrive in order, so a message not newer than the last one from its sender is dropped: same `inc` and `seq` ≤ last → `DUPLICATE, message dropped` (Warn; RabbitMQ delivered it again after a lost ack); smaller `inc` → `OLD_INCARNATION, message dropped` (Debug). Messages without `inc` (collector, tests) are not checked.
- Dead incarnations: when a node is declared dead, every node remembers the dead incarnation (`deadInc`): the one NODE_DOWN carries (`DeadInc`), for a node that went silent the incarnation of its last message other than JOIN (`silentInc`: a JOIN may already come from the new incarnation of a node revived before its failure was noticed), or 0 (unknown) for a node listed dead in a HEARTBEAT_ACK. Never simply the last one heard when the news comes from the leader: a node revived before its failure was noticed may already have sent from its new incarnation, which must not be marked dead (`removeMember`, `membership.go`). Messages of that incarnation or an older one are dropped for good (`DEAD_INCARNATION, message dropped`), also after the node joined again in a new incarnation: e.g. a COORDINATOR it sent just before it was fenced must not make it the leader again. While the node is still dead, such a message goes to the leader's fencing (above) instead. On a JOIN from a member (restarted before its failure was detected), the dead incarnation is the one before the JOIN's.
- A process started with `-join` purges its queue before it consumes (it may be the restart of a crashed node).

## 6. Computation

**Starting it** (`internal/node/compute.go`)
- `POST /compute?n=N` → `startCompute` on any node. No leader is involved:
  - `ErrKilled`, `ErrJoining` (waiting for JOIN_ACK), `ErrLeaving`, or `ErrComputeRunning` if this node has boards or knows of a computation that has not terminated (`computeRunning`).
  - The computation gets an ID, the Lamport timestamp of its start: `Compute{Clock: lc of the start, Node: this node, N}` (`transport.Compute`). IDs are ordered by `Clock`, then `Node` (`Compare`); the zero value means none.
  - The origin logs `COMPUTE_START` (lc = the ID's clock, n, compute) first; `adoptCompute` then makes it the node's computation and sends `COMPUTE_START` to every neighbor (`COMPUTE_ADOPTED`); `beginCompute` puts the empty board into `Pending`, forgets the kept snapshots and, after a termination, resumes. The rollback restart calls `beginCompute` on the leader, with the same ID, and logs `COMPUTE_RESTARTED`.
- `cmd/node -compute N` does the same at startup (`cmd/node/main.go`).

**How the other nodes learn of it**
- COMPUTE_START is flooded along the edges: a node that gets a newer computation than its own takes it over (`adoptCompute`) and passes COMPUTE_START on to its other neighbors; the same or an older one is ignored. So it reaches every node within the graph's diameter of hops, without the leader.
- Every TASK, WORK_REQUEST, SNAPSHOT_RESULT and KEEPER_SYNC carries the sender's computation (`computeCurrent`): a newer one is taken over at once, an older one is dropped (Debug `STALE_COMPUTE`). An old WORK_REQUEST gets an empty TASK with the newer computation, so its sender learns of it; an old TASK still ends the wait for work. MARK carries it too but is not filtered (below).
- HEARTBEAT, HEARTBEAT_ACK, JOIN_ACK and ROLLBACK carry it too (`noteCompute`, `onJoinAck`, `onRollback`): a node that missed the flood (e.g. joined meanwhile) learns of it within a heartbeat. The leader stores only HEARTBEAT reports of its own computation (`noteReport`), and a HEARTBEAT_ACK's `Terminated` counts only for the same computation (`onTerminationAck`).
- Taking over a newer computation (`adoptCompute`): the node drops the state of the older one (boards, solutions, snapshots, reports), stops waiting for work and, if terminated, resumes (`COMPUTATION_RESUMED`). A leaving node only passes COMPUTE_START on. A running snapshot is not aborted but moved to the new computation (`snapshotForNewCompute`, `SNAPSHOT_MOVED to the new computation`): the node saved its state before it knew of the new computation, so it held none of its boards then; its saved state becomes empty (also N 0) and only messages of the new computation stay in its recorded channels. If every part is like that, the snapshot predates the computation: it neither ends it nor is a state to roll back to (a rollback then starts the computation again). The snapshot stays a consistent cut and can complete. A SNAPSHOT_RESULT carries the computation of the saved state.
- Work: every idle node that is not terminated asks a random neighbor for work (WORK_REQUEST), so the boards spread from the origin by work stealing, one hop per answered request (backoff up to 4 s on idle nodes, see Steps).

**Why the Lamport clock** (section 7 has the log side)
- A node starts a computation only when it knows of none running, so after it has seen the end of the previous one. The new start happened after that end, so its timestamp is larger (clock condition). "Keep the newest" therefore never goes back to an ended computation, e.g. when a late COMPUTE_START arrives.
- Two nodes may start at the same time, each unaware of the other. Their timestamps are then unrelated, but `(Clock, Node)` is a total order that every node computes the same way: all nodes keep the one with the larger timestamp and drop the other, without asking anyone (`TestConcurrentCompute`). The origin of the older one logs `COMPUTE_ADOPTED` with `old=` its own.

**Steps** (`app.go`): every `defaultStepInterval` = 500 ms (`node.go`):
- If the node has boards, it processes one: it takes the last board (the stack top). A full board counts as a solution (`SOLUTION`). Otherwise its valid children are pushed back (`app.go`).
- If it has no boards, no WORK_REQUEST is out, the computation has not terminated and the backoff allows it, it sends `WORK_REQUEST` to a random neighbor.
- Backoff: after an empty TASK the next WORK_REQUEST waits one step, doubling up to 8 steps (500 ms → 4 s). A TASK with boards and every change of the terminated flag reset it.

**Sharing work**
- On WORK_REQUEST (`app.go`):
  - With fewer than 2 boards, or while leaving, it answers with an empty `TASK{N}`.
  - Otherwise it sends the first half (`Pending[:len/2]`, the oldest boards) as `TASK{N, Boards}` and logs `TASK_SENT`.
- On TASK (`app.go`):
  - Stops waiting for work and remembers N.
  - Adds `Solutions` (non-zero only in a leave handover).
  - Appends the boards and logs `TASK_RECV`.
- A WORK_REQUEST has no timeout. Only the removal of the asked node ends the wait (section 5).

**Termination detection** (`internal/node/termination.go`)
- Every HEARTBEAT carries the sender's `Pending` and `Processed` counters and its computation.
- The leader keeps the last two reports per member. When every member reported Pending 0 with unchanged Processed twice in a row, the leader is idle itself, no snapshot is running and at least `terminationCheckBeats (2) × heartbeat` = 2 s passed since the last one, it starts a snapshot (`SNAPSHOT_START … auto=true`).
- When that snapshot becomes the last complete one and has no boards at the nodes or in the channels, the leader logs `TERMINATION_DETECTED` (lc, snapshot, epoch, solutions). A new leader checks its last complete snapshot right after the election.
- The leader sends a HEARTBEAT_ACK to every member at once, and from then on every HEARTBEAT_ACK carries `Terminated`, the total and the computation; the other nodes log `COMPUTATION_TERMINATED`. A terminated node sends no WORK_REQUEST. `/status` shows `terminated` and `totalSolutions`.
- A new computation (a newer `compute` in any message, `/compute` on this node) logs `COMPUTATION_RESUMED`: the node resets its counters and forgets the snapshots of the ended computation, so a failure never rolls back into it.

**Limitations**
- The origin dies before its COMPUTE_START left (a few ms after `/compute`): nobody knows of the computation, it is lost although `/compute` answered 200. Repeat `/compute`. Once one neighbor has it, the flood and the heartbeats spread it, and a rollback can restart it.
- Lamport timestamps order computations but cannot tell whether two of them were concurrent (that would need vector clocks). The system does not need to: it only needs every node to pick the same one.

**Collector process** (`cmd/collector/main.go`)
- Groups `SNAPSHOT_RESULT`s by snapshot ID.
- The node list to wait for comes from the first result's `Members`. Without members it uses `-topology`; failing that, the `-nodes` count.
- Once all results are in, it logs `SNAPSHOT_REPORT` and `computation finished` or `computation running`.
- Every 1 s it checks pending snapshots. A snapshot older than `-timeout` (30 s) is dropped with `SNAPSHOT_TIMEOUT`.
- A duplicate result is logged with a Warn and overwrites the previous one (`main.go`).

**Evaluation** (`collector.Evaluate`, `collector.go`): every field of `Report`:

| Field | Meaning |
|---|---|
| `SnapshotID` | The snapshot ID. |
| `Nodes` | Number of results. |
| `Solutions` | Sum of the nodes' saved solutions + `Solutions` of the recorded channel messages. |
| `Remaining` | Saved pending boards + boards in the recorded channel messages. |
| `InChannels` | The part of `Remaining` that was in channels. |
| `Total` | `Solutions` + for every remaining board `queens.CountSolutions(board, N)`. The collector solves the remaining boards itself. |
| `Terminated` | `Remaining == 0`. |

- `SNAPSHOT_REPORT` also logs `epoch`, the epoch of the first result, and `compute`, the computation of the results (`cmd/collector/main.go`). Results are grouped by snapshot ID and computation: a part sent by a node that saved its state before it learnt of a new computation is not added to that computation's parts.

**Keepers** (`rollback.go`)
- Every node also sends its result to the first 2 members of the succession order: the leader and its successor.
- A keeper stores a snapshot as `lastComplete` only if all of these hold:
  - all members named in the first result have sent their part;
  - no member of `epochMembers` is missing (`SNAPSHOT_REJECTED, members died before the rollback`);
  - the members equal the keeper's current members, and all results named the same members (`SNAPSHOT_REJECTED, members changed`).
- A partial snapshot is dropped after `partialTimeoutFactor (3) × failureTimeout` = 18 s.
- `GET /snapshot/last` returns `lastComplete` on a keeper (see section 3).

**Keeper replication** (`internal/node/keepersync.go`)
- The leader remembers which nodes hold its `lastComplete` (the keepers when it became complete).
- After every event and right after it became leader, the leader checks the current pair of keepers. A keeper that does not hold `lastComplete` gets a copy: `KEEPER_SYNC{SnapshotID, Epoch, Members = the pair, Parts}`; logs `KEEPER_SYNC_SENT`.
- The receiver stores it as `lastComplete` if the ID is newer than its own and it is a keeper now, in its own view or in the leader's (`Members`): logs `KEEPER_SYNC_RECV`, otherwise `KEEPER_SYNC ignored`.
- So two failures in a row (the leader, then the new leader; or the successor, then the leader) without a new snapshot still roll back to the last complete snapshot instead of restarting the computation.

## 7. Logs

**Where**
- File: `<log dir>/<id>.log`, with every `:` in the ID replaced by `_`, e.g. `logs/127.0.0.1_8081.log` (`internal/logging/logger.go`, `TestNewWritesToDir`).
- The log dir is `-log-dir`, else `LOG_DIR`, else `logs` (`logging.DirFromEnv`); a relative path is relative to the process's working directory. It is created if missing. The file is opened in append mode.
- The collector writes to `<log dir>/collector.log` (ID `collector`).
- Every node writes only its own file, so the log dir can be a folder shared by several machines (e.g. a UTM shared directory): the logs of all nodes are then in one place for the scripts and `cmd/lclog` (`docs/DEPLOY.md`, section 3).
- Every line also goes to stdout (`logger.go`).

**Level**
- Info by default; Debug with `-v` (`logger.go`).

**Line format**
- slog TextHandler: `time=… level=… msg=… node=<id> key=value …` (`logger.go`).
- Example:
  ```
  time=2026-12-05T15:16:46.967+01:00 level=INFO msg=START node=127.0.0.1:8081 lc=1 neighbors="[127.0.0.1:8082 127.0.0.1:8083]"
  ```
- `lc` is the Lamport clock (`internal/logging/clock.go`). Lines marked "no lc" in the tables do not have it.

**The Lamport clock in the logs** (`internal/logging/clock.go`, `cmd/lclog`)
- Every node ticks its clock for each local event it logs and for each message it sends (the message carries the time in `clock`); on receipt the clock becomes `max(own, received) + 1` (`Update`, in `handle`, before the message is handled). Duplicates and messages of an old incarnation are dropped before that.
- So lc(RECV) > lc(SEND) for every message (Lamport's clock condition), and sorting the lines of all nodes by `(lc, node)` gives one order of the whole run that is consistent with causality: an event that happened before another (earlier on the same node, or the sending of a message before its receipt, or a chain of these) comes first. Lines whose order has no such chain were concurrent; their order means nothing. The wall-clock `time` of different machines cannot be compared this way.
- `go run ./cmd/lclog [-match REGEX] logs/*.log` prints that merged order (lc, node, line without the time). `-check` pairs every RECV with its SEND by `(from, inc, seq)` and reports every message with lc(RECV) ≤ lc(SEND) (exit 1); it needs the logs of nodes run with `-v`. `TestLamportClockCondition` checks the same on a run with a computation, snapshots and a failure.
- The clock also orders the computations (section 6).

**Exceptions**
- On a node, `connecting to RabbitMQ` and the first `RABBITMQ_CONNECTED` have no `lc`: they are logged before the node and its Lamport clock exist (the transport is created first). The transport's later lines have `lc` (`SetClock`, `internal/transport/rabbit.go`). The collector creates its clock first, so all its lines have `lc`.
- Under `run.sh`, stderr goes to `logs/<id>.err`.

### Node events

| msg | Level | Fields | Where |
|---|---|---|---|
| ID_NOT_LOCAL | Warn | no lc, id, reason | cmd/node/main.go, idcheck.go |
| cannot list the network interfaces, ID not checked | Warn | no lc, err | cmd/node/main.go |
| connecting to RabbitMQ | Info | no lc, urls (redacted), queueType | cmd/node/main.go |
| RABBITMQ_CONNECTED | Info | lc (none at startup), broker (1-based), of | transport/rabbit.go |
| RABBITMQ_DISCONNECTED | Warn | lc, err | transport/rabbit.go |
| RabbitMQ reconnect failed | Warn | lc, err, retryIn | transport/rabbit.go |
| RabbitMQ consume failed | Error | lc, err | transport/rabbit.go |
| RABBITMQ_BUFFER_FLUSHED | Info | lc, messages | transport/rabbit.go |
| RabbitMQ outgoing buffer full, oldest message dropped | Warn | lc | transport/rabbit.go |
| RabbitMQ outgoing buffer not flushed | Warn | lc, err, left | transport/rabbit.go |
| API listening | Info | lc, addr | cmd/node/main.go |
| API failed | Error | lc, err | cmd/node/main.go |
| API shutdown | Warn | lc, err | cmd/node/main.go |
| compute not started | Warn | lc, err | cmd/node/main.go |
| API request | Info | lc, method, path, status, duration | internal/api/middleware.go |
| API panic | Error | lc, method, path, panic | internal/api/middleware.go |
| API internal error | Error | lc, err | internal/api/errors.go |
| DELAY_SET | Info | lc, oldSend, oldRecv, oldJitter, send, recv, jitter | internal/api/server.go |
| START | Info | lc, neighbors, heartbeat, failureTimeout, electionTimeout, step | node.go |
| STOP | Info | lc | node.go |
| STOP transport closed | Error | lc | node.go |
| LEFT | Info | lc | node.go |
| SEND | Debug | lc, to, type, inc, seq | node.go |
| SEND failed | Error (Debug while disconnected) | lc, to, type, seq, err | node.go |
| RECV | Debug | lc, from, type, inc, seq | node.go |
| DUPLICATE, message dropped | Warn | lc, from, type, seq, last | fence.go |
| OLD_INCARNATION, message dropped | Debug | lc, from, type, inc, current | fence.go |
| DEAD_INCARNATION, message dropped | Debug | lc, from, type, inc | fence.go |
| QUEUE_PURGED | Info | lc | fence.go |
| PURGE failed | Warn | lc, err | fence.go |
| TRANSPORT_DOWN | Warn | lc, leader | fence.go |
| TRANSPORT_UP | Warn | lc, outage | fence.go |
| LEADER_ANNOUNCED | Info | lc, members | fence.go |
| DEAD_NODE_MESSAGE dropped | Info | lc, from, type | fence.go |
| FENCED_SENT | Warn | lc, to | fence.go |
| FENCED | Warn | lc, reason, via, inc | fence.go |
| LONE_LEADER_PROBE | Info | lc, to | fence.go |
| unknown message type | Warn | lc, from, type | node.go |
| COMPUTE_START | Info | lc, n, compute | compute.go |
| COMPUTE_START refused, computation in progress | Warn | lc, pending, compute | compute.go |
| COMPUTE_ADOPTED | Info | lc, compute, old, from ("" on the origin) | compute.go |
| COMPUTE_START ignored, not newer | Debug | lc, from, compute, current | compute.go |
| STALE_COMPUTE | Debug | lc, from, type, compute, current | compute.go |
| SNAPSHOT_MOVED to the new computation | Info | lc, snapshot, compute | compute.go |
| SOLUTION | Info | lc, board, total | app.go |
| WORK_REQUEST ignored, sender is down | Warn | lc, from | app.go |
| TASK_SENT | Info | lc, to, count | app.go |
| TASK_RECV | Info | lc, from, count, solutions | app.go |
| SNAPSHOT_START | Info | lc, snapshot, auto | snapshot.go |
| SNAPSHOT_START refused, snapshot running | Warn | lc, snapshot | snapshot.go |
| SNAPSHOT_START refused, old ID | Warn | lc, snapshot, last | snapshot.go |
| STATE_SAVED | Info | lc, snapshot, pending, solutions, created, processed | snapshot.go |
| MARK_SENT | Info | lc, snapshot, to | snapshot.go |
| MARK_RECV | Info | lc, snapshot, from, first (and recorded when first=false) | snapshot.go |
| MARK ignored, not a neighbor | Warn | lc, snapshot, from | snapshot.go |
| MARK ignored, old snapshot | Warn | lc, snapshot, from | snapshot.go |
| MARK ignored | Warn | lc, snapshot, running, from | snapshot.go |
| RECORDED | Debug | lc, snapshot, channel, type | snapshot.go |
| SNAPSHOT_DONE | Info | lc, snapshot | snapshot.go |
| SNAPSHOT_ABORTED | Info | lc, snapshot, reason | snapshot.go |
| SNAPSHOT_COMPLETE | Info | lc, snapshot, nodes, epoch | rollback.go |
| SNAPSHOT_REJECTED, members died before the rollback | Warn | lc, snapshot, missing | rollback.go |
| SNAPSHOT_REJECTED, members changed | Warn | lc, snapshot, snapshotMembers, members | rollback.go |
| SNAPSHOT_INCOMPLETE dropped | Info | lc, snapshot, missing | rollback.go |
| STALE_EPOCH | Debug | lc, from, type, epoch, current | rollback.go |
| ROLLBACK of an older computation, state kept | Info | lc, epoch, compute, current | rollback.go |
| EPOCH_DEFERRED | Debug | lc, from, type, epoch, current | rollback.go |
| ROLLBACK skipped, no computation | Info | lc | rollback.go |
| ROLLBACK_START | Info | lc, epoch, snapshot, dead, boards, solutions, members | rollback.go |
| ROLLBACK ignored, old epoch | Info | lc, epoch, current, from | rollback.go |
| ROLLBACK_APPLIED | Info | lc, epoch, snapshot, pending, solutions, assigned | rollback.go |
| ELECTION_START | Info | lc, asking | election.go |
| ELECTION_SENT | Debug | lc, to | election.go |
| LEADER_ELECTED | Info | lc, leader, members | election.go |
| COORDINATOR timeout, new election | Info | lc | election.go |
| OK_RECV | Info | lc, from | election.go |
| COORDINATOR_RECV | Info | lc, from | election.go |
| LEADER_CHANGED | Info | lc, leader, old | election.go |
| LEADER_CHANGED | Info | lc, leader | membership.go |
| LEADER_DOWN | Info | lc, leader |
| TERMINATION_DETECTED | Info | lc, snapshot, epoch, solutions | termination.go |
| COMPUTATION_TERMINATED | Info | lc, solutions | termination.go |
| COMPUTATION_RESUMED | Info | lc, node / from / leader | termination.go |
| KILLED | Info | lc, leader, neighbors | kill.go |
| KILLED, message dropped | Debug | lc, dir (out), type | kill.go |
| KILL stop consuming failed | Error | lc, err | kill.go |
| REVIVED | Info | lc, via, inc | kill.go |
| KEEPER_SYNC_SENT | Info | lc, to, snapshot, epoch | keepersync.go |
| KEEPER_SYNC_RECV | Info | lc, from, snapshot, epoch, nodes | keepersync.go |
| KEEPER_SYNC ignored | Info | lc, from, snapshot, own, keeper | keepersync.go | election.go |
| NODE_DOWN / NODE_LEFT | Info | lc, node, members | membership.go |
| NODE_LEFT (leaving leader about itself) | Info | lc, node, leader=true | leave.go |
| NODE_UP | Info | lc, node, members | membership.go |
| HEARTBEAT ignored, not the leader | Warn | lc, from, leader | membership.go |
| NODE_DOWN about myself ignored | Warn | lc, from | membership.go |
| NEIGHBOR_DOWN | Info | lc, node | repair.go |
| EDGE_ADDED | Info | lc, with, reason, hub | repair.go |
| EDGE_ADDED | Info | lc, with, reason=join | join.go |
| TOPOLOGY | Info | lc, neighbors | repair.go |
| WORK_REQUEST lost, will ask another neighbor | Info | lc, to | repair.go |
| JOIN_SENT | Info | lc, to, via | join.go |
| JOINING, message dropped | Debug | lc, from, type | join.go |
| JOIN retry later, election running | Info | lc, via | join.go |
| NODE_JOINED | Info | lc, node, neighbors, members | join.go |
| JOINED | Info | lc, leader, neighbors, epoch, compute | join.go |
| LEAVE_START | Info | lc, neighbors, leader | leave.go |
| WORK_HANDED_OVER | Info | lc, to, boards, solutions | leave.go |
| TASK_FORWARDED | Info | lc, from, to, boards, solutions | leave.go |
| TASK dropped, no heir | Warn | lc, from, boards | leave.go |
| LEAVE_ACK | Info | lc, from | leave.go |
| LEAVING, message ignored | Debug | lc, from, type | leave.go |
| delayed send failed | Error | lc, to, type, err | transport/delay.go |
| delay transport closed, dropped unsent messages | Warn | lc, count | transport/delay.go |
| dropping malformed message | Warn | lc, err, body | transport/rabbit.go |

### Collector events (`cmd/collector/main.go`)

| msg | Level | Fields | Line |
|---|---|---|---|
| connecting to RabbitMQ | Info | lc (the collector's first event), urls (redacted), queueType | 93 |
| COLLECTOR_START | Info | lc, nodes | 114 |
| unexpected message | Warn | lc, from, type | 123 |
| duplicate result | Warn | lc, snapshot, node | 139 |
| RESULT_RECV | Debug | lc, snapshot, node, have, want | 142 |
| SNAPSHOT_TIMEOUT | Warn | lc, snapshot, have, missing | 154 |
| COLLECTOR_STOP | Info | lc | 160 |
| SNAPSHOT_REPORT | Info | lc, snapshot, epoch, compute, nodes, solutions, remaining, inChannels, total, terminated | 168 |
| computation finished | Info | lc, snapshot, solutions | 172 |
| computation running | Info | lc, snapshot, found, expectedTotal | 174 |

## 8. Delays

**`POST /setDelay`**
- Query parameters `send`, `recv` and `jitter`, each a Go duration such as `200ms`.
- A missing parameter keeps its current value. Invalid, negative or over the CheckDelays limit of the node's timing → 400, and nothing changes (`internal/api/errors.go`, `server.go`). The same limit is checked for the startup flags `-send-delay`, `-recv-delay`, `-jitter`.
- A demo with one node delayed by 1000 ms works: `POST /setDelay?send=1000ms` (see `scripts/delay_demo.sh`).
- Applies only to this node's transport (`DelayTransport`), which `cmd/node` always wraps around RabbitMQ (`cmd/node/main.go`).
- The response and `/status` show the values as strings.

**What each value does**
- `send` delays every outgoing message, `recv` every incoming one (`internal/transport/delay.go`).
- `jitter` adds a random `[0, jitter)` separately to each of them (`delay.go`).
- It applies to all messages: heartbeats, election, collector results.
- Each message gets its own due time, never earlier than the previous message to the same receiver, so FIFO order is kept (`delay.go`).

**CheckDelays rule** (`Timing.CheckDelays`, `internal/node/timing.go`)
- With `d = send + recv + jitter`, both of these must hold with the node's current timing, so `d < min(electionTimeout / 2, (failureTimeout − heartbeat) / 2)`; with the defaults `d < 1.5 s`:
  - `2 × d < electionTimeout`;
  - `heartbeatInterval + 2 × d < failureTimeout`.
- Checked both by `/setDelay` and by the startup flags (`cmd/node/main.go`). Tests: `TestCheckDelays`, `TestCheckDelaysOtherTiming`, API `TestSetDelayLimitOtherTiming`.
- **Delays of 2 s:** start every node with `-failure-timeout 10s -election-timeout 6s` (limit 3 s: 2 s delay plus up to 1 s of `recv` and `jitter`). Failures are then detected after 10 s instead of 6 s.

**Defaults**
- All 0: the flags default to `0` and `NewDelay` starts with no delays.

**Timing** (`internal/node/timing.go`, `cmd/node/timing.go`)

| Value | Default | Set by |
|---|---|---|
| heartbeat interval | 1 s | `-heartbeat`, env `HEARTBEAT_INTERVAL` |
| failure timeout | 6 s | `-failure-timeout`, env `FAILURE_TIMEOUT` |
| election timeout | 3 s | `-election-timeout`, env `ELECTION_TIMEOUT` |
| step interval | 500 ms | `-step-interval`, env `STEP_INTERVAL` (any value per node; it is not part of the timing that must match) |

- A flag overrides the environment variable; the variables are Go durations such as `10s`.
- `Timing.Validate` rejects at startup: heartbeat ≤ 0, failure timeout < 2 × heartbeat, election timeout ≤ 0 or ≥ failure timeout.
- **All nodes must use the same values.** The leader declares a node dead after its own failure timeout, a node declares the leader dead after its own, and elections and joins wait by them; different values cause false failure detections and elections. Nothing checks it across nodes: compare the `START` log line (it logs the three values) or `/status` (`heartbeatInterval`, `failureTimeout`, `electionTimeout`) of every node.
- The keepers drop an incomplete snapshot after 3 × failure timeout, and a JOIN is sent again every failure timeout; both scale with it. `POST /join` still waits at most 15 s (`JoinTimeout`).

## 9. Tests

**Running them**
- `go test ./...`
- With the race detector: `go test -race ./...`. It needs cgo, so a C compiler (gcc).
- CI runs `gofmt -l cmd internal` (must print nothing), `go vet ./...` and `go test -race -count=3 ./...` (`.gitlab-ci.yml`).
- One test: `go test -run TestRollback ./internal/node`.
- `go test ./...` needs no RabbitMQ: the tests use the in-memory transport (`internal/transport/memory.go`), some with `DelayTransport`. The RabbitMQ integration tests are skipped unless `AMQP_URL` is set.
- **RabbitMQ integration tests:** `scripts/test_rabbit.sh` (loads `.env` when `AMQP_URL` is not exported; extra arguments go to `go test`, e.g. `scripts/test_rabbit.sh -race`). Needs a running broker (`docker compose up -d`). They create queues `node.itest-*` and delete them at the end.
- Node tests use heartbeat 10 ms, failure timeout 60 ms, election 40 ms (`internal/node/membership_test.go`) and a step of 1 ms. `TestSlowNode` uses the real timing (1 s, 6 s, 3 s).
- Packages without tests: `internal/logging`, `internal/collector`, `cmd/collector`, `cmd/gentopo`, `cmd/lclog`. `rabbit.go` is covered only by the integration tests, run with `scripts/test_rabbit.sh` (also against the VM cluster: `AMQP_URL` of `.vm/env.vm1`).

**Test files**

`internal/api/server_test.go`: every endpoint's success and error codes.
- TestStatus, TestStatusHasDelays;
- TestCompute: 400 and 409; TestComputeOnAnyNode: `POST /compute` on a joined node that is not the leader answers 200 with its timestamp, the computation reaches the leader (which then refuses a second one), 92 on both; TestComputeWithoutLeader: 200 during the election at start, 409 `JOINING` on a joining node;
- TestSnapshot, TestSnapshotOld (also the next free ID without `id`);
- TestLastSnapshot (keepers answer 200 with total 92, another node NOT_KEEPER naming the leader, NO_SNAPSHOT after a new computation), TestLastSnapshotNone;
- TestKillRevive (409 KILLED / NOT_KILLED, killed in /status, revive via the former neighbor or the given via), TestReviveNoVia (400);
- TestJoin: 400 and ALREADY_MEMBER;
- TestJoinTimeout: 504;
- TestLeave: 202, then 409;
- TestNotFound, TestNodeStopped (503);
- TestPanicRecovered: 500, and the server keeps working;
- TestSetDelay, TestSetDelayBadInput (a bad request changes nothing), TestSetDelayLimit (1499 ms passes, 1500 ms is rejected).

`internal/api/openapi_test.go`: TestOpenAPIRoutes (routes of `server.go` = paths of `docs/openapi.yaml`), TestOpenAPIStatusFields (`/status` fields = the Status schema), TestOpenAPIErrorCodes (codes in `errors.go` = the Error enum).

`internal/node/`:

| File | What it checks |
|---|---|
| `app_test.go` | `processTask` (children, last board, solution, whole tree = 92 for N = 8); `onWorkRequest` (gives the first half; empty TASK with < 2 boards); `onTask`. |
| `compute_test.go` | TestDistributedCompute: 5 nodes with random delays find 92 solutions (started on the leader A). |
| `compute_any_test.go` | TestComputeSpreadsByFlood: with real timing and no steps, a computation started on n3 (not the leader) is on every node within half a heartbeat. TestComputeOnAnyNode (ring5, mesh5): started on n3, 92, a second start on n1 is refused. TestConcurrentCompute: n1 and n3 start at the same time with COMPUTE_START dropped; all nodes end with the larger timestamp (learned from TASK, WORK_REQUEST, heartbeats), the origin of the other one switched, 92. TestComputeWithoutLeader: started right after the leader died, 92. TestComputeLeaderDiesBeforeSnapshot: the leader dies 2 s after the start, its successor got no boards and knows the computation only from COMPUTE_START; it restarts it (rollback to snapshot 0), 92. |
| `fence_test.go` | TestKillLeavesQueue: messages for a killed node wait in its queue; revived, it purges them and joins. TestCutOff (ring5, mesh5; a node and the leader): cut off the network (`Memory.Disconnect`) until the others rolled back, then back: `TRANSPORT_UP`, `FENCED`, joins again without another rollback, 92 (nothing counted twice; without fencing the test ends with two leaders or a broken graph). TestShortCutOff: a cut of a third of the failure timeout changes nothing (messages sent meanwhile wait, no boards are lost). TestDuplicateDropped: a duplicate and a message of an older incarnation are dropped. TestLoneLeaderRejoins: the leader n1 loses all its messages until it is alone and the others follow n2; afterwards it probes, is fenced and joins n2's system. |
| `clock_test.go` | TestLamportClockCondition: on a run with a computation, snapshots and a failure, lc(RECV) > lc(SEND) for every message. |
| `delay_test.go` | TestSnapshotsWithDelays: Ring(5) with DelayTransport; snapshots catch boards in channels and count 92. TestCheckDelays: just under 1.5 s passes, at the limit is rejected. TestSlowNode: ring5 and mesh5 with the real timing, the slow node (send 1000 ms or 600 + 400 + 200 ms) is the leader n0, which starts the computation, the snapshots start on n2: no NODE_DOWN or LEADER_DOWN, no election after the start, a snapshot catches boards in channels, termination with 92. |
| `errors_test.go` | Errors of StartCompute and StartSnapshot (running, old ID); calls on a stopped node. |
| `membership_test.go` | On ring5, mesh5 and tree7: election at start, node down, leader down, leader and successor down, old leader restarts (with `-topology`) and is fenced, joins again after n1 in the order, n1 stays the leader, concurrent elections, single node is its own leader and sends nothing, computation alongside elections, no false failures at the CheckDelays limit. |
| `repair_test.go` | TestRepair (7 cases: tree root, inner node, leaf; line middle; ring; mesh; root + child), then a snapshot over all live nodes; tree root repair edges; a WORK_REQUEST to a dead node does not block; a snapshot is aborted when a node dies and the next one passes. |
| `topologies_test.go` | TestTopologies: N = 8 plus repeated snapshots on single, pair, line5, ring5, mesh5, tree7 (snapshots from root and from a leaf, started right after the computation, so they run while COMPUTE_START spreads), seeds 1 and 2. |
| `rollback_test.go` | TestRollback: 5 scenarios (node, leader, two in sequence, two at once, no snapshot) × tree7, ring5, mesh5 with 2 ms + 2 ms delays. Every snapshot = 92; at the end the live nodes hold 92 solutions. TestSnapshotCompleteAtDelayLimit: Tree(7,2) at the CheckDelays limit stores `lastComplete`. |
| `join_test.go` | Join before the computation (2 neighbors including via, gets work, 92, epoch 0); join during the computation; restart with `-join` after a failure (same epoch, its WORK_REQUESTs get answers); a joining node with a smaller ID does not become leader and goes last in the order. |
| `termination_test.go` | Termination on ring5, mesh5, tree7 (also with delays): detected once by the leader with 92, at most 2 automatic snapshots, WORK_REQUESTs stop. After a rollback; leader dies right after the detection; join after the termination; second computation started on n2 (not the leader; its timestamp is larger than the first one's), 92 again; backoff of an idle node; a failure in a second computation never rolls back to a snapshot of the first. |
| `kill_test.go` | Kill a node and the leader during the computation: the killed node sends nothing and answers Status, rollback, revive rejoins with 2 neighbors, 92. Revive before the failure is detected: the leader removes and re-adds the node (NODE_DOWN, rollback), 92. |
| `keepersync_test.go` | On ring5, mesh5, tree7: the leader and then the new leader die, or the successor and then the leader, with no new snapshot: the new keeper got KEEPER_SYNC and the second rollback uses the old snapshot, 92. |
| `leave_test.go` | TestLeave (ring5, mesh5, tree7 leaf, inner node and leader, ring5 leader): graph repaired, no rollback (epoch 0), 92. A failure after a leave rolls back correctly. A leave during a snapshot aborts it, and the next snapshot passes. |

Other packages:
- `internal/queens/queens_test.go`: Valid, Children (copies, no shared memory), CountSolutions (also from a partial board).
- `internal/topology/topology_test.go`: generators, tree shape, Validate errors, Load.
- `internal/transport/delay_test.go`: FIFO, Send does not block, delay applied, change at runtime, Close does not hang, delays do not limit throughput, StopConsuming / Purge / Consume again.
- `internal/transport/rabbit_integration_test.go` (with `AMQP_URL`): send/receive in order with every field; publisher confirms (the queue holds every message as soon as `Send` returned); StopConsuming returns unacknowledged messages to the queue and leaves new ones there, Purge empties it, Consume resumes; a dead first broker in the list is skipped; after a broken connection the transport reconnects to the next broker of the list and flushes the outgoing buffer in order; unacknowledged messages come again after a break, in order. A message handed over just as the connection broke may come twice; the tests allow that copy. `internal/node/rabbit_integration_test.go`: a message delivered twice (same `inc`, `seq`) is handled once. A broken connection is simulated by closing it from the client side.
- `internal/transport/memory_test.go`: FIFO with random delays, Close, Purge (also a message already on the way), Disconnect / Reconnect (messages to and from the cut node wait).

## 10. Running on 3 machines

**REST address**
- `":" + port` from `-id`, i.e. all interfaces (`cmd/node/main.go`). `-listen` overrides it.

**Node ID**
- Exactly the `-id` string. It is not derived from the machine's address. The code never connects to the host in the ID.
- The ID is used as the RabbitMQ queue name `node.<id>`, in messages and in the log file name.
- The host part matters only for people and scripts: `run.sh` prints `curl http://<id>/…`. So the ID should be `<reachable IP>:<REST port>`, and it must be unique.
- At startup the node warns (`ID_NOT_LOCAL`, it does not stop) if the host of the ID is not an IP address, is `0.0.0.0`, or is not an address of any interface of the machine; a loopback address such as `127.0.0.1` is fine (`idWarning`, `cmd/node/idcheck.go`, `TestIDWarning`).

**RabbitMQ**
- Hosts and credentials come only from `AMQP_URL` on every machine. The same list can be used everywhere: all brokers of the cluster, e.g. `amqp://u:p@<host>:5672/,amqp://u:p@<host>:5673/,amqp://u:p@<host>:5674/`.
- `docker-compose.yml` runs the three brokers on one host (ports 5672–5674, UI 15672–15674). One broker per machine: `deploy/rabbitmq/compose-node.yml` with `RABBIT_NAME` and `RABBIT1_IP`–`RABBIT3_IP` in `.env` (`extra_hosts`), ports 5672, 15672, 4369, 25672; step by step in `docs/DEPLOY.md`: recommended three Linux VMs on the Mac (UTM or Multipass; the Mac only runs the scripts and holds the shared log folder), topology `deploy/topology-3vm.json` (leader and successor on different machines), and as an alternative Mac + two VMs with `rabbit1` in Colima (`deploy/topology-mac2vm.json`); with a machine-failure demo.
- The user comes from `RABBITMQ_DEFAULT_USER` / `RABBITMQ_DEFAULT_PASS` in that machine's `.env`.

**Topology files**
- Every node reads its own copy of `-topology`, so each machine needs the same file.
- The files in `topologies/` and `gentopo` use one host for all nodes (`cmd/gentopo/main.go`). A file with 3 different hosts has to be written or edited by hand.
- Alternative: start one node with a topology and add the others with `-join <ID of a running node>`.

**Scripts**
- `run.sh` starts the collector and all nodes of a topology on one machine. A script that starts all nodes on several machines: not found (`docs/DEPLOY.md`, section 9, has the commands). The demo scripts take any node IDs and use REST; their log checks read `LOG_DIR`, so on several machines point `LOG_DIR` of every machine to one shared folder (`docs/DEPLOY.md`, section 3). `freeze_demo.sh` and `topology_demo.sh` reach the processes of other machines over ssh.
- Start exactly one collector, on any machine with `AMQP_URL`. Without a shared folder the logs stay on each machine.

**Other things that must be the same everywhere**
- The same timing on every node: `-heartbeat`, `-failure-timeout`, `-election-timeout` or the same `HEARTBEAT_INTERVAL`, `FAILURE_TIMEOUT`, `ELECTION_TIMEOUT` in every `.env` (section 8).
- No clock synchronization is needed: timeouts use only the local clock, and log ordering uses the Lamport `lc`.
- Network: each node's REST port must be reachable from wherever curl runs. The AMQP ports of the brokers must be reachable from all machines.
