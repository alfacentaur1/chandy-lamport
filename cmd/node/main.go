// Command node starts one node of the distributed system.
//
// Usage:
//
//	AMQP_URL=amqp://user:pass@localhost:5672/ node -id 10.0.0.5:8081 -neighbors 10.0.0.6:8081 [-v]
//
// AMQP_URL may list the brokers of a RabbitMQ cluster, separated by
// commas; the node reconnects to another one when its broker fails.
// AMQP_QUEUE_TYPE is quorum (default) or classic.
//
// -heartbeat, -failure-timeout and -election-timeout (default 1s, 6s,
// 3s; or HEARTBEAT_INTERVAL, FAILURE_TIMEOUT, ELECTION_TIMEOUT) must be
// the same on every node. They limit the message delays: send + recv +
// jitter < min(election/2, (failure - heartbeat)/2), 1.5 s by default.
// For delays of 2 s use e.g. -failure-timeout 10s -election-timeout 6s.
//
// Instead of -neighbors, -topology topologies/ring5.json takes the
// neighbors of -id from a topology file. -join 10.0.0.6:8081 starts a
// node without neighbors that joins a running system through that node;
// the leader chooses its neighbors.
//
// The REST API listens on the port from the ID; -listen overrides it,
// e.g. for local tests with IDs like "A": node -id A -listen :8081 ...
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"chandy-lamport-global-snapshot/internal/api"
	"chandy-lamport-global-snapshot/internal/logging"
	"chandy-lamport-global-snapshot/internal/node"
	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// computeWait is how long -compute waits for the join (-join) to
// finish before it gives up.
const computeWait = 15 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run does the real work of main. It returns an error instead of
// exiting, so that all deferred Close calls run.
func run() error {
	envTiming, err := timingFromEnv(os.Getenv)
	if err != nil {
		return err
	}
	envStep, err := stepFromEnv(os.Getenv)
	if err != nil {
		return err
	}

	id := flag.String("id", "", "node ID (required)")
	neighborsFlag := flag.String("neighbors", "", "comma-separated neighbor IDs, e.g. B,C")
	topoFile := flag.String("topology", "", "topology JSON file; neighbors of -id are taken from it")
	joinVia := flag.String("join", "", "join a running system through this node ID (no -topology, no -neighbors)")
	verbose := flag.Bool("v", false, "verbose: also log every sent and received message")
	logDir := flag.String("log-dir", logging.DirFromEnv(), "directory for <id>.log; may be shared by several machines (env LOG_DIR)")
	listen := flag.String("listen", "", "REST API address, e.g. :8081 (default: port from -id)")
	sendDelay := flag.Duration("send-delay", 0, "delay before each message is sent, e.g. 200ms")
	recvDelay := flag.Duration("recv-delay", 0, "delay before each received message is handled")
	jitter := flag.Duration("jitter", 0, "random extra delay up to this value, added to both")
	compute := flag.Int("compute", 0, "start computing n-queens for this board size on this node")
	step := flag.Duration("step-interval", envStep,
		"how often the node processes one board, e.g. 50ms for short demos (env "+envStepInterval+"); "+
			"it changes only the speed of the computation, not the failure detection or the delay limit")
	heartbeat := flag.Duration("heartbeat", envTiming.Heartbeat,
		"heartbeat interval, the same on every node (env "+envHeartbeat+")")
	failureTimeout := flag.Duration("failure-timeout", envTiming.FailureTimeout,
		"silence after which a node is dead, the same on every node (env "+envFailureTimeout+")")
	electionTimeout := flag.Duration("election-timeout", envTiming.ElectionTimeout,
		"wait for OK and COORDINATOR in an election, the same on every node (env "+envElectionTimeout+")")
	flag.Parse()
	timing := node.Timing{Heartbeat: *heartbeat, FailureTimeout: *failureTimeout, ElectionTimeout: *electionTimeout}

	if *id == "" {
		return errors.New("-id is required")
	}
	if *sendDelay < 0 || *recvDelay < 0 || *jitter < 0 {
		return errors.New("-send-delay, -recv-delay and -jitter must not be negative")
	}
	if *step <= 0 {
		return errors.New("-step-interval must be positive")
	}
	if err := timing.Validate(); err != nil {
		return fmt.Errorf("-heartbeat, -failure-timeout, -election-timeout: %w", err)
	}
	if err := timing.CheckDelays(*sendDelay, *recvDelay, *jitter); err != nil {
		return fmt.Errorf("-send-delay, -recv-delay, -jitter: %w", err)
	}
	if *joinVia != "" && (*topoFile != "" || *neighborsFlag != "") {
		return errors.New("-join cannot be used with -topology or -neighbors")
	}
	neighbors, graph, err := neighborsOf(*id, *neighborsFlag, *topoFile)
	if err != nil {
		return err
	}

	addr := *listen
	if addr == "" {
		_, port, err := net.SplitHostPort(*id)
		if err != nil {
			return fmt.Errorf("cannot take API port from -id %q, use -listen: %w", *id, err)
		}
		addr = ":" + port
	}

	log, logFile, err := logging.New(*logDir, *id, *verbose)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer logFile.Close()

	// No lc, like the next line: the node's clock does not exist yet.
	if addrs, err := net.InterfaceAddrs(); err != nil {
		log.Warn("cannot list the network interfaces, ID not checked", "err", err)
	} else if w := idWarning(*id, addrs); w != "" {
		log.Warn("ID_NOT_LOCAL", "id", *id, "reason", w)
	}

	cfg, urls, err := transport.RabbitConfigFromEnv()
	if err != nil {
		return err
	}
	// No lc: the node and its Lamport clock do not exist yet (the
	// transport is created before the node). The same holds for the
	// transport's first RABBITMQ_CONNECTED; its later lines have lc.
	log.Info("connecting to RabbitMQ", "urls", urls, "queueType", cfg.QueueType)

	rabbit, err := transport.NewRabbit(cfg, log)
	if err != nil {
		return err
	}
	// The delay layer sits between the node and RabbitMQ; its Close
	// also closes the RabbitMQ connection.
	tr := transport.NewDelay(rabbit, log)
	tr.SetDelays(*sendDelay, *recvDelay, *jitter)
	defer tr.Close()

	// ctx is cancelled on Ctrl+C (SIGINT) or SIGTERM (docker stop).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	n := node.New(*id, neighbors, tr, log)
	if err := n.SetTiming(timing); err != nil {
		return err // cannot happen: validated above
	}
	n.SetStepInterval(*step)
	tr.SetClock(n.Clock)
	rabbit.SetClock(n.Clock)
	if graph != nil {
		n.SetGraph(graph) // every node knows the whole graph and all members
	}
	if *joinVia != "" {
		n.SetJoin(*joinVia) // the leader sends the members and neighbors
	}

	// REST API. POST /kill only cuts the node off (POST /revive brings it
	// back); the process ends on Ctrl+C or SIGTERM.
	srv := &http.Server{Addr: addr, Handler: api.New(n, log, tr).Handler()}
	go func() {
		log.Info("API listening", "lc", n.Clock(), "addr", addr)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("API failed", "lc", n.Clock(), "err", err)
			stop()
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdownCtx); err != nil {
			log.Warn("API shutdown", "lc", n.Clock(), "err", err)
		}
	}()

	if *compute > 0 {
		// StartCompute waits until the event loop runs it, so it has
		// to be called from its own goroutine, before Run blocks. Any
		// node can start a computation; a joining node waits for its
		// JOIN_ACK first.
		go func() {
			_, err := n.StartCompute(*compute)
			for deadline := time.Now().Add(computeWait); errors.Is(err, node.ErrJoining) && time.Now().Before(deadline); {
				time.Sleep(500 * time.Millisecond)
				_, err = n.StartCompute(*compute)
			}
			if err != nil {
				log.Warn("compute not started", "lc", n.Clock(), "err", err)
			}
		}()
	}

	if err := n.Run(ctx); err != nil {
		return fmt.Errorf("run node: %w", err)
	}
	return nil
}

// neighborsOf returns the neighbors of id, either from the -neighbors
// list or from the -topology file. With a file it also returns the
// whole graph, otherwise nil. Only one may be given.
func neighborsOf(id, list, topoFile string) (neighbors []string, g topology.Graph, err error) {
	if topoFile == "" {
		return splitList(list), nil, nil
	}
	if list != "" {
		return nil, nil, errors.New("use either -neighbors or -topology, not both")
	}
	g, err = topology.Load(topoFile)
	if err != nil {
		return nil, nil, err
	}
	nbs, ok := g[id]
	if !ok {
		return nil, nil, fmt.Errorf("node %q is not in %s", id, topoFile)
	}
	return nbs, g, nil
}

// splitList splits a comma-separated list and drops empty items.
// strings.Split("", ",") returns [""], which would be a neighbor with
// an empty ID; this returns an empty list instead.
func splitList(s string) []string {
	var list []string
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			list = append(list, item)
		}
	}
	return list
}
