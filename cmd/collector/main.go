// Command collector gathers the results of global snapshots from all
// nodes and logs an evaluation of each finished snapshot.
//
// Usage:
//
//	AMQP_URL=amqp://user:pass@localhost:5672/ collector -topology topologies/ring5.json [-timeout 30s] [-v]
//	AMQP_URL=... collector -nodes 5
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"os/signal"
	"syscall"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/logging"
	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// pending is a snapshot whose results are still coming in.
type pending struct {
	first   time.Time                           // when its first result arrived
	results map[string]transport.SnapshotResult // node ID -> result
}

// run parses the flags, connects to RabbitMQ and collects snapshots
// until Ctrl+C.
func run() error {
	topoFile := flag.String("topology", "", "topology JSON file; the number of nodes is taken from it")
	nodes := flag.Int("nodes", 0, "number of nodes (instead of -topology)")
	timeout := flag.Duration("timeout", 30*time.Second, "give up on a snapshot this long after its first result")
	verbose := flag.Bool("v", false, "verbose logging")
	flag.Parse()

	var g topology.Graph
	switch {
	case *topoFile != "" && *nodes != 0:
		return errors.New("use either -topology or -nodes, not both")
	case *topoFile != "":
		var err error
		if g, err = topology.Load(*topoFile); err != nil {
			return err
		}
		*nodes = len(g)
	case *nodes < 1:
		return errors.New("-topology or a positive -nodes is required")
	}

	log, logFile, err := logging.New(transport.CollectorID, *verbose)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer logFile.Close()

	amqpURL := os.Getenv("AMQP_URL")
	if amqpURL == "" {
		return errors.New("AMQP_URL is not set")
	}
	u, err := url.Parse(amqpURL)
	if err != nil {
		return errors.New("AMQP_URL is not a valid URL") // err would contain the password
	}
	log.Info("connecting to RabbitMQ", "url", u.Redacted())

	tr, err := transport.NewRabbit(amqpURL)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", err)
	}
	defer tr.Close()

	msgs, err := tr.Consume(transport.CollectorID)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var clock logging.Clock
	snaps := make(map[int]*pending) // snapshot ID -> results so far
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	log.Info("COLLECTOR_START", "lc", clock.Tick(), "nodes", *nodes)
	for {
		select {
		case m, ok := <-msgs:
			if !ok {
				return errors.New("transport closed")
			}
			lc := clock.Update(m.Clock)
			if m.Type != transport.TypeSnapshotResult || m.Snapshot == nil {
				log.Warn("unexpected message", "lc", lc, "from", m.From, "type", m.Type)
				continue
			}

			p := snaps[m.SnapshotID]
			if p == nil {
				p = &pending{first: time.Now(), results: make(map[string]transport.SnapshotResult)}
				snaps[m.SnapshotID] = p
			}
			if _, dup := p.results[m.Snapshot.Node]; dup {
				log.Warn("duplicate result", "lc", lc, "snapshot", m.SnapshotID, "node", m.Snapshot.Node)
			}
			p.results[m.Snapshot.Node] = *m.Snapshot
			log.Debug("RESULT_RECV", "lc", lc, "snapshot", m.SnapshotID, "node", m.Snapshot.Node,
				"have", len(p.results), "of", *nodes)

			if len(p.results) == *nodes {
				delete(snaps, m.SnapshotID)
				logReport(log, clock.Now(), collector.Evaluate(m.SnapshotID, values(p.results)))
			}

		case <-ticker.C:
			for id, p := range snaps {
				if time.Since(p.first) > *timeout {
					delete(snaps, id)
					log.Warn("SNAPSHOT_TIMEOUT", "lc", clock.Now(), "snapshot", id,
						"have", len(p.results), "of", *nodes, "missing", missing(g, p.results))
				}
			}

		case <-ctx.Done():
			log.Info("COLLECTOR_STOP", "lc", clock.Tick())
			return nil
		}
	}
}

// logReport writes the evaluation of one snapshot.
func logReport(log *slog.Logger, lc int, r collector.Report) {
	log.Info("SNAPSHOT_REPORT", "lc", lc, "snapshot", r.SnapshotID, "nodes", r.Nodes,
		"solutions", r.Solutions, "remaining", r.Remaining, "inChannels", r.InChannels,
		"total", r.Total, "terminated", r.Terminated)
	if r.Terminated {
		log.Info("computation finished", "lc", lc, "snapshot", r.SnapshotID, "solutions", r.Solutions)
	} else {
		log.Info("computation running", "lc", lc, "snapshot", r.SnapshotID,
			"found", r.Solutions, "expectedTotal", r.Total)
	}
}

// values returns the results as a slice.
func values(m map[string]transport.SnapshotResult) []transport.SnapshotResult {
	list := make([]transport.SnapshotResult, 0, len(m))
	for _, r := range m {
		list = append(list, r)
	}
	return list
}

// missing returns the nodes of g that have not sent a result. Without
// a topology the node IDs are unknown, so it returns nil.
func missing(g topology.Graph, got map[string]transport.SnapshotResult) []string {
	var list []string
	for _, id := range topology.IDs(g) {
		if _, ok := got[id]; !ok {
			list = append(list, id)
		}
	}
	return list
}
