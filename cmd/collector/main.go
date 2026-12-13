// Command collector gathers the results of global snapshots from all
// nodes and logs an evaluation of each finished snapshot.
//
// Every result carries the live members of its sender; the collector
// waits for results from the members listed in the first result of a
// snapshot, so it keeps working after node failures.
//
// Usage:
//
//	AMQP_URL=amqp://user:pass@localhost:5672/ collector [-timeout 30s] [-v]
//
// -topology or -nodes are optional; they are used only for results
// that carry no members.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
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
	epoch   int                                 // epoch of the first result
	want    []string                            // nodes it needs, nil if unknown
	results map[string]transport.SnapshotResult // node ID -> result
}

// complete reports whether all needed results are in. Without a list
// of nodes it falls back to the count from -nodes.
func (p *pending) complete(nodes int) bool {
	if p.want != nil {
		return len(collector.Missing(p.want, p.results)) == 0
	}
	return nodes > 0 && len(p.results) >= nodes
}

// run parses the flags, connects to RabbitMQ and collects snapshots
// until Ctrl+C.
func run() error {
	topoFile := flag.String("topology", "", "optional topology JSON file, used for results without members")
	nodes := flag.Int("nodes", 0, "optional number of nodes (instead of -topology), used for results without members")
	timeout := flag.Duration("timeout", 30*time.Second, "give up on a snapshot this long after its first result")
	verbose := flag.Bool("v", false, "verbose logging")
	logDir := flag.String("log-dir", logging.DirFromEnv(), "directory for collector.log; may be shared by several machines (env LOG_DIR)")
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
	case *nodes < 0:
		return errors.New("-nodes must not be negative")
	}

	log, logFile, err := logging.New(*logDir, transport.CollectorID, *verbose)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer logFile.Close()

	cfg, urls, err := transport.RabbitConfigFromEnv()
	if err != nil {
		return err
	}
	// The collector's Lamport clock exists from the start: the first
	// line is its first event, and the transport logs with it too.
	var clock logging.Clock
	log.Info("connecting to RabbitMQ", "lc", clock.Tick(), "urls", urls, "queueType", cfg.QueueType)
	cfg.Clock = clock.Now

	tr, err := transport.NewRabbit(cfg, log)
	if err != nil {
		return err
	}
	defer tr.Close()

	msgs, err := tr.Consume(transport.CollectorID)
	if err != nil {
		return fmt.Errorf("consume: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// Results by snapshot and computation: a part sent by a node that saved
	// its state before it learnt of a new computation must not be added up
	// with the parts of that new computation.
	type key struct {
		id      int
		compute transport.Compute
	}
	snaps := make(map[key]*pending) // results so far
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

			k := key{m.SnapshotID, m.Compute}
			p := snaps[k]
			if p == nil {
				p = &pending{first: time.Now(), epoch: m.Epoch, results: make(map[string]transport.SnapshotResult)}
				switch {
				case len(m.Members) > 0:
					p.want = m.Members
				case g != nil:
					p.want = topology.IDs(g)
				}
				snaps[k] = p
			}
			if _, dup := p.results[m.Snapshot.Node]; dup {
				log.Warn("duplicate result", "lc", lc, "snapshot", m.SnapshotID, "node", m.Snapshot.Node)
			}
			p.results[m.Snapshot.Node] = *m.Snapshot
			log.Debug("RESULT_RECV", "lc", lc, "snapshot", m.SnapshotID, "node", m.Snapshot.Node,
				"have", len(p.results), "want", p.want)

			if p.complete(*nodes) {
				delete(snaps, k)
				logReport(log, clock.Now(), p.epoch, m.Compute, collector.Evaluate(m.SnapshotID, values(p.results)))
			}

		case <-ticker.C:
			for k, p := range snaps {
				if time.Since(p.first) > *timeout {
					delete(snaps, k)
					log.Warn("SNAPSHOT_TIMEOUT", "lc", clock.Now(), "snapshot", k.id, "compute", k.compute.String(),
						"have", len(p.results), "missing", collector.Missing(p.want, p.results))
				}
			}

		case <-ctx.Done():
			log.Info("COLLECTOR_STOP", "lc", clock.Tick())
			return nil
		}
	}
}

// logReport writes the evaluation of one snapshot.
func logReport(log *slog.Logger, lc, epoch int, c transport.Compute, r collector.Report) {
	log.Info("SNAPSHOT_REPORT", "lc", lc, "snapshot", r.SnapshotID, "epoch", epoch, "compute", c.String(), "nodes", r.Nodes,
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
