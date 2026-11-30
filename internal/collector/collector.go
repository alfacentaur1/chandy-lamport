// Package collector gathers the parts of a global snapshot from all
// nodes and evaluates them.
package collector

import (
	"errors"
	"fmt"
	"time"

	"chandy-lamport-global-snapshot/internal/queens"
	"chandy-lamport-global-snapshot/internal/transport"
)

// Report is the evaluation of one global snapshot.
type Report struct {
	SnapshotID int
	Nodes      int  // how many nodes sent their part
	Solutions  int  // solutions found so far
	Remaining  int  // boards not processed yet (at nodes or in channels)
	InChannels int  // of Remaining, boards that were in channels
	Total      int  // Solutions + solutions still reachable from Remaining
	Terminated bool // no work left anywhere
}

// Collect reads results of snapshot id from msgs until it has one
// from each of `nodes` nodes, or until timeout.
func Collect(msgs <-chan transport.Msg, id, nodes int, timeout time.Duration) ([]transport.SnapshotResult, error) {
	deadline := time.After(timeout)
	got := make(map[string]transport.SnapshotResult) // keyed by node ID

	for len(got) < nodes {
		select {
		case m, ok := <-msgs:
			if !ok {
				return nil, errors.New("collector: input closed")
			}
			if m.Type != transport.TypeSnapshotResult || m.SnapshotID != id || m.Snapshot == nil {
				continue // not a result of this snapshot
			}
			got[m.Snapshot.Node] = *m.Snapshot

		case <-deadline:
			return nil, fmt.Errorf("timeout: got %d of %d results", len(got), nodes)
		}
	}

	results := make([]transport.SnapshotResult, 0, len(got))
	for _, r := range got {
		results = append(results, r)
	}
	return results, nil
}

// Evaluate combines the parts of snapshot id into one report.
func Evaluate(id int, results []transport.SnapshotResult) Report {
	rep := Report{SnapshotID: id, Nodes: len(results)}

	for _, r := range results {
		rep.Solutions += r.Solutions

		// boards waiting at the node
		for _, b := range r.Pending {
			rep.Remaining++
			rep.Total += queens.CountSolutions(b, r.N)
		}

		// boards that were on their way to the node
		for _, msgs := range r.Channels {
			for _, m := range msgs {
				for _, b := range m.Boards { // only TASK has boards
					rep.Remaining++
					rep.InChannels++
					rep.Total += queens.CountSolutions(b, m.N)
				}
			}
		}
	}

	rep.Total += rep.Solutions
	rep.Terminated = rep.Remaining == 0
	return rep
}
