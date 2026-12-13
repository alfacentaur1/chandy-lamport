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

// Collect reads results of snapshot id from msgs until it has one from
// every node listed in the members of the first result, or until
// timeout. The number of nodes changes after failures, so it is not
// fixed in advance.
func Collect(msgs <-chan transport.Msg, id int, timeout time.Duration) ([]transport.SnapshotResult, error) {
	deadline := time.After(timeout)
	got := make(map[string]transport.SnapshotResult) // keyed by node ID
	var want []string                                // members from the first result

	for want == nil || len(Missing(want, got)) > 0 {
		select {
		case m, ok := <-msgs:
			if !ok {
				return nil, errors.New("collector: input closed")
			}
			if m.Type != transport.TypeSnapshotResult || m.SnapshotID != id || m.Snapshot == nil {
				continue // not a result of this snapshot
			}
			got[m.Snapshot.Node] = *m.Snapshot
			if want == nil {
				want = Expected(m)
			}

		case <-deadline:
			return nil, fmt.Errorf("timeout: got %d results, missing %v", len(got), Missing(want, got))
		}
	}

	results := make([]transport.SnapshotResult, 0, len(got))
	for _, r := range got {
		results = append(results, r)
	}
	return results, nil
}

// Expected returns the nodes whose results a snapshot needs, taken from
// one result message: the live members of its sender.
func Expected(m transport.Msg) []string {
	if len(m.Members) == 0 {
		return []string{m.Snapshot.Node} // only the sender is known
	}
	return m.Members
}

// Missing returns the nodes of want that have no result in got.
func Missing(want []string, got map[string]transport.SnapshotResult) []string {
	var list []string
	for _, id := range want {
		if _, ok := got[id]; !ok {
			list = append(list, id)
		}
	}
	return list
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

		// boards (and solutions of a leaving node) on their way to the node
		for _, msgs := range r.Channels {
			for _, m := range msgs {
				rep.Solutions += m.Solutions // only TASK has them
				for _, b := range m.Boards { // only TASK has boards
					rep.Remaining++
					rep.InChannels++
					rep.Total += queens.CountSolutions(b, m.N)
				}
			}
		}
	}

	rep.Total += rep.Solutions
	// A snapshot whose every part has N 0 was taken before the computation
	// (or with none): it says nothing about its end.
	n := 0
	for _, r := range results {
		n = max(n, r.N)
	}
	rep.Terminated = rep.Remaining == 0 && n > 0
	return rep
}
