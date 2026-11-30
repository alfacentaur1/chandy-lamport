package collector

import (
	"chandy-lamport-global-snapshot/internal/transport"
	"errors"
	"fmt"
	"time"
)

// Collect reads results of snapshot id from msgs until it has one
// from each of `nodes` nodes, or until timeout.
func Collect(msgs <-chan transport.Msg, id, nodes int, timeout time.Duration) ([]transport.SnapshotResult, error) {
	deadline := time.After(timeout) // countdown to deadline
	got := make(map[string]transport.SnapshotResult)

	for len(got) < nodes {
		select {
		case m, ok := <-msgs:
			if !ok { // nothing on input
				return nil, errors.New("collector: input closed")
			}
			if m.Type != transport.TypeSnapshotResult || m.SnapshotID != id || m.Snapshot == nil {
				continue //
			}
			got[m.Snapshot.Node] = *m.Snapshot // id of node is the key in map

		case <-deadline: // time limit exceeded
			return nil, fmt.Errorf("timeout: got %d of %d results", len(got), nodes)
		}
	}

	results := make([]transport.SnapshotResult, 0, len(got))
	for _, r := range got {
		results = append(results, r)
	}
	return results, nil // return map or result
}
