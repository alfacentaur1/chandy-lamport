package node

import (
	"fmt"
	"maps"
	"slices"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/transport"
)

// LastSnapshot is the last complete snapshot a keeper holds, returned
// by GET /snapshot/last.
type LastSnapshot struct {
	ID     int            `json:"id"`
	Epoch  int            `json:"epoch"` // epoch the snapshot was taken in
	Report SnapshotReport `json:"report"`
	Nodes  []SnapshotNode `json:"nodes"` // sorted by node ID
}

// SnapshotReport is the evaluation of a snapshot (collector.Evaluate).
type SnapshotReport struct {
	Solutions  int  `json:"solutions"`  // solutions found so far
	Remaining  int  `json:"remaining"`  // boards not processed yet (at nodes or in channels)
	InChannels int  `json:"inChannels"` // of remaining, boards that were in channels
	Total      int  `json:"total"`      // solutions + solutions still reachable from remaining
	Terminated bool `json:"terminated"` // no work left anywhere
}

// SnapshotNode is one node's part of a snapshot.
type SnapshotNode struct {
	Node       string `json:"node"`
	Pending    int    `json:"pending"`    // boards waiting at the node
	Solutions  int    `json:"solutions"`  // solutions the node held
	InChannels int    `json:"inChannels"` // boards recorded in its incoming channels
}

// LastSnapshot returns the last complete snapshot. Only the keepers
// (leader and successor) hold one: other nodes return ErrNotKeeper,
// naming the leader. Safe to call from other goroutines.
func (n *Node) LastSnapshot() (LastSnapshot, error) {
	var ls LastSnapshot
	var err error
	if !n.Do(func() { ls, err = n.lastSnapshot() }) {
		return LastSnapshot{}, ErrStopped
	}
	return ls, err
}

// lastSnapshot builds the answer from lastComplete.
func (n *Node) lastSnapshot() (LastSnapshot, error) {
	if !slices.Contains(n.keepers(), n.ID) {
		leader := n.mem.leader
		if leader == "" {
			leader = "unknown, election running"
		}
		return LastSnapshot{}, fmt.Errorf("%w, ask the leader %s", ErrNotKeeper, leader)
	}
	if n.lastComplete.parts == nil {
		return LastSnapshot{}, ErrNoSnapshot // none yet, or forgotten for a new computation
	}

	ls := LastSnapshot{ID: n.lastComplete.id, Epoch: n.lastComplete.epoch}
	var results []transport.SnapshotResult
	for _, id := range slices.Sorted(maps.Keys(n.lastComplete.parts)) {
		p := n.lastComplete.parts[id]
		results = append(results, p)
		boards, _ := taskWork(p.Channels)
		ls.Nodes = append(ls.Nodes, SnapshotNode{Node: id, Pending: len(p.Pending),
			Solutions: p.Solutions, InChannels: len(boards)})
	}
	rep := collector.Evaluate(ls.ID, results)
	ls.Report = SnapshotReport{Solutions: rep.Solutions, Remaining: rep.Remaining,
		InChannels: rep.InChannels, Total: rep.Total, Terminated: rep.Terminated}
	return ls, nil
}
