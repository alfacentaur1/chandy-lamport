package node

import (
	"chandy-lamport-global-snapshot/internal/transport"
	"slices"
)

// snapshot is the node's part of one Chandy-Lamport snapshot.
// The zero value means no snapshot is in progress.
type snapshot struct {
	id        int
	saved     *AppState                  // local state saved when the snapshot started
	recording map[string]bool            // incoming channels still being recorded
	chRec     map[string][]transport.Msg // messages recorded per incoming channel
}

// snapshotActive reports whether a snapshot is in progress on this node.
func (n *Node) snapshotActive() bool {
	return n.snap.saved != nil
}

// copyState returns a deep copy of the application state.
func (n *Node) copyState() *AppState {
	s := n.app // copies the numbers

	s.Pending = make([][]int, len(n.app.Pending)) // new outer slice
	for i, board := range n.app.Pending {
		s.Pending[i] = slices.Clone(board) // new copy of each board
	}
	return &s
}

// beginSnapshot saves the local state, starts recording incoming
// channels except the one from `from` and sends MARK to all neighbors.
// from is "" when this node is the initiator.
func (n *Node) beginSnapshot(id int, from string) {
	saved := copyState(n.app)
	n.snap = snapshot{
		id:        id,
		saved:     &saved,
		recording: make(map[string]bool),
		chRec:     make(map[string][]transport.Msg),
	}

}

// startSnapshot starts snapshot id with this node as the initiator.
func (n *Node) startSnapshot(id int) bool {
	// TODO
	return false
}

// StartSnapshot runs startSnapshot in the event loop. Safe to call from
// other goroutines.
func (n *Node) StartSnapshot(id int) bool {
	// TODO
	return false
}

// onMark handles a received MARK.
func (n *Node) onMark(m transport.Msg) {
	// TODO
}

// recordIfNeeded records m if it arrived on a channel being recorded.
func (n *Node) recordIfNeeded(m transport.Msg) {
	// TODO
}

// checkDone sends the result to the collector once MARK has arrived
// on every incoming channel, and resets the snapshot state.
func (n *Node) checkDone() {
	// TODO
}

// copyState returns a deep copy of s, so later changes to the node's
// state do not change the saved one.
func copyState(s AppState) AppState {
	c := s
	c.Pending = make([][]int, len(s.Pending))
	for i, board := range s.Pending {
		c.Pending[i] = slices.Clone(board)
	}
	return c
}
