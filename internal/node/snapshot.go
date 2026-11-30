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
	for _, nb := range n.neighborList() {
		n.snap.recording[nb] = nb != from // channel from the MARK sender is empty
	}

	n.log.Info("STATE_SAVED", "lc", n.clock.Tick(), "snapshot", id,
		"pending", len(saved.Pending), "solutions", saved.Solutions,
		"created", saved.Created, "processed", saved.Processed)

	n.sendMarks()

}

// sendMarks sends a MARK for the running snapshot to every neighbor.
func (n *Node) sendMarks() {
	for _, nb := range n.neighborList() {
		n.send(nb, transport.Msg{Type: transport.TypeMark, SnapshotID: n.snap.id})
		n.log.Info("MARK_SENT", "lc", n.clock.Now(), "snapshot", n.snap.id, "to", nb)
	}
}

// startSnapshot starts snapshot id with this node as the initiator.
func (n *Node) startSnapshot(id int) bool {
	if n.snapshotActive() {
		n.log.Warn("SNAPSHOT_START refused, snapshot running", "lc", n.clock.Now(), "snapshot", n.snap.id)
		return false
	}
	if id <= n.lastSnapID {
		n.log.Warn("SNAPSHOT_START refused, old ID", "lc", n.clock.Now(), "snapshot", id, "last", n.lastSnapID)
		return false
	}
	n.log.Info("SNAPSHOT_START", "lc", n.clock.Tick(), "snapshot", id)
	n.beginSnapshot(id, "")
	n.checkDone()
	return true
}

// StartSnapshot runs startSnapshot in the event loop. Safe to call from
// other goroutines.
// will be called from REST later
func (n *Node) StartSnapshot(id int) bool {
	started := false
	ok := n.Do(func() { started = n.startSnapshot(id) })
	if ok == false {
		return false
	}
	return started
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
