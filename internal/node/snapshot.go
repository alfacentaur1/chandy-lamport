package node

import "chandy-lamport-global-snapshot/internal/transport"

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
	// TODO
	return false
}

// copyState returns a deep copy of the application state.
func (n *Node) copyState() *AppState {
	// TODO
	return nil
}

// beginSnapshot saves the local state, starts recording incoming
// channels except the one from `from` and sends MARK to all neighbors.
// from is "" when this node is the initiator.
func (n *Node) beginSnapshot(id int, from string) {
	// TODO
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
