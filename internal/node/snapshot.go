package node

import (
	"chandy-lamport-global-snapshot/internal/transport"
	"slices"
)

// snapshot is the node's part of one Chandy-Lamport snapshot.
// The zero value means no snapshot is in progress.
type snapshot struct {
	id        int
	compute   transport.Compute          // computation of the saved state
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
		compute:   n.compute,
		saved:     &saved,
		recording: make(map[string]bool),
		chRec:     make(map[string][]transport.Msg),
	}
	// set channels to record them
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
// auto marks a snapshot started by termination detection.
func (n *Node) startSnapshot(id int, auto bool) error {
	if n.killed {
		return ErrKilled
	}
	if n.snapshotActive() {
		n.log.Warn("SNAPSHOT_START refused, snapshot running", "lc", n.clock.Now(), "snapshot", n.snap.id)
		return ErrSnapshotRunning
	}
	if id <= n.lastSnapID {
		n.log.Warn("SNAPSHOT_START refused, old ID", "lc", n.clock.Now(), "snapshot", id, "last", n.lastSnapID)
		return ErrSnapshotOld
	}
	n.log.Info("SNAPSHOT_START", "lc", n.clock.Tick(), "snapshot", id, "auto", auto)
	n.beginSnapshot(id, "")
	n.checkDone()
	return nil
}

// StartSnapshot runs startSnapshot in the event loop. Safe to call from
// other goroutines. It returns ErrStopped if the node has stopped.
func (n *Node) StartSnapshot(id int) error {
	var err error
	if !n.Do(func() { err = n.startSnapshot(id, false) }) {
		return ErrStopped
	}
	return err
}

// StartNextSnapshot starts a snapshot with nextSnapshotID and returns
// that ID. Safe to call from other goroutines.
func (n *Node) StartNextSnapshot() (int, error) {
	var id int
	var err error
	if !n.Do(func() {
		id = n.nextSnapshotID()
		err = n.startSnapshot(id, false)
	}) {
		return 0, ErrStopped
	}
	return id, err
}

// onMark handles a received MARK.
// First MARK: save state, record other channels, send MARKs.
// Next MARK: stop recording the channel it came from.
func (n *Node) onMark(m transport.Msg) {
	if !n.Neighbors[m.From] {
		// From the graph before a leave or failure: not one of our channels.
		n.log.Warn("MARK ignored, not a neighbor", "lc", n.clock.Now(),
			"snapshot", m.SnapshotID, "from", m.From)
		return
	}
	if n.snapshotActive() && m.SnapshotID > n.snap.id {
		// A newer snapshot started, so the running one cannot finish
		// any more (e.g. the graph changed under it); do not block on it.
		n.abortSnapshot("newer snapshot")
	}
	if !n.snapshotActive() { // first MARK of this snapshot
		if m.SnapshotID <= n.lastSnapID { // old snapshot
			n.log.Warn("MARK ignored, old snapshot", "lc", n.clock.Now(),
				"snapshot", m.SnapshotID, "from", m.From)
			return
		}
		n.log.Info("MARK_RECV", "lc", n.clock.Now(),
			"snapshot", m.SnapshotID, "from", m.From, "first", true)
		n.beginSnapshot(m.SnapshotID, m.From)
		n.checkDone()
		return
	}

	// snapshot running: this MARK closes one channel
	if m.SnapshotID != n.snap.id || !n.snap.recording[m.From] {
		n.log.Warn("MARK ignored", "lc", n.clock.Now(),
			"snapshot", m.SnapshotID, "running", n.snap.id, "from", m.From)
		return
	}
	n.snap.recording[m.From] = false
	n.log.Info("MARK_RECV", "lc", n.clock.Now(),
		"snapshot", m.SnapshotID, "from", m.From,
		"first", false, "recorded", len(n.snap.chRec[m.From]))
	n.checkDone()
}

// recordIfNeeded records m if it arrived on a channel being recorded.
func (n *Node) recordIfNeeded(m transport.Msg) {
	if !n.snap.recording[m.From] { // if we are not recording input channel, dump it
		return
	}
	n.snap.chRec[m.From] = append(n.snap.chRec[m.From], m) // if we are recording the channel, ad it to queue
	n.log.Debug("RECORDED", "lc", n.clock.Now(), "snapshot", n.snap.id, "channel", m.From, "type", m.Type)
}

// checkDone sends the result to the collector and the keepers once MARK has arrived
// on every incoming channel, and resets the snapshot state.
func (n *Node) checkDone() {
	if !n.snapshotActive() { // snapshot not active, nothing to finish
		return
	}
	for _, on := range n.snap.recording { // if we are recording on any channel, not passed
		if on {
			return
		}
	}
	// we have received mark from every neighbor
	s := n.snap.saved
	result := transport.SnapshotResult{
		Node:      n.ID,
		N:         s.N,
		Pending:   s.Pending,
		Solutions: s.Solutions,
		Created:   s.Created,
		Processed: s.Processed,
		Channels:  n.snap.chRec,
	}
	// send the snapshot to the collector and to the keepers, so the
	// last complete snapshot survives a crash of the leader
	msg := transport.Msg{
		Type:       transport.TypeSnapshotResult,
		Compute:    n.snap.compute, // of the saved state; adoptCompute moves it to a new computation
		SnapshotID: n.snap.id,
		Snapshot:   &result,
		Members:    n.memberList(), // the collector waits for these nodes
	}
	n.send(transport.CollectorID, msg)
	for _, k := range n.keepers() {
		if k == n.ID {
			msg.From, msg.Epoch = n.ID, n.epoch
			n.onSnapshotResult(msg)
		} else {
			n.send(k, msg)
		}
	}
	n.log.Info("SNAPSHOT_DONE", "lc", n.clock.Now(), "snapshot", n.snap.id)

	n.lastSnapID = n.snap.id

	// cleanup
	n.snap = snapshot{}
}

// abortSnapshot drops the running snapshot, e.g. after a node failure.
// Late MARKs of it are ignored as old.
// tldr: snapshot with dead node cannot be valid, notes snap id, deletes snap state and channels
func (n *Node) abortSnapshot(reason string) {
	n.log.Info("SNAPSHOT_ABORTED", "lc", n.clock.Tick(), "snapshot", n.snap.id, "reason", reason)
	n.lastSnapID = n.snap.id
	n.lastAbortedID = n.snap.id
	n.snap = snapshot{}
}
