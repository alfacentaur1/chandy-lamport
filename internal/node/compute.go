package node

import (
	"chandy-lamport-global-snapshot/internal/transport"
)

// Starting a computation on any node, without a leader.
//
// POST /compute on any node starts a computation identified by the
// Lamport timestamp of its start: Compute{Clock, Node, N}. The node puts
// the empty board in its Pending and floods COMPUTE_START along the
// edges of the graph: every node that learns of a newer computation
// takes it over and passes COMPUTE_START on to its other neighbors, so
// it reaches every node exactly once over each edge. The leader is not
// involved; it keeps only its roles in failure handling and termination
// detection.
//
// Every computation message (TASK, WORK_REQUEST, SNAPSHOT_RESULT,
// KEEPER_SYNC) carries the sender's Compute. A newer one is taken over
// at once (in case its COMPUTE_START has not arrived yet), an older one
// is dropped. MARKs carry it too but are never dropped for it, so a
// snapshot that runs while a new computation spreads still reaches every
// node (snapshotForNewCompute keeps it consistent), and a
// SNAPSHOT_RESULT carries the computation of the saved state. HEARTBEAT, HEARTBEAT_ACK, JOIN_ACK and ROLLBACK carry it
// too, so a node that missed the flood (e.g. joined meanwhile) learns of
// the computation within a heartbeat.
//
// Why Lamport timestamps: a node starts a computation only when it
// knows of none running, so after it has seen the end of the previous
// one. Then the new start happened after the old one and its timestamp
// is larger (Lamport's clock condition), so "keep the newest" never
// goes back to an ended computation, e.g. when a late COMPUTE_START
// arrives. Two nodes may still start computations at the same time,
// each unaware of the other. Their timestamps are then unrelated, but
// (Clock, Node) is a total order that every node computes the same way,
// so all nodes keep the same one and drop the other, without asking
// anyone.

// carriesCompute reports whether send stamps messages of type t with
// the node's computation.
func carriesCompute(t transport.MsgType) bool {
	switch t {
	case transport.TypeComputeStart, transport.TypeTask, transport.TypeWorkRequest, transport.TypeMark,
		transport.TypeSnapshotResult, transport.TypeKeeperSync, transport.TypeHeartbeat,
		transport.TypeHeartbeatAck, transport.TypeJoinAck, transport.TypeRollback:
		return true
	}
	return false
}

// computeRunning reports whether this node knows of a computation that
// has not ended, or still has boards.
func (n *Node) computeRunning() bool {
	return len(n.app.Pending) > 0 || (n.computeN > 0 && !n.term.terminated)
}

// startCompute starts a new computation with this node as its origin.
// It returns ErrComputeRunning while this node knows of a computation
// that has not ended. Any node may call it; see the comment above.
func (n *Node) startCompute(size int) error {
	switch {
	case n.killed:
		return ErrKilled
	case n.joining != nil:
		return ErrJoining
	case n.leaving:
		return ErrLeaving
	case n.computeRunning():
		n.log.Warn("COMPUTE_START refused, computation in progress", "lc", n.clock.Now(),
			"pending", len(n.app.Pending), "compute", n.compute.String())
		return ErrComputeRunning
	}
	c := transport.Compute{Clock: n.clock.Tick(), Node: n.ID, N: size}
	// Logged before the flood: its lc is the computation's ID, and the
	// neighbors' COMPUTE_ADOPTED come after it in Lamport order.
	n.log.Info("COMPUTE_START", "lc", c.Clock, "n", size, "compute", c.String())
	n.adoptCompute(c, "")
	n.beginCompute(size)
	return nil
}

// beginCompute puts the single empty board of the current computation
// into Pending. startCompute calls it on the origin; the rollback calls
// it on the leader to restart a computation that has no snapshot.
func (n *Node) beginCompute(size int) {
	n.app = AppState{
		N:       size,        // sets board size to size
		Pending: [][]int{{}}, // empty board start
	}
	n.computeN = size
	n.forgetSnapshots() // keeper: never roll back into an older computation
	if n.term.terminated {
		n.resume("node", n.ID)
	}
}

// StartCompute runs startCompute in the event loop. Safe to call from
// other goroutines. It returns the new computation, or ErrStopped if
// the node has stopped.
func (n *Node) StartCompute(size int) (transport.Compute, error) {
	var c transport.Compute
	var err error
	if !n.Do(func() {
		if err = n.startCompute(size); err == nil {
			c = n.compute
		}
	}) {
		return transport.Compute{}, ErrStopped
	}
	return c, err
}

// noteCompute takes over the computation of m if it is newer than ours.
func (n *Node) noteCompute(m transport.Msg) {
	if m.Compute.Compare(n.compute) > 0 {
		n.adoptCompute(m.Compute, m.From)
	}
}

// computeCurrent reports whether the computation message m belongs to
// our computation. A newer computation is taken over first; a message
// of an older one is dropped. A WORK_REQUEST of an older one gets an
// empty TASK with our computation, so its sender learns of it; an old
// TASK still ends the wait for work.
func (n *Node) computeCurrent(m transport.Msg) bool {
	switch m.Compute.Compare(n.compute) {
	case 1:
		n.adoptCompute(m.Compute, m.From)
		return true
	case 0:
		return true
	}
	n.log.Debug("STALE_COMPUTE", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
		"compute", m.Compute.String(), "current", n.compute.String())
	switch m.Type {
	case transport.TypeWorkRequest:
		n.send(m.From, transport.Msg{Type: transport.TypeTask, N: n.app.N})
	case transport.TypeTask:
		if n.workRequestTo == m.From {
			n.waitingForWork, n.workRequestTo = false, ""
		}
	}
	return false
}

// adoptCompute makes c, newer than our computation, the current one:
// the state of the older one (boards, solutions, snapshots) is dropped
// and COMPUTE_START goes on to every neighbor except from. A leaving
// node only passes it on; it has handed its work over already.
func (n *Node) adoptCompute(c transport.Compute, from string) {
	old := n.compute
	n.compute = c
	n.computeN = c.N
	if !n.leaving {
		if n.snapshotActive() {
			n.snapshotForNewCompute(c)
		}
		n.app = AppState{N: c.N}
		n.waitingForWork, n.workRequestTo = false, ""
		n.forgetSnapshots()
		n.clearReports()
		if n.term.terminated {
			n.setTerminated(false, 0, "COMPUTATION_RESUMED", "compute", c.String())
		} else {
			n.resetBackoff()
		}
	}
	n.log.Info("COMPUTE_ADOPTED", "lc", n.clock.Now(), "compute", c.String(), "old", old.String(), "from", from)
	n.floodCompute(from)
}

// snapshotForNewCompute moves the running snapshot to the new
// computation c instead of aborting it. The node saved its state before
// it knew of c, so at that point it held nothing of c: before it can get
// a board of c it takes c over (computeCurrent). For c its saved state
// is therefore empty, and only messages of c count from its recorded
// channels. The cut stays consistent and the snapshot can complete.
func (n *Node) snapshotForNewCompute(c transport.Compute) {
	// Saved before the node knew the computation: no boards and N 0. If
	// every part is like that, the snapshot predates the computation
	// (snapshotN 0): it neither ends it (checkTermination) nor is a state
	// to roll back to (the rollback starts the computation again). With
	// N set it looked like a finished computation with 0 solutions.
	n.snap.saved = &AppState{}
	n.snap.compute = c
	for from, msgs := range n.snap.chRec {
		var keep []transport.Msg
		for _, m := range msgs {
			if m.Compute == c {
				keep = append(keep, m)
			}
		}
		n.snap.chRec[from] = keep
	}
	n.log.Info("SNAPSHOT_MOVED to the new computation", "lc", n.clock.Now(), "snapshot", n.snap.id,
		"compute", c.String())
}

// floodCompute sends COMPUTE_START with our computation to every
// neighbor except `except`.
func (n *Node) floodCompute(except string) {
	for _, nb := range n.neighborList() {
		if nb != except {
			n.send(nb, transport.Msg{Type: transport.TypeComputeStart})
		}
	}
}

// onComputeStart takes over a newer computation and passes it on.
// The same or an older one has reached us before (or ended): ignored.
func (n *Node) onComputeStart(m transport.Msg) {
	if m.Compute.Compare(n.compute) <= 0 {
		n.log.Debug("COMPUTE_START ignored, not newer", "lc", n.clock.Now(), "from", m.From,
			"compute", m.Compute.String(), "current", n.compute.String())
		return
	}
	n.adoptCompute(m.Compute, m.From)
}
