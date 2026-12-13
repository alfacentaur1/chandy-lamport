package node

import (
	"maps"
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/transport"
)

// Recovery after a node failure.
//
// Every node sends its snapshot result also to the two smallest live
// members (the leader and its successor, the "keepers"). They keep the
// last complete snapshot, so it survives a crash of the leader.
//
// After a failure the leader starts a new epoch and sends ROLLBACK to
// every live node: go back to your part of the last complete snapshot
// (saved state + boards that were in your incoming channels) and take
// these boards of the dead nodes. TASK, WORK_REQUEST, MARK and
// SNAPSHOT_RESULT carry the sender's epoch; older ones are dropped, so
// nothing sent before the rollback is counted twice.

// completeSnapshot is a snapshot with a result from every member.
type completeSnapshot struct {
	id    int                                 // 0 = none
	epoch int                                 // epoch it was taken in
	parts map[string]transport.SnapshotResult // node ID -> its part
}

// partialSnapshot is a snapshot whose results are still coming in.
type partialSnapshot struct {
	first time.Time                           // when the first result arrived
	want  []string                            // members of the first result's sender
	mixed bool                                // senders had different members
	parts map[string]transport.SnapshotResult // node ID -> its part
}

// keepers returns the first two live members in succession order: the
// leader and the node that would become leader after it. They keep the
// last complete snapshot.
func (n *Node) keepers() []string {
	list := n.succession()
	return list[:min(2, len(list))]
}

// epochCurrent reports whether m belongs to the current epoch. Older
// messages are dropped; newer ones wait for the ROLLBACK of their epoch.
func (n *Node) epochCurrent(m transport.Msg) bool {
	switch {
	case m.Epoch < n.epoch:
		n.log.Debug("STALE_EPOCH", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
			"epoch", m.Epoch, "current", n.epoch)
		return false
	case m.Epoch > n.epoch:
		n.deferred = append(n.deferred, m)
		n.log.Debug("EPOCH_DEFERRED", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
			"epoch", m.Epoch, "current", n.epoch)
		return false
	}
	return true
}

// onSnapshotResult collects results on a keeper. A snapshot is complete
// once every member listed in its first result has sent its part.
func (n *Node) onSnapshotResult(m transport.Msg) {
	if m.Snapshot == nil || m.SnapshotID <= n.lastComplete.id {
		return
	}
	p := n.partials[m.SnapshotID]
	if p == nil {
		p = &partialSnapshot{
			first: time.Now(),
			want:  collector.Expected(m),
			parts: make(map[string]transport.SnapshotResult),
		}
		n.partials[m.SnapshotID] = p
	}
	p.parts[m.Snapshot.Node] = *m.Snapshot
	if !slices.Equal(collector.Expected(m), p.want) {
		p.mixed = true // members changed while the snapshot ran
	}
	if len(collector.Missing(p.want, p.parts)) > 0 {
		return
	}
	delete(n.partials, m.SnapshotID)

	// Taken after a node died but before the rollback: the dead node's
	// work is missing, so it must not be used for a rollback.
	var missing []string
	for _, id := range n.epochMembers {
		if !slices.Contains(p.want, id) {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		n.log.Warn("SNAPSHOT_REJECTED, members died before the rollback", "lc", n.clock.Now(),
			"snapshot", m.SnapshotID, "missing", missing)
		return
	}
	// Taken while the members changed (join or leave): the new node's
	// part or the leaving node's handover may be missing.
	if want := slices.Sorted(slices.Values(p.want)); p.mixed || !slices.Equal(want, n.memberList()) {
		n.log.Warn("SNAPSHOT_REJECTED, members changed", "lc", n.clock.Now(),
			"snapshot", m.SnapshotID, "snapshotMembers", want, "members", n.memberList())
		return
	}

	n.lastComplete = completeSnapshot{id: m.SnapshotID, epoch: n.epoch, parts: p.parts}
	n.holders = n.keepers() // every member sent its part to them
	for id := range n.partials {
		if id < m.SnapshotID {
			delete(n.partials, id)
		}
	}
	n.log.Info("SNAPSHOT_COMPLETE", "lc", n.clock.Now(), "snapshot", m.SnapshotID,
		"nodes", len(p.parts), "epoch", n.epoch)
	n.checkTermination()
}

// partialTimeoutFactor × failureTimeout is how long a keeper waits for
// the rest of a snapshot's results. With the largest delays CheckDelays
// allows, results of a large graph arrive up to about one failureTimeout
// apart, so a single failureTimeout would drop good snapshots.
const partialTimeoutFactor = 3

// dropOldPartials forgets snapshots that stayed incomplete for longer
// than partialTimeoutFactor × failureTimeout. Called on every heartbeat tick.
func (n *Node) dropOldPartials() {
	for id, p := range n.partials {
		if time.Since(p.first) > partialTimeoutFactor*n.mem.failureTimeout {
			delete(n.partials, id)
			n.log.Info("SNAPSHOT_INCOMPLETE dropped", "lc", n.clock.Now(), "snapshot", id,
				"missing", collector.Missing(p.want, p.parts))
		}
	}
}

// markForRollback notes that dead must be covered by a rollback; the
// leader decides whether there is anything to roll back. A node that
// knows of no computation also lets dead leave the epoch at once, so
// later snapshots are not rejected when no rollback comes.
func (n *Node) markForRollback(dead string) {
	n.needRollback = true
	if n.computeN == 0 {
		n.epochMembers = slices.DeleteFunc(slices.Clone(n.epochMembers),
			func(id string) bool { return id == dead })
	}
}

// rollbackIfNeeded starts a rollback on the leader after a member died.
// Called by Run after every event.
func (n *Node) rollbackIfNeeded() {
	if n.needRollback && n.isLeader() && !n.killed {
		n.startRollback()
	}
}

// startRollback runs on the leader: it starts a new epoch and sends
// every live node its part of the last complete snapshot plus a share
// of the dead nodes' work. Without a usable snapshot every node clears
// its state and the computation starts again.
func (n *Node) startRollback() {
	n.needRollback = false
	members := n.memberList()

	snap := n.lastComplete
	size := snapshotN(snap)
	if size == 0 { // no snapshot, or one taken before the computation started
		snap = completeSnapshot{}
		size = n.computeN
	}
	if size == 0 {
		n.epochMembers = members
		n.log.Info("ROLLBACK skipped, no computation", "lc", n.clock.Now())
		return
	}

	// Work of the dead nodes: saved boards, boards in their incoming
	// channels and their solutions.
	// Parts of nodes no longer members: dead ones failed, the others left
	// after the snapshot (their part is still the state of the cut).
	var dead, left []string
	var boards [][]int
	solutions := 0
	for _, id := range slices.Sorted(maps.Keys(snap.parts)) {
		if slices.Contains(members, id) {
			continue
		}
		p := snap.parts[id]
		if n.mem.down[id] {
			dead = append(dead, id)
		} else {
			left = append(left, id)
		}
		inBoards, inSolutions := taskWork(p.Channels)
		boards = append(boards, p.Pending...)
		boards = append(boards, inBoards...)
		solutions += p.Solutions + inSolutions
	}

	epoch := n.epoch + 1
	n.log.Info("ROLLBACK_START", "lc", n.clock.Tick(), "epoch", epoch, "snapshot", snap.id,
		"dead", dead, "left", left, "boards", len(boards), "solutions", solutions, "members", members)

	assigned := make(map[string][][]int) // round-robin over live nodes
	for i, b := range boards {
		to := members[i%len(members)]
		assigned[to] = append(assigned[to], b)
	}

	// Sorted order: if the leader crashes while sending, the nodes that
	// got the new epoch are the smallest ones, so its successor has it.
	for _, to := range members {
		m := transport.Msg{
			Type:       transport.TypeRollback,
			Compute:    n.compute,
			Epoch:      epoch,
			SnapshotID: snap.id,
			N:          size,
			Members:    members,
			Boards:     assigned[to],
		}
		if p, ok := snap.parts[to]; ok {
			m.Snapshot = &p
		}
		if to == n.ID {
			m.From = n.ID
			m.Solutions = solutions // counted once, by the leader
			n.onRollback(m)
		} else {
			n.send(to, m)
		}
	}

	if snap.id == 0 {
		n.log.Info("COMPUTE_RESTARTED", "lc", n.clock.Tick(), "n", size, "compute", n.compute.String(), "reason", "no snapshot to roll back to")
		n.beginCompute(size) // state was cleared everywhere, start again
	}
}

// onRollback replaces the node's state with its part of the snapshot,
// adds the assigned work and enters the new epoch.
func (n *Node) onRollback(m transport.Msg) {
	if m.Epoch <= n.epoch {
		n.log.Info("ROLLBACK ignored, old epoch", "lc", n.clock.Now(),
			"epoch", m.Epoch, "current", n.epoch, "from", m.From)
		return
	}
	n.epoch = m.Epoch
	n.epochMembers = m.Members
	n.needRollback = false
	if m.Compute.Compare(n.compute) < 0 {
		// The leader has not heard of our newer computation yet (it
		// started at the same time on another node): enter the epoch,
		// keep our state; the leader takes the newer one over soon.
		n.log.Info("ROLLBACK of an older computation, state kept", "lc", n.clock.Tick(), "epoch", n.epoch,
			"compute", m.Compute.String(), "current", n.compute.String())
		n.replayDeferred()
		return
	}
	n.compute = m.Compute
	n.partials = make(map[int]*partialSnapshot) // results of the old epoch
	n.clearReports()                            // counters changed, wait for fresh reports
	if n.snapshotActive() {
		n.abortSnapshot("rollback")
	}

	st := AppState{N: m.N}
	if s := m.Snapshot; s != nil {
		st = copyState(AppState{N: s.N, Pending: s.Pending, Solutions: s.Solutions,
			Created: s.Created, Processed: s.Processed})
		inBoards, inSolutions := taskWork(s.Channels) // in flight at the snapshot
		st.Pending = append(st.Pending, inBoards...)
		st.Solutions += inSolutions
		if st.N == 0 {
			st.N = m.N
		}
	}
	for _, b := range m.Boards {
		st.Pending = append(st.Pending, slices.Clone(b))
	}
	st.Solutions += m.Solutions
	n.app = st
	n.computeN = m.N
	n.waitingForWork = false
	n.workRequestTo = ""

	n.log.Info("ROLLBACK_APPLIED", "lc", n.clock.Tick(), "epoch", n.epoch, "snapshot", m.SnapshotID,
		"pending", len(st.Pending), "solutions", st.Solutions, "assigned", len(m.Boards))
	n.replayDeferred()
}

// replayDeferred dispatches the messages that waited for the current
// epoch (or for the JOIN_ACK).
func (n *Node) replayDeferred() {
	waiting := n.deferred
	n.deferred = nil
	for _, d := range waiting {
		n.dispatch(d)
	}
}

// snapshotN returns the board size stored in a snapshot, 0 if it has
// none (no snapshot, or taken before the computation started).
func snapshotN(s completeSnapshot) int {
	size := 0
	for _, p := range s.parts {
		size = max(size, p.N)
	}
	return size
}

// taskWork returns copies of the boards and the sum of the solutions
// (handed over by a leaving node) of all TASKs in channels.
func taskWork(channels map[string][]transport.Msg) (boards [][]int, solutions int) {
	for _, from := range slices.Sorted(maps.Keys(channels)) {
		for _, m := range channels[from] {
			if m.Type != transport.TypeTask {
				continue
			}
			for _, b := range m.Boards {
				boards = append(boards, slices.Clone(b))
			}
			solutions += m.Solutions
		}
	}
	return boards, solutions
}
