package node

import (
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Termination detection, with no extra messages.
//
// Every HEARTBEAT carries the sender's Pending (boards waiting) and
// Processed counters. When the leader sees every member idle in two
// reports in a row (Pending 0, Processed unchanged) and is idle itself,
// it starts one snapshot (auto). If that snapshot, once complete, has
// no boards left at the nodes or in the channels, the computation has
// ended. The leader then sets Terminated and the total number of
// solutions in every HEARTBEAT_ACK. A terminated node sends no
// WORK_REQUEST, so the system goes quiet.

const (
	// terminationCheckBeats × heartbeat interval is the shortest time
	// between two automatic snapshots (2 s).
	terminationCheckBeats = 2
	// backoffMaxSteps × step interval is the longest wait for the next
	// WORK_REQUEST after empty TASKs (500 ms doubling up to 4 s).
	backoffMaxSteps = 8
)

// workReport is one member's work counters from a HEARTBEAT.
type workReport struct {
	pending, processed int
}

// termination is the node's termination state.
type termination struct {
	terminated bool // the computation has ended
	total      int  // total solutions, set when terminated

	reports       map[string][]workReport // leader: last two reports per member, older first
	selfProcessed int                     // leader: own Processed at the previous tick
	selfKnown     bool                    // leader: selfProcessed is set
	lastCheck     time.Time               // leader: when the last automatic snapshot started

	backoff     time.Duration // next wait after an empty TASK, 0 = one step
	nextRequest time.Time     // no WORK_REQUEST before this
}

// nextSnapshotID returns an ID newer than every snapshot this node knows.
func (n *Node) nextSnapshotID() int {
	id := max(n.lastSnapID, n.lastComplete.id)
	for k := range n.partials {
		id = max(id, k)
	}
	return id + 1
}

// noteReport stores the work counters of a HEARTBEAT on the leader.
// Reports of another computation are not stored: the sender is about
// to take ours over (or we take over its newer one in onHeartbeat), and
// its counters say nothing about ours. A member with boards means new
// work: a terminated leader resumes.
func (n *Node) noteReport(m transport.Msg) {
	if m.Compute != n.compute {
		return
	}
	if n.term.reports == nil {
		n.term.reports = make(map[string][]workReport)
	}
	r := append(n.term.reports[m.From], workReport{m.Pending, m.Processed})
	n.term.reports[m.From] = r[max(0, len(r)-2):]
	if m.Pending > 0 && n.term.terminated {
		n.resume("node", m.From)
	}
}

// clearReports forgets all reports, so the check needs fresh ones.
func (n *Node) clearReports() {
	n.term.reports = nil
	n.term.selfKnown = false
}

// terminationTick runs on the leader on every heartbeat tick (also when
// it is alone): it starts a snapshot when everybody looks idle.
func (n *Node) terminationTick(now time.Time) {
	if !n.isLeader() {
		return
	}
	busy := len(n.app.Pending) > 0
	if busy && n.term.terminated {
		n.resume("node", n.ID)
	}
	idle := !busy && n.term.selfKnown && n.app.Processed == n.term.selfProcessed
	n.term.selfProcessed, n.term.selfKnown = n.app.Processed, true

	gap := terminationCheckBeats * n.mem.heartbeatInterval
	if n.computeN == 0 || n.term.terminated || !idle || n.snapshotActive() ||
		len(n.partials) > 0 || now.Sub(n.term.lastCheck) < gap {
		return
	}
	for _, id := range n.memberList() {
		if id == n.ID {
			continue
		}
		r := n.term.reports[id]
		if len(r) < 2 || r[0].pending != 0 || r[1].pending != 0 || r[0].processed != r[1].processed {
			return
		}
	}
	n.term.lastCheck = now
	_ = n.startSnapshot(n.nextSnapshotID(), true) // cannot fail: none active, ID is new
}

// checkTermination runs on the leader after a snapshot became the last
// complete one, and on a new leader: no boards in the snapshot (at the
// nodes or in the channels) means the computation has ended.
func (n *Node) checkTermination() {
	if !n.isLeader() || n.computeN == 0 || n.term.terminated || snapshotN(n.lastComplete) == 0 {
		return // snapshotN 0: no snapshot, or taken before the computation
	}
	remaining, total := 0, 0
	for _, p := range n.lastComplete.parts {
		boards, solutions := taskWork(p.Channels)
		remaining += len(p.Pending) + len(boards)
		total += p.Solutions + solutions
	}
	if remaining > 0 {
		return
	}
	n.setTerminated(true, total, "TERMINATION_DETECTED",
		"snapshot", n.lastComplete.id, "epoch", n.epoch)
	// Tell every member now, not with its next HEARTBEAT_ACK (up to a
	// heartbeat interval later): meanwhile idle nodes kept asking for work.
	for _, id := range n.memberList() {
		if id != n.ID {
			n.send(id, n.heartbeatAck())
		}
	}
}

// onTerminationAck applies the leader's termination flag from a
// HEARTBEAT_ACK, if it is about our computation (onHeartbeatAck has
// taken over a newer one before). A node that has boards ignores an
// old Terminated.
func (n *Node) onTerminationAck(m transport.Msg) {
	if m.Compute != n.compute {
		return
	}
	switch {
	case m.Terminated && !n.term.terminated && len(n.app.Pending) == 0:
		n.setTerminated(true, m.Solutions, "COMPUTATION_TERMINATED")
	case !m.Terminated && n.term.terminated:
		n.resume("leader", m.From)
	}
}

// resume clears the terminated flag: a new computation has started.
// Without boards the node keeps only results of the ended computation,
// so its counters start again from 0 and the new total is right. The
// snapshots of the ended computation are forgotten, so a failure never
// rolls back to them.
func (n *Node) resume(args ...any) {
	if len(n.app.Pending) == 0 {
		n.app = AppState{N: n.app.N}
	}
	n.forgetSnapshots()
	n.setTerminated(false, 0, "COMPUTATION_RESUMED", args...)
}

// forgetSnapshots drops the kept snapshots of an earlier computation.
// Until the new one has a complete snapshot, a rollback restarts it.
// The ID stays, so late results of old snapshots are still ignored.
func (n *Node) forgetSnapshots() {
	n.lastComplete.parts = nil
	n.holders = nil
	n.partials = make(map[int]*partialSnapshot)
}

// setTerminated changes the flag, resets the work request backoff and
// logs event.
func (n *Node) setTerminated(on bool, total int, event string, args ...any) {
	n.term.terminated, n.term.total = on, total
	n.resetBackoff()
	args = append([]any{"lc", n.clock.Tick()}, args...)
	if on {
		args = append(args, "solutions", total)
	}
	n.log.Info(event, args...)
}

// canRequestWork reports whether step may send a WORK_REQUEST now.
func (n *Node) canRequestWork() bool {
	return !n.term.terminated && !time.Now().Before(n.term.nextRequest)
}

// backoffAfterEmpty delays the next WORK_REQUEST after an empty TASK,
// doubling the wait from one step up to backoffMaxSteps steps.
func (n *Node) backoffAfterEmpty() {
	if n.term.backoff == 0 {
		n.term.backoff = n.stepInterval
	}
	n.term.nextRequest = time.Now().Add(n.term.backoff)
	n.term.backoff = min(2*n.term.backoff, backoffMaxSteps*n.stepInterval)
}

// resetBackoff makes the next WORK_REQUEST go at once, with the shortest wait after it.
func (n *Node) resetBackoff() {
	n.term.backoff = 0
	n.term.nextRequest = time.Time{}
}
