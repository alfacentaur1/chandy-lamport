package node

import (
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Leaving the system gracefully (POST /leave).
//
// The node hands all its work (Pending and Solutions) to its heir in a
// TASK and tells the leader (LEAVE). The leader removes it like a failed
// node, with the same graph repair but without a rollback, and tells
// everybody (NODE_LEFT).
//
// LEAVE goes through the heir, which forwards it to the leader. The heir
// thus gets the handover TASK before LEAVE (FIFO) and so before
// NODE_LEFT: no snapshot can start at the heir while the boards are
// still on the way from a node that is no longer a neighbor. LEAVE is
// sent only after the answer to our own WORK_REQUEST came, because TASKs
// come only as answers, so none is on the way to us after the removal. For failureTimeout after LEAVE_ACK the node
// still forwards boards that were on their way to it, then Run ends.
// A leaving leader announces NODE_LEFT itself; the others elect a new
// leader as after a failure, again without a rollback.

// Leave starts leaving the system. Safe to call from other goroutines.
func (n *Node) Leave() error {
	var err error
	if !n.Do(func() { err = n.startLeave() }) {
		return ErrStopped
	}
	return err
}

// startLeave hands the work over and tells the leader.
func (n *Node) startLeave() error {
	if n.killed {
		return ErrKilled
	}
	if n.leaving {
		return ErrLeaving
	}
	n.leaving = true
	n.joining = nil
	n.log.Info("LEAVE_START", "lc", n.clock.Tick(), "neighbors", n.neighborList(), "leader", n.mem.leader)
	if n.snapshotActive() {
		n.abortSnapshot("leave")
	}

	n.heir = n.pickHeir()
	n.handOver()

	switch {
	case len(n.mem.members) == 1:
		n.exit = true // alone, nobody to tell
	case n.isLeader():
		for _, to := range n.memberList() {
			if to != n.ID {
				n.send(to, transport.Msg{Type: transport.TypeNodeLeft, Node: n.ID})
			}
		}
		n.log.Info("NODE_LEFT", "lc", n.clock.Now(), "node", n.ID, "leader", true)
		n.leaveAt = time.Now().Add(n.mem.failureTimeout)
	case n.waitingForWork:
		// LEAVE after the answer (onTask), or after failureTimeout.
		n.leaveRetry = time.Now().Add(n.mem.failureTimeout)
	default:
		n.sendLeave()
	}
	return nil
}

// pickHeir returns the node that gets our work: the neighbor with the
// smallest ID, else the leader, else "" (we are alone).
func (n *Node) pickHeir() string {
	if nbs := n.neighborList(); len(nbs) > 0 {
		return nbs[0]
	}
	if n.mem.leader != n.ID {
		return n.mem.leader
	}
	return ""
}

// handOver sends all boards and solutions to the heir.
func (n *Node) handOver() {
	if n.heir == "" {
		return
	}
	boards, solutions := n.app.Pending, n.app.Solutions
	if len(boards) > 0 || solutions > 0 {
		n.send(n.heir, transport.Msg{Type: transport.TypeTask, N: n.app.N, Boards: boards, Solutions: solutions})
	}
	n.app.Pending = nil
	n.app.Solutions = 0
	n.log.Info("WORK_HANDED_OVER", "lc", n.clock.Now(), "to", n.heir,
		"boards", len(boards), "solutions", solutions)
}

// forwardTask passes boards that arrived while leaving on to the heir.
func (n *Node) forwardTask(m transport.Msg) {
	if len(m.Boards) == 0 && m.Solutions == 0 {
		return
	}
	if n.heir == "" {
		n.log.Warn("TASK dropped, no heir", "lc", n.clock.Now(), "from", m.From, "boards", len(m.Boards))
		return
	}
	to := n.heir
	if m.From == n.heir {
		// From our own heir: it is leaving too (it handed its boards over
		// to us). Sent back, the boards would bounce between us for ever.
		to = n.otherHeir()
	}
	if to == "" {
		n.log.Warn("TASK dropped, no heir", "lc", n.clock.Now(), "from", m.From, "boards", len(m.Boards))
		return
	}
	// The boards keep the computation they came with.
	n.send(to, transport.Msg{Type: transport.TypeTask, N: m.N, Boards: m.Boards, Solutions: m.Solutions, Compute: m.Compute})
	n.log.Info("TASK_FORWARDED", "lc", n.clock.Now(), "from", m.From, "to", to,
		"boards", len(m.Boards), "solutions", m.Solutions)
}

// otherHeir returns a node to pass work to other than the heir: another
// neighbor, else the leader; "" if there is none.
func (n *Node) otherHeir() string {
	for _, nb := range n.neighborList() {
		if nb != n.heir && nb != n.ID {
			return nb
		}
	}
	if l := n.mem.leader; l != "" && l != n.ID && l != n.heir {
		return l
	}
	return ""
}

// sendLeave tells the leader, through the heir, that we leave;
// repeated until LEAVE_ACK.
func (n *Node) sendLeave() {
	to := n.heir
	if to == "" || (n.leaveSent && n.mem.leader != "" && n.mem.leader != n.ID) {
		// no heir, or a resend: the heir may be dead or leaving itself, so
		// go to the leader directly (the boards went to the heir long ago)
		to = n.mem.leader
	}
	if to != "" {
		// To the heir, after the TASK with the boards: both wait in the heir's
		// queue in this order, so it has the boards before it learns of the
		// leave. A heir that is not the leader passes LEAVE on.
		n.send(to, transport.Msg{Type: transport.TypeLeave, Node: n.ID})
		n.log.Info("LEAVE_SENT", "lc", n.clock.Now(), "to", to, "leader", n.mem.leader)
	}
	n.leaveSent = true
	n.leaveRetry = time.Now().Add(n.mem.failureTimeout)
}

// leaveTick runs on every heartbeat tick while leaving. A leaving node
// sends no heartbeats, so the leader does not take it back as a member.
func (n *Node) leaveTick(now time.Time) {
	switch {
	case !n.leaveAt.IsZero():
		if now.After(n.leaveAt) {
			n.exit = true
		}
	case now.After(n.leaveRetry):
		n.sendLeave() // no LEAVE_ACK yet: lost, or the leader changed
	}
}

// dispatchLeaving handles messages while leaving: boards go to the heir,
// work requests get an empty TASK, everything else is ignored.
func (n *Node) dispatchLeaving(m transport.Msg) {
	switch m.Type {
	case transport.TypeTask:
		if n.epochCurrent(m) {
			n.onTask(m)
			if !n.leaveSent && !n.waitingForWork {
				n.sendLeave() // the answer we waited for came
			}
		}
	case transport.TypeWorkRequest:
		if n.epochCurrent(m) {
			n.onWorkRequest(m)
		}
	case transport.TypeLeaveAck:
		n.leaveAt = time.Now().Add(n.mem.failureTimeout)
		n.log.Info("LEAVE_ACK", "lc", n.clock.Now(), "from", m.From)
	case transport.TypeCoordinator:
		n.mem.leader = m.From // send the next LEAVE there
	case transport.TypeComputeStart:
		n.onComputeStart(m) // only passed on: the work is handed over
	case transport.TypeLeave:
		// A neighbor leaves through us while we leave too: pass it on to
		// the leader, or it never gets its LEAVE_ACK.
		n.onLeave(m)
	case transport.TypeNodeDown:
		// Our heir died: hand later work to another node and tell the
		// leader directly.
		if m.Node == n.heir {
			n.heir = n.otherHeir()
			n.log.Info("HEIR_CHANGED", "lc", n.clock.Now(), "dead", m.Node, "heir", n.heir)
			n.sendLeave()
		}
	case transport.TypeRollback:
		// A rollback planned before our LEAVE gives us a part again. The
		// heir must be among the live members it lists: it may be the dead
		// node the rollback is for (e.g. a dead leader, noticed by timeout,
		// without a NODE_DOWN).
		n.onRollback(m)
		if !slices.Contains(m.Members, n.heir) {
			n.heir = m.From
			for _, nb := range n.neighborList() {
				if nb != n.ID && slices.Contains(m.Members, nb) {
					n.heir = nb
					break
				}
			}
			n.log.Info("HEIR_CHANGED", "lc", n.clock.Now(), "heir", n.heir, "reason", "rollback")
		}
		n.handOver()
	default:
		n.log.Debug("LEAVING, message ignored", "lc", n.clock.Now(), "from", m.From, "type", m.Type)
	}
}

// onLeave handles LEAVE of node m.Node. The heir forwards it to the
// leader; the leader removes the node without a rollback and tells
// everybody.
func (n *Node) onLeave(m transport.Msg) {
	if !n.isLeader() {
		if n.mem.leader != "" {
			n.send(n.mem.leader, transport.Msg{Type: transport.TypeLeave, Node: m.Node})
			n.log.Info("LEAVE_FORWARDED", "lc", n.clock.Now(), "node", m.Node, "to", n.mem.leader)
		} // during an election the leaving node sends LEAVE again later
		return
	}
	if n.mem.members[m.Node] {
		n.removeMember(m.Node, false, 0)
		for _, to := range n.memberList() {
			if to != n.ID {
				n.send(to, transport.Msg{Type: transport.TypeNodeLeft, Node: m.Node})
			}
		}
	}
	n.send(m.Node, transport.Msg{Type: transport.TypeLeaveAck})
}

// onNodeLeft removes a node that left. If it was the leader, a new one
// is elected, without a rollback.
func (n *Node) onNodeLeft(m transport.Msg) {
	if m.Node == n.ID || !n.mem.members[m.Node] {
		return
	}
	wasLeader := m.Node == n.mem.leader
	n.removeMember(m.Node, false, 0)
	if wasLeader {
		n.mem.leader = ""
		n.startElection()
	}
}
