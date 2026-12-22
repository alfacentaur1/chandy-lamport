package node

import (
	"fmt"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Simulated crash (POST /kill) and return (POST /revive).
//
// A killed node keeps running, but it is cut off from the other nodes
// exactly like a crashed process or a switched-off machine: it stops
// consuming its queue (StopConsuming), so the messages for it stay in
// the queue on the broker; send drops every outgoing message; step and
// heartbeatTick do nothing. The REST API keeps working.
//
// A revived node has lost its state, like a restarted process. It
// starts a new incarnation (fence.go), drops what waited in its queue
// for the old one (Purge), consumes again, clears the computation and
// the membership and joins again (join.go). The others need nothing
// new: before they detected the failure, the leader's onJoin removes the
// old member as failed (NODE_DOWN, rollback) and adds it again; after
// it, this is an ordinary join.

// Kill cuts the node off from the other nodes. Safe to call from other
// goroutines.
func (n *Node) Kill() error {
	var err error
	if !n.Do(func() { err = n.kill() }) {
		return ErrStopped
	}
	return err
}

// kill sets the switch that send, handle and the ticks check.
func (n *Node) kill() error {
	if n.killed {
		return ErrKilled
	}
	n.killed = true
	n.msgs = nil // the event loop no longer reads the transport
	if err := n.tr.StopConsuming(n.ID); err != nil {
		n.log.Error("KILL stop consuming failed", "lc", n.clock.Now(), "err", err)
	}
	// What it holds is lost to the others until the rollback after its failure.
	n.log.Info("KILLED", "lc", n.clock.Tick(), "leader", n.mem.leader, "neighbors", n.neighborList(),
		"pending", len(n.app.Pending), "solutions", n.app.Solutions)
	return nil
}

// Revive restores the communication of a killed node and joins the
// system again through via, or, with via "", through the last leader
// the node knew or its first former neighbor. It does not wait for the
// JOIN_ACK and returns the node it joins through. Safe to call from
// other goroutines.
func (n *Node) Revive(via string) (string, error) {
	var err error
	if !n.Do(func() { via, err = n.revive(via) }) {
		return "", ErrStopped
	}
	return via, err
}

// revive clears the state of the killed node and starts the join.
func (n *Node) revive(via string) (string, error) {
	if !n.killed {
		return "", ErrNotKilled
	}
	if via == "" {
		via = n.reviveVia()
	}
	if via == "" || via == n.ID {
		return "", ErrNoVia
	}

	n.log.Info("REVIVE_START", "lc", n.clock.Tick(), "via", via, "inc", n.inc)
	n.purgeQueue() // sent to the old incarnation, before consuming again
	msgs, err := n.tr.Consume(n.ID)
	if err != nil {
		return "", fmt.Errorf("consume again: %w", err) // stays killed
	}
	n.killed = false
	n.msgs = msgs
	former := append(n.memberList(), n.neighborList()...) // where else it may join, if via is gone too
	oldInc, pending, solutions := n.inc, len(n.app.Pending), n.app.Solutions
	n.newIncarnation()
	// The old state is dropped: its boards were given to the others by the
	// rollback after the failure, so keeping them would count them twice.
	n.log.Info("REVIVED", "lc", n.clock.Tick(), "via", via, "inc", n.inc, "oldInc", oldInc,
		"droppedPending", pending, "droppedSolutions", solutions)
	n.clearState()
	if _, err := n.startJoin(via); err != nil {
		return "", err // cannot happen: the node is alone now
	}
	n.addJoinCandidates(former...)
	return via, nil
}

// reviveVia returns the node to join through: the last leader the node
// knew, else its first former neighbor, else "".
func (n *Node) reviveVia() string {
	if n.mem.leader != "" && n.mem.leader != n.ID {
		return n.mem.leader
	}
	if nbs := n.neighborList(); len(nbs) > 0 {
		return nbs[0]
	}
	return ""
}

// clearState forgets everything a crash would lose: the computation,
// snapshots, waiting messages, termination, elections and the members.
// Snapshot IDs stay, so late MARKs of old snapshots are still ignored.
func (n *Node) clearState() {
	if n.snapshotActive() {
		n.abortSnapshot("revive")
	}
	n.app = AppState{}
	n.compute = transport.Compute{} // the JOIN_ACK brings the current one
	n.computeN = 0
	n.waitingForWork, n.workRequestTo = false, ""
	n.partials = make(map[int]*partialSnapshot)
	n.lastComplete = completeSnapshot{}
	n.holders = nil
	n.deferred = nil
	n.needRollback = false
	n.term = termination{}

	n.joining = nil
	n.leaving, n.heir, n.leaveSent = false, "", false
	n.leaveAt, n.leaveRetry = time.Time{}, time.Time{}

	n.elect = election{timeout: n.elect.timeout}
	n.Neighbors = make(map[string]bool)
	n.lost = make(map[string]bool)
	n.mem.members = map[string]bool{n.ID: true}
	n.resetLeaderGraph()
	n.mem.order = []string{n.ID}
	n.deadInc = make(map[string]int64) // what it knew of dead incarnations is gone too
	n.joinedInc = make(map[string]int64)
	n.workInc = make(map[string]int64)
	n.startMembership() // no leader, empty lastSeen and down
}

// dropKilled reports whether m must be dropped because the node is killed.
func (n *Node) dropKilled(m transport.Msg, dir string) bool {
	if n.killed {
		n.log.Debug("KILLED, message dropped", "lc", n.clock.Now(), "dir", dir, "type", m.Type)
	}
	return n.killed
}
