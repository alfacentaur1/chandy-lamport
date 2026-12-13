package node

import (
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Incarnations, duplicates, losing the connection and fencing.
//
// A failure looks the same to the others whatever caused it: POST /kill,
// a crashed process, a switched-off machine or a cut network. The node
// goes silent, the leader declares it dead (NODE_DOWN) and the rollback
// gives its work to the others. What differs is what the node does when
// it can talk again:
//
//   - A killed node (POST /revive) or a restarted process (-join) knows
//     it lost its state: it starts a new incarnation, purges its queue
//     and joins again.
//   - A node that was only cut off (network, broker) still has its old
//     state, which the rollback has already given to the others. It
//     must not continue with it (a "zombie" would count work twice), so
//     it is fenced: the first node that knows it is dead and hears from
//     it - the leader on its HEARTBEAT, ELECTION or COORDINATOR -
//     answers FENCED, and the node restarts like a revived one. A
//     HEARTBEAT_ACK that lists it as dead and a ROLLBACK without it
//     prove the same and have the same effect.
//
// While the transport is disconnected the node does no failure
// detection, election or work requests: silence then says nothing about
// the others. When it is back, it gives every timeout a fresh start, and
// a leader announces itself again (COORDINATOR), so a new leader elected
// meanwhile fences it.
//
// Every message carries its sender's incarnation and number (Inc, Seq).
// Messages of one sender arrive in order, so a message that is not newer
// than the last one from its sender is a duplicate (RabbitMQ delivers a
// message again when the acknowledgement was lost) or comes from an
// older incarnation; it is dropped.

// msgOrder is the incarnation and number of a sender's newest message,
// and the incarnation before it.
type msgOrder struct {
	inc  int64
	seq  uint64
	prev int64
}

// newIncarnation starts a new incarnation: messages are numbered from 1.
func (n *Node) newIncarnation() {
	n.inc = time.Now().UnixNano()
	n.seq = 0
}

// firstDelivery reports whether m is new: not a duplicate, not from an
// older incarnation of its sender and not from an incarnation that was
// declared dead (e.g. a COORDINATOR a fenced node sent just before it
// was fenced, arriving after its new incarnation joined). Messages
// without an incarnation (from the collector or tests) always are.
func (n *Node) firstDelivery(m transport.Msg) bool {
	if m.Inc == 0 {
		return true
	}
	if m.Inc <= n.deadInc[m.From] && m.Type != transport.TypeFenced {
		if n.mem.down[m.From] && m.Type != transport.TypeJoin {
			n.fromDeadNode(m) // still dead: the leader fences it
		} else {
			n.log.Debug("DEAD_INCARNATION, message dropped", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
				"inc", m.Inc)
		}
		return false
	}
	last := n.lastFrom[m.From]
	switch {
	case m.Inc < last.inc:
		n.log.Debug("OLD_INCARNATION, message dropped", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
			"inc", m.Inc, "current", last.inc)
		return false
	case m.Inc == last.inc && m.Seq <= last.seq:
		n.log.Warn("DUPLICATE, message dropped", "lc", n.clock.Now(), "from", m.From, "type", m.Type,
			"seq", m.Seq, "last", last.seq)
		return false
	}
	prev := last.prev
	if m.Inc != last.inc {
		prev = last.inc
	}
	n.lastFrom[m.From] = msgOrder{m.Inc, m.Seq, prev}
	if m.Type != transport.TypeJoin {
		n.workInc[m.From] = m.Inc
	}
	return true
}

// silentInc returns the incarnation of id that went silent: the one of
// its last message other than JOIN. A JOIN may already come from a new
// incarnation (revived before its failure was noticed), which is alive.
func (n *Node) silentInc(id string) int64 {
	return n.workInc[id]
}

// noteDeadInc remembers that incarnation inc of node id is dead.
func (n *Node) noteDeadInc(id string, inc int64) {
	if inc > n.deadInc[id] {
		n.deadInc[id] = inc
	}
}

// purgeQueue drops the messages waiting for this node.
func (n *Node) purgeQueue() {
	if err := n.tr.Purge(n.ID); err != nil {
		n.log.Warn("PURGE failed", "lc", n.clock.Now(), "err", err)
		return
	}
	n.log.Info("QUEUE_PURGED", "lc", n.clock.Now())
}

// checkTransport notices when the transport loses or regains the
// connection, and reports whether it is connected. Called on every
// heartbeat tick.
func (n *Node) checkTransport(now time.Time) bool {
	up := n.tr.Connected(n.ID)
	switch {
	case !up && n.netUp:
		n.netUp, n.netDownAt = false, now
		n.log.Warn("TRANSPORT_DOWN", "lc", n.clock.Tick(), "leader", n.mem.leader)
	case up && !n.netUp:
		n.netUp = true
		n.log.Warn("TRANSPORT_UP", "lc", n.clock.Tick(), "outage", now.Sub(n.netDownAt).Round(time.Millisecond))
		n.afterOutage(now)
	}
	return up
}

// afterOutage gives every timeout a fresh start after the connection
// came back, and a leader announces itself again: if the others have
// elected a new leader meanwhile, it answers FENCED.
func (n *Node) afterOutage(now time.Time) {
	n.mem.lastAck = now
	for id := range n.mem.members {
		if id != n.ID {
			n.mem.lastSeen[id] = now
		}
	}
	if n.elect.electing {
		n.elect.electionDeadline = now.Add(n.elect.timeout)
	}
	if n.elect.waitingCoordinator {
		n.elect.coordinatorDeadline = now.Add(n.elect.timeout)
	}
	if n.joining != nil {
		n.joining.deadline = now // JOIN again at once
	}
	if n.isLeader() {
		for _, id := range n.memberList() {
			if id != n.ID {
				n.send(id, transport.Msg{Type: transport.TypeCoordinator})
			}
		}
		n.log.Info("LEADER_ANNOUNCED", "lc", n.clock.Now(), "members", n.memberList())
	}
}

// fromDeadNode handles a message from a node this node declared dead.
// It is dropped; the leader answers FENCED (at most once per heartbeat
// interval per node), so the node restarts and joins again.
func (n *Node) fromDeadNode(m transport.Msg) {
	n.log.Info("DEAD_NODE_MESSAGE dropped", "lc", n.clock.Now(), "from", m.From, "type", m.Type)
	if !n.isLeader() {
		return
	}
	if len(n.mem.members) == 1 && n.before(m.From, n.ID) {
		// Two lone leaders that declared each other dead (probeDead):
		// only the one first in the order fences the other; fencing
		// each other, both would wait to join through a joining node.
		return
	}
	if last, ok := n.fencedSent[m.From]; ok && time.Since(last) < n.mem.heartbeatInterval {
		return
	}
	n.fencedSent[m.From] = time.Now()
	n.send(m.From, transport.Msg{Type: transport.TypeFenced})
	n.log.Warn("FENCED_SENT", "lc", n.clock.Now(), "to", m.From)
}

// probeDead runs on a leader that is alone but declared other nodes
// dead: it may be the one that was cut off (e.g. a starved process whose
// transport stayed connected), while the others went on with a new
// leader. Nobody talks to it then: it sends nothing alone, and the
// others drop its messages. So once per failure timeout it announces
// itself (COORDINATOR) to the nodes it declared dead; a leader among
// them fences it, and it joins again. Nodes that are really dead lose
// nothing. Called on every heartbeat tick.
func (n *Node) probeDead(now time.Time) {
	if !n.isLeader() || len(n.mem.down) == 0 || now.Before(n.nextProbe) {
		return
	}
	n.nextProbe = now.Add(n.mem.failureTimeout)
	dead := sortedKeys(n.mem.down)
	for _, id := range dead {
		n.send(id, transport.Msg{Type: transport.TypeCoordinator})
	}
	n.log.Info("LONE_LEADER_PROBE", "lc", n.clock.Now(), "to", dead)
}

// onFenced restarts the node: the leader declared it dead.
func (n *Node) onFenced(m transport.Msg) {
	n.restart(m.From, "FENCED by "+m.From)
}

// restart makes a node that was declared dead start again like a
// revived one: new incarnation, empty queue, no state, join through via
// (else the last leader or a former neighbor). A joining or killed node
// is restarting already and ignores it.
func (n *Node) restart(via, reason string) {
	if n.joining != nil || n.killed {
		return
	}
	if via == "" || via == n.ID {
		via = n.reviveVia()
	}
	former := append(n.memberList(), n.neighborList()...) // where else it may join (resolveJoin)
	n.newIncarnation()
	n.log.Warn("FENCED", "lc", n.clock.Tick(), "reason", reason, "via", via, "inc", n.inc)
	n.purgeQueue()
	n.clearState()
	if via != "" && via != n.ID {
		n.startJoin(via)
		n.addJoinCandidates(former...)
	}
}
