package node

import (
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Bully election where the node first in the succession order wins
// (membership.order). For the nodes of the topology this is the
// smallest ID; nodes that joined later come after them.
//
// Messages go straight to member IDs through the transport, not along
// the graph edges, so the election works on any topology, even when
// the graph is split by a failure. Timeouts are checked on the
// heartbeat tick (electionTick), so everything runs in the event loop.

// election is the node's state of a running election.
type election struct {
	electing            bool      // ELECTION sent, waiting for OK
	electionDeadline    time.Time // when to give up waiting for OK
	waitingCoordinator  bool      // got OK, waiting for COORDINATOR
	coordinatorDeadline time.Time // when to give up waiting for COORDINATOR

	timeout time.Duration // how long to wait for OK and for COORDINATOR
}

// smallerMembers returns the live members before us in the succession order.
func (n *Node) smallerMembers() []string {
	var list []string
	for _, id := range n.succession() {
		if id == n.ID {
			break
		}
		list = append(list, id)
	}
	return list
}

// startElection asks every smaller member whether it is alive. With no
// smaller member, this node is the leader at once. Does nothing if an
// election is already running here.
func (n *Node) startElection() {
	if n.elect.electing || n.elect.waitingCoordinator {
		return
	}
	n.mem.leader = ""

	smaller := n.smallerMembers()
	n.log.Info("ELECTION_START", "lc", n.clock.Tick(), "asking", smaller)
	if len(smaller) == 0 {
		n.becomeCoordinator()
		return
	}

	for _, id := range smaller {
		n.send(id, transport.Msg{Type: transport.TypeElection})
		n.log.Debug("ELECTION_SENT", "lc", n.clock.Now(), "to", id)
	}
	n.elect.electing = true
	n.elect.electionDeadline = time.Now().Add(n.elect.timeout)
}

// becomeCoordinator makes this node the leader and tells all members.
// Every other member gets a fresh lastSeen, so nobody is declared dead
// before it could send a heartbeat to the new leader.
func (n *Node) becomeCoordinator() {
	n.elect.electing = false
	n.elect.waitingCoordinator = false
	if n.mem.leader != n.ID {
		n.resetLeaderGraph() // learned from the members' heartbeats; repairs wait for all of them
	}
	n.mem.leader = n.ID

	now := time.Now()
	for _, id := range n.memberList() {
		if id != n.ID {
			n.mem.lastSeen[id] = now
		}
	}
	// send msg to all with my id as leader
	n.log.Info("LEADER_ELECTED", "lc", n.clock.Tick(), "leader", n.ID, "members", n.memberList())

	for _, id := range n.memberList() {
		if id != n.ID {
			n.send(id, transport.Msg{Type: transport.TypeCoordinator})
		}
	}
	// The old leader may have died right after it detected termination.
	n.clearReports()
	n.checkTermination()
	n.syncKeepers() // the new successor may not hold the last complete snapshot
}

// electionTick checks the election timeouts. Called on every heartbeat tick.
func (n *Node) electionTick(now time.Time) {
	switch {
	case n.elect.electing && now.After(n.elect.electionDeadline):
		// No smaller node answered, so they are all dead and we win.
		dead := n.smallerMembers()
		for _, id := range dead {
			n.removeMember(id, true, n.silentInc(id))
		}
		n.becomeCoordinator()
		for _, id := range dead {
			n.broadcastNodeDown(id)
		}

	case n.elect.waitingCoordinator && now.After(n.elect.coordinatorDeadline):
		// The node that answered OK died before announcing itself.
		n.log.Info("COORDINATOR timeout, new election", "lc", n.clock.Now())
		n.elect.waitingCoordinator = false
		n.startElection()
	}
}

// onElection answers an ELECTION from a node with a bigger ID: OK means
// "I am alive and smaller, I take over". Then this node runs its own
// election, unless it already runs one or is the leader.
func (n *Node) onElection(m transport.Msg) {
	n.addMember(m.From) // it is alive, it just talked to us
	n.send(m.From, transport.Msg{Type: transport.TypeOK})

	if n.isLeader() {
		// A node sends no heartbeats while it runs an election, but it
		// asks the leader too: count that as a sign of life, so a series
		// of elections (e.g. at start) does not get it declared dead.
		n.mem.lastSeen[m.From] = time.Now()
		// Already the leader: just tell the asking node.
		n.send(m.From, transport.Msg{Type: transport.TypeCoordinator})
		return
	}
	n.startElection()
}

// onOK handles an OK: a smaller node is alive and will become the leader,
// so wait for its COORDINATOR.
func (n *Node) onOK(m transport.Msg) {
	n.log.Info("OK_RECV", "lc", n.clock.Now(), "from", m.From)
	if !n.elect.electing {
		return // late OK, election already decided
	}
	n.elect.electing = false
	n.elect.waitingCoordinator = true
	n.elect.coordinatorDeadline = time.Now().Add(n.elect.timeout)
}

// onCoordinator handles a COORDINATOR. A sender before us in the
// succession order becomes the leader. A sender after us cannot be the
// leader while this node is alive, so this node starts an election and
// bullies it.
func (n *Node) onCoordinator(m transport.Msg) {
	n.log.Info("COORDINATOR_RECV", "lc", n.clock.Now(), "from", m.From)
	n.addMember(m.From)

	if n.before(n.ID, m.From) {
		n.startElection()
		return
	}

	old := n.mem.leader
	if old == n.ID {
		n.resetLeaderGraph() // no longer the leader: forget the graph
	}
	n.elect.electing = false
	n.elect.waitingCoordinator = false
	n.mem.leader = m.From
	n.mem.lastAck = time.Now() // give the new leader a full timeout
	if old != m.From {
		n.log.Info("LEADER_CHANGED", "lc", n.clock.Now(), "leader", m.From, "old", old)
	}
}

// onLeaderDown is called when the leader stopped answering heartbeats.
// when by default 6s didnt receive ack, remove old mem leader, start election
func (n *Node) onLeaderDown() {
	old := n.mem.leader
	n.log.Info("LEADER_DOWN", "lc", n.clock.Tick(), "leader", old)
	n.mem.leader = ""
	if n.mem.members[old] {
		n.removeMember(old, true, n.silentInc(old))
	}
	n.startElection()
}
