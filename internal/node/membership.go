package node

import (
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Default heartbeat timing.
const (
	defaultHeartbeatInterval = time.Second
	defaultFailureTimeout    = 3 * defaultHeartbeatInterval
)

// membership is what the node knows about the live nodes of the system.
// The leader is the live node with the smallest ID. Membership messages
// go directly to node IDs, not along the edges of the graph.
type membership struct {
	members     map[string]bool      // live nodes, including this one
	leader      string               // current leader
	lastSeen    map[string]time.Time // leader only: last HEARTBEAT per node
	lastAck     time.Time            // non-leader: last HEARTBEAT_ACK
	neighborsOf map[string][]string  // leader only: neighbors reported in heartbeats (for step 2)

	heartbeatInterval time.Duration
	failureTimeout    time.Duration
}

// SetMembers sets the initial set of live nodes. The node itself is
// always included. Call it before Run.
func (n *Node) SetMembers(ids []string) {
	n.mem.members = map[string]bool{n.ID: true}
	for _, id := range ids {
		n.mem.members[id] = true
	}
}

// SetHeartbeat sets how often heartbeats are sent and after how long
// without one a node is considered dead. Call it before Run.
func (n *Node) SetHeartbeat(interval, timeout time.Duration) {
	n.mem.heartbeatInterval = interval
	n.mem.failureTimeout = timeout
}

// isLeader reports whether this node is the leader.
func (n *Node) isLeader() bool {
	return n.mem.leader == n.ID
}

// memberList returns the live nodes, sorted.
func (n *Node) memberList() []string {
	list := make([]string, 0, len(n.mem.members))
	for id := range n.mem.members {
		list = append(list, id)
	}
	slices.Sort(list)
	return list
}

// startMembership chooses the first leader. Called by Run at start.
func (n *Node) startMembership() {
	n.mem.lastAck = time.Now()
	n.mem.lastSeen = make(map[string]time.Time)
	n.mem.neighborsOf = make(map[string][]string)
	n.mem.leader = n.memberList()[0]
	if n.isLeader() {
		n.becomeLeader()
	}
}

// becomeLeader makes this node the leader. Every other member gets a
// fresh lastSeen, so nobody is declared dead before it could answer.
func (n *Node) becomeLeader() {
	n.mem.leader = n.ID
	now := time.Now()
	for _, id := range n.memberList() {
		if id != n.ID {
			n.mem.lastSeen[id] = now
		}
	}
	n.log.Info("LEADER_ELECTED", "lc", n.clock.Tick(), "leader", n.ID, "members", n.memberList())
}

// electLeader picks the member with the smallest ID as the leader.
func (n *Node) electLeader() {
	newLeader := n.memberList()[0]
	if newLeader == n.ID {
		if !n.isLeader() {
			n.becomeLeader()
		}
		return
	}
	if newLeader != n.mem.leader {
		n.mem.leader = newLeader
		n.mem.lastAck = time.Now() // give the new leader a full timeout to answer
		n.log.Info("LEADER_CHANGED", "lc", n.clock.Tick(), "leader", newLeader)
	}
}

// heartbeatTick runs on every heartbeat tick.
func (n *Node) heartbeatTick() {
	if len(n.mem.members) == 1 {
		return // alone: leader of itself, nobody to talk to
	}
	if n.isLeader() {
		n.checkMembers()
		return
	}

	n.send(n.mem.leader, transport.Msg{Type: transport.TypeHeartbeat, Neighbors: n.neighborList()})

	if time.Since(n.mem.lastAck) > n.mem.failureTimeout {
		old := n.mem.leader
		delete(n.mem.members, old)
		n.log.Info("LEADER_DOWN", "lc", n.clock.Tick(), "leader", old)
		n.electLeader()
		if n.isLeader() {
			n.broadcastNodeDown(old)
		}
	}
}

// checkMembers runs on the leader: every member that has not sent a
// heartbeat for longer than failureTimeout is declared dead.
func (n *Node) checkMembers() {
	for _, id := range n.memberList() {
		if id == n.ID {
			continue
		}
		seen, ok := n.mem.lastSeen[id]
		if !ok {
			n.mem.lastSeen[id] = time.Now() // new to us, give it time
			continue
		}
		if time.Since(seen) > n.mem.failureTimeout {
			n.removeMember(id)
			n.broadcastNodeDown(id)
		}
	}
}

// removeMember forgets a dead node and logs what step 2 will have to do.
func (n *Node) removeMember(id string) {
	delete(n.mem.members, id)
	delete(n.mem.lastSeen, id)
	delete(n.mem.neighborsOf, id)
	n.log.Info("NODE_DOWN", "lc", n.clock.Tick(), "node", id, "members", n.memberList())
	if n.Neighbors[id] {
		// TODO (step 2): remove the edge and reconnect the graph.
		n.log.Info("NEIGHBOR_DOWN, topology repair not implemented yet", "lc", n.clock.Now(), "node", id)
	}
}

// broadcastNodeDown tells every live member that id is dead.
func (n *Node) broadcastNodeDown(id string) {
	for _, to := range n.memberList() {
		if to != n.ID {
			n.send(to, transport.Msg{Type: transport.TypeNodeDown, Node: id})
		}
	}
}

// onHeartbeat handles a HEARTBEAT, which only the leader should get.
func (n *Node) onHeartbeat(m transport.Msg) {
	if !n.isLeader() {
		if n.memberList()[0] != n.ID {
			n.log.Warn("HEARTBEAT ignored, not the leader", "lc", n.clock.Now(),
				"from", m.From, "leader", n.mem.leader)
			return
		}
		n.becomeLeader() // the sender already sees me as the leader, and I am the smallest
	}

	if !n.mem.members[m.From] {
		n.mem.members[m.From] = true
		n.log.Info("NODE_UP", "lc", n.clock.Now(), "node", m.From, "members", n.memberList())
	}
	n.mem.lastSeen[m.From] = time.Now()
	n.mem.neighborsOf[m.From] = m.Neighbors

	n.send(m.From, transport.Msg{Type: transport.TypeHeartbeatAck, Members: n.memberList()})
}

// onHeartbeatAck takes the members and the leader from the leader's answer.
func (n *Node) onHeartbeatAck(m transport.Msg) {
	n.mem.lastAck = time.Now()

	n.mem.members = map[string]bool{n.ID: true}
	for _, id := range m.Members {
		n.mem.members[id] = true
	}

	if n.mem.leader != m.From {
		n.mem.leader = m.From
		n.log.Info("LEADER_CHANGED", "lc", n.clock.Now(), "leader", m.From)
	}
}

// onNodeDown handles the leader's message that a node is dead.
func (n *Node) onNodeDown(m transport.Msg) {
	if m.Node == n.ID {
		n.log.Warn("NODE_DOWN about myself ignored", "lc", n.clock.Now(), "from", m.From)
		return
	}
	if !n.mem.members[m.Node] {
		return // already removed
	}
	wasLeader := m.Node == n.mem.leader
	n.removeMember(m.Node)
	if wasLeader {
		n.electLeader()
	}
}
