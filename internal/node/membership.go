package node

import (
	"fmt"
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Timing of heartbeats and elections. All nodes must use the same values,
// so they are constants, not flags.
const (
	defaultHeartbeatInterval = time.Second
	defaultFailureTimeout    = 3 * defaultHeartbeatInterval
	defaultElectionTimeout   = time.Second // how long to wait for OK and for COORDINATOR
)

// FailureTimeout is how long a node may stay silent before it is
// considered dead. The API uses it to reject too large message delays.
const FailureTimeout = defaultFailureTimeout

// CheckDelays returns an error if message delays this large could make
// a heartbeat round trip (2 × (send + recv + jitter)) take more than
// half the failure timeout, which would cause false failure detections.
func CheckDelays(send, recv, jitter time.Duration) error {
	if 2*(send+recv+jitter) > FailureTimeout/2 {
		return fmt.Errorf("delays too large: 2 × (send + recv + jitter) must be at most %v (failureTimeout / 2), otherwise they cause false failure detections",
			FailureTimeout/2)
	}
	return nil
}

// membership is what the node knows about the live nodes of the system.
// The leader is chosen by the bully election (election.go). Heartbeats
// detect failures. Membership messages go directly to node IDs, not
// along the edges of the graph.
type membership struct {
	members     map[string]bool      // live nodes, including this one
	leader      string               // current leader, "" during an election
	lastSeen    map[string]time.Time // leader only: last HEARTBEAT arrived per node
	lastAck     time.Time            // non-leader: last HEARTBEAT_ACK from leader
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

// SetHeartbeat sets the heartbeat interval, the failure timeout and the
// election timeout. It is only for tests, which need shorter times; in
// production it is never called and the constants above are used.
// Call it before Run. Bad values are a bug in the test, so it panics.
func (n *Node) SetHeartbeat(interval, failureTimeout, electionTimeout time.Duration) {
	if interval <= 0 {
		panic(fmt.Sprintf("SetHeartbeat: interval %v must be positive", interval))
	}
	if failureTimeout < 2*interval {
		panic(fmt.Sprintf("SetHeartbeat: failureTimeout %v must be at least 2 × interval %v", failureTimeout, interval))
	}
	if electionTimeout <= 0 || electionTimeout >= failureTimeout {
		panic(fmt.Sprintf("SetHeartbeat: electionTimeout %v must be positive and shorter than failureTimeout %v", electionTimeout, failureTimeout))
	}
	n.mem.heartbeatInterval = interval
	n.mem.failureTimeout = failureTimeout
	n.elect.timeout = electionTimeout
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

// startMembership prepares the membership state. There is no leader
// until the first election ends. Called by Run at start.
func (n *Node) startMembership() {
	n.mem.lastAck = time.Now()
	n.mem.lastSeen = make(map[string]time.Time)
	n.mem.neighborsOf = make(map[string][]string)
	n.mem.leader = ""
}

// heartbeatTick runs on every heartbeat tick.
func (n *Node) heartbeatTick() {
	n.electionTick(time.Now())

	if len(n.mem.members) == 1 {
		return // alone: leader of itself, nobody to talk to
	}
	if n.isLeader() {
		n.checkMembers()
		return
	}
	if n.mem.leader == "" {
		return // election running, nobody to send a heartbeat to
	}

	n.send(n.mem.leader, transport.Msg{Type: transport.TypeHeartbeat, Neighbors: n.neighborList()})

	if time.Since(n.mem.lastAck) > n.mem.failureTimeout {
		n.onLeaderDown()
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
		n.log.Warn("HEARTBEAT ignored, not the leader", "lc", n.clock.Now(),
			"from", m.From, "leader", n.mem.leader)
		return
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
		n.mem.leader = "" // no heartbeats to the dead leader during the election
		n.startElection()
	}
}
