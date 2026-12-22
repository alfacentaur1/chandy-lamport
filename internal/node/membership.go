package node

import (
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// membership is what the node knows about the live nodes of the system.
// The leader is chosen by the bully election (election.go). Heartbeats
// detect failures. Membership messages go directly to node IDs, not
// along the edges of the graph.
type membership struct {
	members  map[string]bool      // live nodes, including this one
	down     map[string]bool      // nodes this node removed as dead
	leader   string               // current leader, "" during an election
	lastSeen map[string]time.Time // leader only: last HEARTBEAT arrived per node
	lastAck  time.Time            // non-leader: last HEARTBEAT_ACK from leader

	// Leader only (repair.go). Other nodes know just their own neighbors
	// (Node.Neighbors); graph holds only their own entry.
	graph  map[string][]string        // live node -> its neighbors, from heartbeats and the leader's own changes
	heard  map[string]bool            // members heard from since this node became the leader
	lostBy map[string]map[string]bool // dead node -> live nodes that lost it as a neighbor, not repaired yet
	hubOf  map[string]string          // dead node -> the hub its former neighbors were connected to

	// order is the succession order: after the leader fails, the first
	// live node in it becomes the leader. It starts as the sorted IDs of
	// the topology; a node that joins goes to its end, so it does not
	// take over just because of a smaller ID. The leader sends it in
	// every HEARTBEAT_ACK and JOIN_ACK, so all nodes have the same one.
	order []string

	heartbeatInterval time.Duration
	failureTimeout    time.Duration
}

// SetGraph takes the initial members from a graph (e.g. a topology
// file): its nodes. The edges are not kept: the node knows only its own
// neighbors, and the leader learns the rest from heartbeats. Call it
// before Run.
func (n *Node) SetGraph(g map[string][]string) {
	n.mem.members = map[string]bool{n.ID: true}
	for id := range g {
		n.mem.members[id] = true
	}
	n.mem.order = n.memberList()
	n.resetLeaderGraph()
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

// succession returns the live members in succession order. Members
// missing from the order come last, sorted by ID.
func (n *Node) succession() []string {
	list := n.memberList()
	slices.SortStableFunc(list, func(a, b string) int {
		ia, ib := n.rank(a), n.rank(b)
		switch {
		case ia < ib:
			return -1
		case ia > ib:
			return 1
		}
		return 0 // both missing: keep the ID order of memberList
	})
	return list
}

// rank returns the position of id in the succession order, or
// len(order) if it is not there.
func (n *Node) rank(id string) int {
	if i := slices.Index(n.mem.order, id); i >= 0 {
		return i
	}
	return len(n.mem.order)
}

// before reports whether a comes before b in the succession order.
func (n *Node) before(a, b string) bool {
	ia, ib := n.rank(a), n.rank(b)
	if ia != ib {
		return ia < ib
	}
	return a < b
}

// addMember marks id as live, e.g. when it talks to us again.
func (n *Node) addMember(id string) {
	n.mem.members[id] = true
	delete(n.mem.down, id)
}

// startMembership prepares the membership state. There is no leader
// until the first election ends. Called by Run at start.
func (n *Node) startMembership() {
	n.mem.lastAck = time.Now()
	n.mem.lastSeen = make(map[string]time.Time)
	n.mem.down = make(map[string]bool)
	n.mem.leader = ""
	n.epochMembers = n.memberList()
}

// heartbeatTick runs on every heartbeat tick.
func (n *Node) heartbeatTick() {
	if n.killed {
		return // no join, election, leave or termination work either
	}
	now := time.Now()
	if !n.checkTransport(now) {
		return // cut off: nobody to talk to, and silence says nothing about the others
	}
	if n.leaving {
		n.leaveTick(now)
		return
	}
	n.joinTick(now)
	n.electionTick(now)
	n.dropOldPartials()
	n.terminationTick(now)

	if len(n.mem.members) == 1 {
		n.probeDead(now) // alone: maybe the others went on without us
		return
	}
	if n.isLeader() { // im leader, check others
		n.checkMembers()
		return
	}
	if n.mem.leader == "" {
		return // election running, nobody to send a heartbeat to
	} // no leader

	// Neighbors and work counters for the leader; send adds our
	// computation, for a leader that has not heard of it yet.
	hb := transport.Msg{Type: transport.TypeHeartbeat, Neighbors: n.neighborList(), Down: n.lostList(),
		Pending: len(n.app.Pending), Processed: n.app.Processed}
	n.send(n.mem.leader, hb)

	if time.Since(n.mem.lastAck) > n.mem.failureTimeout { // no ack from leader, leader down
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
			n.removeMember(id, true, n.silentInc(id))
			n.broadcastNodeDown(id) // repair
		}
	}
}

// removeMember forgets a node that failed (failed = true, needs a
// rollback) or left (failed = false, handed its work over), repairs the
// graph around it and cleans up what depended on it. Every node calls it
// for every such node. deadInc is the incarnation that died (0 =
// unknown): its messages are dropped from now on. It is the one declared
// dead, never simply the last one heard of: that may already be a new
// incarnation of a node revived before its failure was noticed.
func (n *Node) removeMember(id string, failed bool, deadInc int64) {
	delete(n.mem.members, id)
	delete(n.mem.lastSeen, id)
	delete(n.term.reports, id)
	n.holders = slices.DeleteFunc(n.holders, func(h string) bool { return h == id }) // may come back empty
	event := "NODE_LEFT"
	if failed {
		n.mem.down[id] = true
		n.noteDeadInc(id, deadInc)
		event = "NODE_DOWN"
	}
	n.log.Info(event, "lc", n.clock.Tick(), "node", id, "members", n.memberList())

	if n.isLeader() {
		n.noteGone(id) // the repair follows (repairIfNeeded)
	}
	n.dropNeighbor(id)
	n.cleanupAfter(id, failed)
}

// broadcastNodeDown tells every live member that id is dead.
func (n *Node) broadcastNodeDown(id string) {
	for _, to := range n.memberList() {
		if to != n.ID {
			n.send(to, transport.Msg{Type: transport.TypeNodeDown, Node: id, DeadInc: n.deadInc[id]})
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
		n.addMember(m.From)
		if !slices.Contains(n.mem.order, m.From) {
			n.mem.order = append(n.mem.order, m.From)
		}
		n.log.Info("NODE_UP", "lc", n.clock.Now(), "node", m.From, "members", n.memberList())
	}
	n.mem.lastSeen[m.From] = time.Now()
	n.mem.heard[m.From] = true
	n.noteCompute(m)
	n.noteReport(m)

	// The sender's neighbors. The heartbeat may be older than our last
	// repair: drop dead nodes; the next one brings the new edges.
	var nbs []string
	for _, nb := range m.Neighbors {
		if n.mem.members[nb] {
			nbs = append(nbs, nb)
		}
	}
	n.mem.graph[m.From] = nbs
	for _, dead := range m.Down { // lost neighbors, waiting for a repair
		n.noteLost(m.From, dead)
	}

	n.send(m.From, n.heartbeatAck())
}

// heartbeatAck is the leader's answer to a HEARTBEAT: members, order,
// dead nodes, and whether the computation has ended. No graph: a node
// knows only its own neighbors.
func (n *Node) heartbeatAck() transport.Msg {
	return transport.Msg{
		Type:    transport.TypeHeartbeatAck,
		Members: n.memberList(),
		Order:   slices.Clone(n.mem.order),
		Down:    sortedKeys(n.mem.down),

		Terminated: n.term.terminated, // about our computation, which send adds
		Solutions:  n.term.total,
	}
}

// onHeartbeatAck takes the members and the leader from the leader's
// answer. Nodes the leader declared dead are removed first.
func (n *Node) onHeartbeatAck(m transport.Msg) {
	if slices.Contains(m.Down, n.ID) && !slices.Contains(m.Members, n.ID) {
		n.restart(m.From, "HEARTBEAT_ACK lists this node as dead")
		return
	}
	n.mem.lastAck = time.Now()

	for _, id := range m.Down {
		if id != n.ID && n.mem.members[id] {
			n.removeMember(id, true, 0) // incarnation unknown here; NODE_DOWN carries it
		}
	}

	n.mem.members = map[string]bool{n.ID: true}
	for _, id := range m.Members {
		n.addMember(id)
	}
	if len(m.Order) > 0 {
		n.mem.order = slices.Clone(m.Order)
	}

	if n.mem.leader != m.From {
		if n.isLeader() {
			n.resetLeaderGraph() // no longer the leader: forget the graph
		}
		n.mem.leader = m.From
		n.log.Info("LEADER_CHANGED", "lc", n.clock.Now(), "leader", m.From)
	}
	n.noteCompute(m)
	n.onTerminationAck(m)
}

// onNodeDown handles the leader's message that a node is dead.
func (n *Node) onNodeDown(m transport.Msg) {
	if m.Node == n.ID {
		n.log.Warn("NODE_DOWN about myself ignored", "lc", n.clock.Now(), "from", m.From)
		return
	}
	n.noteDeadInc(m.Node, m.DeadInc)
	if !n.mem.members[m.Node] {
		return // already removed
	}
	wasLeader := m.Node == n.mem.leader
	n.removeMember(m.Node, true, m.DeadInc)
	if wasLeader {
		n.mem.leader = "" // no heartbeats to the dead leader during the election
		n.startElection()
	}
}

// sortedKeys returns the keys of m, sorted.
func sortedKeys(m map[string]bool) []string {
	list := make([]string, 0, len(m))
	for id := range m {
		list = append(list, id)
	}
	slices.Sort(list)
	return list
}
