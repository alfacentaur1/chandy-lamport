package node

import (
	"fmt"
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Timing of heartbeats and elections. All nodes must use the same values,
// so they are constants, not flags. They allow message delays of more
// than 1 s (CheckDelays).
const (
	defaultHeartbeatInterval = time.Second
	defaultFailureTimeout    = 6 * time.Second
	defaultElectionTimeout   = 3 * time.Second // how long to wait for OK and for COORDINATOR
)

// FailureTimeout is how long a node may stay silent before it is
// considered dead.
const FailureTimeout = defaultFailureTimeout

// CheckDelays returns an error if message delays this large could cause
// false failure detections or elections. With d = send + recv + jitter
// (the longest delay of one message), a round trip (2 × d) must be
// shorter than the election timeout, and a heartbeat interval plus a
// round trip shorter than the failure timeout: d < 1.5 s.
func CheckDelays(send, recv, jitter time.Duration) error {
	return checkDelays(send+recv+jitter, defaultHeartbeatInterval, defaultFailureTimeout, defaultElectionTimeout)
}

// checkDelays is CheckDelays for the given timing (tests use shorter ones).
func checkDelays(d, heartbeat, failureTimeout, electionTimeout time.Duration) error {
	if 2*d >= electionTimeout || heartbeat+2*d >= failureTimeout {
		return fmt.Errorf("delays too large: send + recv + jitter = %v must be under %v "+
			"(2 × it < electionTimeout %v and heartbeatInterval %v + 2 × it < failureTimeout %v), "+
			"otherwise they cause false failure detections",
			d, maxDelay(heartbeat, failureTimeout, electionTimeout), electionTimeout, heartbeat, failureTimeout)
	}
	return nil
}

// maxDelay returns the bound that send + recv + jitter must stay under.
func maxDelay(heartbeat, failureTimeout, electionTimeout time.Duration) time.Duration {
	return min(electionTimeout/2, (failureTimeout-heartbeat)/2)
}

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

	// graph is this node's copy of the graph of live nodes. The leader
	// builds it from heartbeats and sends it in every HEARTBEAT_ACK.
	// After a failure every node repairs its copy the same way (repair.go).
	graph map[string][]string

	// order is the succession order: after the leader fails, the first
	// live node in it becomes the leader. It starts as the sorted IDs of
	// the topology; a node that joins goes to its end, so it does not
	// take over just because of a smaller ID. The leader sends it in
	// every HEARTBEAT_ACK and JOIN_ACK, so all nodes have the same one.
	order []string

	heartbeatInterval time.Duration
	failureTimeout    time.Duration
}

// SetGraph sets the whole graph (e.g. from a topology file). Its nodes
// become the initial members. Call it before Run.
func (n *Node) SetGraph(g map[string][]string) {
	n.mem.graph = copyGraph(g)
	n.mem.graph[n.ID] = n.neighborList()
	n.mem.members = map[string]bool{n.ID: true}
	for id := range n.mem.graph {
		n.mem.members[id] = true
	}
	n.mem.order = n.memberList()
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
		return // alone: leader of itself, nobody to talk to
	} // im the only node
	if n.isLeader() { // im leader, check others
		n.checkMembers()
		return
	}
	if n.mem.leader == "" {
		return // election running, nobody to send a heartbeat to
	} // no leader

	// Neighbors and work counters for the leader; send adds our
	// computation, for a leader that has not heard of it yet.
	hb := transport.Msg{Type: transport.TypeHeartbeat, Neighbors: n.neighborList(),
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
			n.removeMember(id, true)
			n.broadcastNodeDown(id) // repair
		}
	}
}

// removeMember forgets a node that failed (failed = true, needs a
// rollback) or left (failed = false, handed its work over), repairs the
// graph around it and cleans up what depended on it. Every node calls it
// for every such node.
func (n *Node) removeMember(id string, failed bool) {
	delete(n.mem.members, id)
	delete(n.mem.lastSeen, id)
	delete(n.term.reports, id)
	n.holders = slices.DeleteFunc(n.holders, func(h string) bool { return h == id }) // may come back empty
	event := "NODE_LEFT"
	if failed {
		n.mem.down[id] = true
		n.noteDeadInc(id, n.lastFrom[id].inc)
		event = "NODE_DOWN"
	}
	n.log.Info(event, "lc", n.clock.Tick(), "node", id, "members", n.memberList())

	n.repairAfter(id)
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
	n.noteCompute(m)
	n.noteReport(m)

	// The heartbeat may be older than our last repair: drop dead nodes.
	var nbs []string
	for _, nb := range m.Neighbors {
		if n.mem.members[nb] {
			nbs = append(nbs, nb)
		}
	}
	n.mem.graph[m.From] = nbs

	n.send(m.From, transport.Msg{
		Type:    transport.TypeHeartbeatAck,
		Members: n.memberList(),
		Order:   slices.Clone(n.mem.order),
		Down:    sortedKeys(n.mem.down),
		Graph:   copyGraph(n.mem.graph),

		Terminated: n.term.terminated, // about our computation, which send adds
		Solutions:  n.term.total,
	})
}

// onHeartbeatAck takes the members, the graph and the leader from the
// leader's answer. Nodes the leader declared dead are removed (and the
// graph repaired) first, with our own graph, before it is replaced.
func (n *Node) onHeartbeatAck(m transport.Msg) {
	if slices.Contains(m.Down, n.ID) && !slices.Contains(m.Members, n.ID) {
		n.restart(m.From, "HEARTBEAT_ACK lists this node as dead")
		return
	}
	n.mem.lastAck = time.Now()

	for _, id := range m.Down {
		if id != n.ID && n.mem.members[id] {
			n.removeMember(id, true)
		}
	}

	n.mem.members = map[string]bool{n.ID: true}
	for _, id := range m.Members {
		n.addMember(id)
	}
	n.mem.graph = copyGraph(m.Graph)
	n.mem.graph[n.ID] = n.neighborList() // our own neighbors we know best
	if len(m.Order) > 0 {
		n.mem.order = slices.Clone(m.Order)
	}

	if n.mem.leader != m.From {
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
	n.removeMember(m.Node, true)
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
