package node

import (
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Joining a running system.
//
// The new node sends JOIN to any node it knows (via). A node that is not
// the leader answers JOIN_REDIRECT with the leader's ID ("" during an
// election: try again later). The leader adds the new node to the
// members, connects it to via and to the live node with the fewest
// neighbors (CONNECT), and sends it everything it needs in JOIN_ACK:
// members, succession order, graph, epoch, neighbors and N.
//
// The new node goes to the end of the succession order, so it never
// takes over the leadership just because of a smaller ID.

// JoinTimeout is how long POST /join waits for the JOIN_ACK.
const JoinTimeout = 15 * time.Second

// joinState is a join in progress on the new node.
type joinState struct {
	via      string        // node we join through
	deadline time.Time     // when to send JOIN to via again
	done     chan struct{} // closed on JOIN_ACK
}

// SetJoin makes the node join the system through via when it starts,
// instead of running an election. Call it before Run.
func (n *Node) SetJoin(via string) {
	n.joinVia = via
}

// Join joins a running system through via and waits for the leader's
// JOIN_ACK at most timeout. Safe to call from other goroutines.
func (n *Node) Join(via string, timeout time.Duration) error {
	var done chan struct{}
	var err error
	if !n.Do(func() { done, err = n.startJoin(via) }) {
		return ErrStopped
	}
	if err != nil {
		return err
	}
	select {
	case <-done:
		return nil
	case <-time.After(timeout):
		return ErrJoinTimeout
	case <-n.stopped:
		return ErrStopped
	}
}

// startJoin sends JOIN to via. A node that already knows other members
// is part of a system and cannot join another one.
func (n *Node) startJoin(via string) (chan struct{}, error) {
	if n.killed {
		return nil, ErrKilled
	}
	if n.joining != nil {
		// Already joining: wait for the same ACK. A different via
		// replaces the old one (it may be dead, e.g. the last leader
		// after /revive), and JOIN goes to it right away.
		if via != n.joining.via {
			n.joining.via = via
			n.sendJoin(via)
		}
		return n.joining.done, nil
	}
	if len(n.mem.members) > 1 {
		return nil, ErrAlreadyMember
	}
	if n.leaving {
		return nil, ErrLeaving
	}
	n.joining = &joinState{via: via, done: make(chan struct{})}
	n.mem.leader = "" // alone we were our own leader
	n.sendJoin(via)
	return n.joining.done, nil
}

// sendJoin sends JOIN to `to`; the reply is awaited until the deadline.
func (n *Node) sendJoin(to string) {
	n.joining.deadline = time.Now().Add(n.mem.failureTimeout)
	n.send(to, transport.Msg{Type: transport.TypeJoin, Node: n.joining.via})
	n.log.Info("JOIN_SENT", "lc", n.clock.Now(), "to", to, "via", n.joining.via)
}

// joinTick sends JOIN to via again when no answer came in time
// (lost message, dead node, or an election was running).
func (n *Node) joinTick(now time.Time) {
	if n.joining != nil && now.After(n.joining.deadline) {
		n.sendJoin(n.joining.via)
	}
}

// holdWhileJoining handles messages that come before the JOIN_ACK.
// Computation and snapshot messages from the new neighbors wait for it,
// so no WORK_REQUEST stays unanswered; the rest (e.g. old messages for a
// previous run with the same ID) is dropped.
func (n *Node) holdWhileJoining(m transport.Msg) {
	switch m.Type {
	case transport.TypeTask, transport.TypeWorkRequest, transport.TypeMark, transport.TypeSnapshotResult:
		n.deferred = append(n.deferred, m)
	default:
		n.log.Debug("JOINING, message dropped", "lc", n.clock.Now(), "from", m.From, "type", m.Type)
	}
}

// onJoin handles a JOIN. Only the leader adds the node; others redirect.
func (n *Node) onJoin(m transport.Msg) {
	if !n.isLeader() {
		n.send(m.From, transport.Msg{Type: transport.TypeJoinRedirect, Node: n.mem.leader})
		return
	}
	id := m.From
	if id == n.ID {
		return
	}
	if n.mem.members[id] {
		// Restarted before its failure was detected: its old state is
		// gone, so handle it as a failure first (rollback follows). The
		// dead incarnation is the one before this JOIN's.
		n.removeMember(id, true)
		n.deadInc[id] = n.lastFrom[id].prev
		n.broadcastNodeDown(id)
	}
	if n.snapshotActive() {
		n.abortSnapshot("join")
	}

	n.addMember(id)
	n.mem.lastSeen[id] = time.Now()
	n.mem.order = append(slices.DeleteFunc(n.mem.order, func(x string) bool { return x == id }), id)
	n.mem.graph[id] = nil

	nbs := n.pickNeighbors(id, m.Node)
	for _, nb := range nbs {
		addEdge(n.mem.graph, id, nb)
		if nb == n.ID {
			n.connect(id)
		} else {
			n.send(nb, transport.Msg{Type: transport.TypeConnect, Node: id})
		}
	}

	n.send(id, transport.Msg{
		Type:      transport.TypeJoinAck,
		Epoch:     n.epoch,
		Members:   n.memberList(),
		Order:     slices.Clone(n.mem.order),
		Graph:     copyGraph(n.mem.graph),
		Neighbors: nbs,
	})
	n.log.Info("NODE_JOINED", "lc", n.clock.Now(), "node", id, "neighbors", nbs, "members", n.memberList())
}

// pickNeighbors returns the neighbors for the new node id: via, if it
// is live, and the live nodes with the fewest neighbors (smallest ID on
// a tie) until there are two.
func (n *Node) pickNeighbors(id, via string) []string {
	var nbs []string
	if via != id && n.mem.members[via] {
		nbs = append(nbs, via)
	}
	for len(nbs) < 2 { // 1 node
		best := ""
		for _, c := range n.memberList() {
			if c == id || slices.Contains(nbs, c) {
				continue
			}
			if best == "" || len(n.mem.graph[c]) < len(n.mem.graph[best]) {
				best = c
			}
		}
		if best == "" {
			break // not enough live nodes
		}
		nbs = append(nbs, best)
	}
	return nbs
}

// onConnect adds the edge to a new node, as the leader decided.
func (n *Node) onConnect(m transport.Msg) {
	n.connect(m.Node)
}

// connect adds id as a neighbor. A running snapshot is aborted: its
// channels no longer match the graph.
func (n *Node) connect(id string) {
	n.addMember(id)
	if n.snapshotActive() {
		n.abortSnapshot("join")
	}
	if !n.Neighbors[id] {
		n.Neighbors[id] = true
		n.log.Info("EDGE_ADDED", "lc", n.clock.Tick(), "with", id, "reason", "join")
	}
	addEdge(n.mem.graph, n.ID, id)
	n.mem.graph[n.ID] = n.neighborList()
}

// onJoinRedirect sends JOIN to the leader, or waits a moment and tries
// via again if an election is running.
func (n *Node) onJoinRedirect(m transport.Msg) {
	if n.joining == nil {
		return
	}
	if m.Node == "" || m.Node == n.ID {
		n.joining.deadline = time.Now().Add(n.elect.timeout)
		n.log.Info("JOIN retry later, election running", "lc", n.clock.Now(), "via", m.From)
		return
	}
	n.sendJoin(m.Node)
}

// onJoinAck takes over the system view from the leader. The node does
// not run an election: the leader stays the leader.
func (n *Node) onJoinAck(m transport.Msg) {
	if n.joining == nil {
		return
	}
	n.mem.leader = m.From
	n.mem.members = map[string]bool{n.ID: true}
	for _, id := range m.Members {
		n.mem.members[id] = true
	}
	n.mem.order = slices.Clone(m.Order)
	n.mem.graph = copyGraph(m.Graph)
	n.Neighbors = make(map[string]bool)
	for _, nb := range m.Neighbors {
		n.Neighbors[nb] = true
	}
	n.mem.graph[n.ID] = n.neighborList()
	n.mem.lastAck = time.Now()
	n.mem.down = make(map[string]bool)
	n.elect = election{timeout: n.elect.timeout}

	n.epoch = m.Epoch
	n.epochMembers = n.memberList()
	n.compute = m.Compute // nothing to drop: a joining node has no work
	n.computeN = m.Compute.N
	if len(n.app.Pending) == 0 {
		n.app.N = m.Compute.N
	}

	close(n.joining.done)
	n.joining = nil
	n.log.Info("JOINED", "lc", n.clock.Tick(), "leader", m.From, "neighbors", n.neighborList(),
		"epoch", n.epoch, "compute", n.compute.String())

	// Messages from the new neighbors that came before the ACK.
	n.replayDeferred()
}
