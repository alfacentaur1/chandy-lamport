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
	since    time.Time     // when the join started

	// Deadlock detection (resolveJoin): nodes this node may join through,
	// those that answered they are joining themselves, and those asked.
	cands, joiningPeers, asked map[string]bool
}

// joinGiveUp is how many failure timeouts a joining node waits for the
// candidates that do not answer before it applies the deadlock rule to
// the joining ones it heard of (resolveJoin).
const joinGiveUp = 3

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
	n.joining = &joinState{via: via, done: make(chan struct{}), since: time.Now(),
		cands: map[string]bool{via: true}, joiningPeers: map[string]bool{}, asked: map[string]bool{via: true}}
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
		if n.resolveJoin(now) {
			return
		}
		// No answer from via in time: it may be dead or gone. Go on to the
		// next candidate (a node that answers redirects to the leader).
		if c := sortedKeys(n.joining.cands); len(c) > 1 {
			i := slices.Index(c, n.joining.via)
			n.joining.via = c[(i+1)%len(c)]
		}
		n.sendJoin(n.joining.via)
	}
}

// addJoinCandidates adds nodes this joining node may join through.
func (n *Node) addJoinCandidates(ids ...string) {
	for _, id := range ids {
		if id != "" && id != n.ID {
			n.joining.cands[id] = true
		}
	}
}

// onJoiningPeer handles JOIN_REDIRECT from a node that is joining too. It
// notes the node and the candidates it knows, asks every candidate not
// asked yet, and applies the deadlock rule (resolveJoin).
func (n *Node) onJoiningPeer(m transport.Msg) {
	j := n.joining
	j.joiningPeers[m.From] = true
	n.addJoinCandidates(m.Node)
	n.addJoinCandidates(m.Members...)
	n.log.Info("JOIN_PEER_JOINING", "lc", n.clock.Now(), "from", m.From, "via", m.Node,
		"joining", sortedKeys(j.joiningPeers), "candidates", sortedKeys(j.cands))
	for _, id := range sortedKeys(j.cands) {
		if !j.asked[id] && !j.joiningPeers[id] {
			j.asked[id] = true
			n.send(id, transport.Msg{Type: transport.TypeJoin, Node: j.via})
		}
	}
	n.resolveJoin(time.Now())
}

// resolveJoin breaks a join deadlock: every node joins through a node
// that is joining too (after a total split all of them were fenced), and
// a joining node does not add anyone. Once every candidate answered that
// it is joining, or after joinGiveUp failure timeouts with at least one
// such answer, the smallest ID among this node and the joining ones stops
// joining and becomes the leader of a new system; any other node joins
// through that smallest one. Every node applies the same rule to what it
// learned, so they agree. With no joining peer heard of, it keeps trying:
// silence alone may be a slow or restarting system, not a deadlock.
// Reports whether it acted.
func (n *Node) resolveJoin(now time.Time) bool {
	j := n.joining
	if j == nil || len(j.joiningPeers) == 0 {
		return false
	}
	all := true
	for id := range j.cands {
		all = all && j.joiningPeers[id]
	}
	if !all && now.Sub(j.since) < joinGiveUp*n.mem.failureTimeout {
		return false
	}
	smallest := sortedKeys(j.joiningPeers)[0]
	if n.ID < smallest {
		n.foundAfterDeadlock()
		return true
	}
	if j.via != smallest {
		n.log.Info("JOIN_DEADLOCK_WAIT", "lc", n.clock.Now(), "via", smallest, "joining", sortedKeys(j.joiningPeers))
		j.via = smallest
		n.sendJoin(smallest)
		return true
	}
	return false
}

// foundAfterDeadlock ends the join of the smallest joining node: it
// becomes the leader of a system of its own and tells the joining nodes
// it heard of to join it now.
func (n *Node) foundAfterDeadlock() {
	j := n.joining
	peers := sortedKeys(j.joiningPeers)
	n.log.Warn("JOIN_DEADLOCK_RESOLVED", "lc", n.clock.Tick(), "leader", n.ID, "joining", peers)
	close(j.done)
	n.joining = nil
	n.deferred = nil  // from nodes of the old system; the new one starts empty
	n.startElection() // alone: leader at once
	for _, id := range peers {
		n.send(id, transport.Msg{Type: transport.TypeJoinRedirect, Node: n.ID})
	}
}

// holdWhileJoining handles messages that come before the JOIN_ACK.
// Computation and snapshot messages from the new neighbors wait for it,
// so no WORK_REQUEST stays unanswered. A JOIN is answered: this node is
// joining itself, through via, and may join through the candidates
// (resolveJoin). The rest (e.g. old messages for a previous run with the
// same ID) is dropped.
func (n *Node) holdWhileJoining(m transport.Msg) {
	switch m.Type {
	case transport.TypeJoin:
		if m.From == n.ID {
			return
		}
		n.addJoinCandidates(m.From) // it joins: when it leads, we join it
		n.send(m.From, transport.Msg{Type: transport.TypeJoinRedirect, Node: n.joining.via,
			Joining: true, Members: sortedKeys(n.joining.cands)})
		n.log.Info("JOIN_ANSWERED_JOINING", "lc", n.clock.Now(), "from", m.From, "via", n.joining.via)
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
	if n.mem.members[id] && n.joinedInc[id] == m.Inc && m.Inc != 0 {
		// The same incarnation asks again (a resent JOIN, or one sent to
		// several candidates): it is a member already. Answer again with
		// what it has; a second admission would roll back and pick new
		// neighbors that it never learns.
		n.sendJoinAck(id, n.mem.graph[id])
		n.log.Info("JOIN_REPEATED", "lc", n.clock.Now(), "node", id)
		return
	}
	if n.mem.members[id] {
		// Restarted before its failure was detected: its old state is
		// gone, so handle it as a failure first (rollback follows). The
		// dead incarnation is the one before this JOIN's.
		n.removeMember(id, true, n.lastFrom[id].prev)
		n.broadcastNodeDown(id)
	}
	n.joinedInc[id] = m.Inc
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
			n.connect(id, "join")
		} else {
			n.send(nb, transport.Msg{Type: transport.TypeConnect, Node: id})
		}
	}

	n.sendJoinAck(id, nbs)
	n.log.Info("NODE_JOINED", "lc", n.clock.Now(), "node", id, "neighbors", nbs, "members", n.memberList())
}

// sendJoinAck sends id everything it needs to be a member, with nbs as
// its neighbors.
func (n *Node) sendJoinAck(id string, nbs []string) {
	n.send(id, transport.Msg{
		Type:      transport.TypeJoinAck,
		Epoch:     n.epoch,
		Members:   n.memberList(),
		Order:     slices.Clone(n.mem.order),
		Neighbors: slices.Clone(nbs),
		// the newest snapshot ID it knows: a snapshot started on the new
		// node must be newer, or the others drop its MARKs as old
		SnapshotID: n.nextSnapshotID() - 1,
		// whether the computation has ended: else the new node takes it for
		// running until the first HEARTBEAT_ACK and refuses a new one
		Terminated: n.term.terminated,
		Solutions:  n.term.total,
	})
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

// onConnect adds an edge the leader decided: from the leader after a
// join (Node is the new node), or from a repaired node that was told to
// connect to us as its hub (Node is that node).
func (n *Node) onConnect(m transport.Msg) {
	reason := "join"
	if m.Node == m.From {
		reason = "repair"
	}
	n.connect(m.Node, reason)
}

// connect adds id as a neighbor. A running snapshot is aborted: its
// channels no longer match the graph.
func (n *Node) connect(id, reason string) {
	n.addMember(id)
	if n.Neighbors[id] {
		return
	}
	if n.snapshotActive() {
		n.abortSnapshot(reason)
	}
	n.Neighbors[id] = true
	n.log.Info("EDGE_ADDED", "lc", n.clock.Tick(), "with", id, "reason", reason)
	n.syncOwnEdges()
}

// onJoinRedirect sends JOIN to the leader, or waits a moment and tries
// via again if an election is running.
func (n *Node) onJoinRedirect(m transport.Msg) {
	if n.joining == nil {
		return
	}
	if m.Joining {
		n.onJoiningPeer(m)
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
	n.Neighbors = make(map[string]bool)
	for _, nb := range m.Neighbors {
		n.Neighbors[nb] = true
	}
	n.lost = make(map[string]bool)
	n.resetLeaderGraph() // only our own neighbors
	n.mem.lastAck = time.Now()
	n.mem.down = make(map[string]bool)
	n.elect = election{timeout: n.elect.timeout}

	n.epoch = m.Epoch
	n.epochMembers = n.memberList()
	n.lastSnapID = max(n.lastSnapID, m.SnapshotID)
	n.compute = m.Compute // nothing to drop: a joining node has no work
	n.computeN = m.Compute.N
	if len(n.app.Pending) == 0 {
		n.app.N = m.Compute.N
	}

	n.onTerminationAck(m) // the computation may have ended already

	close(n.joining.done)
	n.joining = nil
	n.log.Info("JOINED", "lc", n.clock.Tick(), "leader", m.From, "neighbors", n.neighborList(),
		"epoch", n.epoch, "compute", n.compute.String())

	// Messages from the new neighbors that came before the ACK.
	n.replayDeferred()
}
