package node

import (
	"maps"
	"slices"
	"strings"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Topology repair after a node failure, computed by the leader.
//
// A node knows only its own neighbors. The leader alone holds the graph:
// every node sends its neighbors in each HEARTBEAT, and the leader applies
// the edges it decides itself (join, repair).
//
// When node X dies (or leaves), a node that had X as a neighbor drops it
// and keeps it as "lost" (Node.lost). It reports its lost neighbors in
// every HEARTBEAT until the leader repairs them. The leader computes:
//
//	S   = live nodes that lost X (from its graph and the reports)
//	hub = smallest ID in S
//	every other node of S gets an edge to hub
//
// and sends REPAIR to every node of S. A node that gets a new neighbor in
// REPAIR adds it and sends it CONNECT, so the other end adds the edge too,
// before any other message from it (FIFO). The hub gets its REPAIR last:
// if the leader dies while sending, the hub still reports X as lost, so the
// next leader picks the same hub for the rest.
//
// Everything that went through X now goes through hub, so the graph stays
// connected. Nodes that died together are repaired in one batch (S is the
// union over all of them): two adjacent dead nodes, e.g. a parent and its
// child in a tree, would otherwise split the graph.
//
// A new leader knows only its own neighbors. It repairs once it has heard
// a HEARTBEAT from every member, so its graph and the reports are complete.

// dropNeighbor removes dead from our neighbors and keeps it as lost until
// the leader's REPAIR.
func (n *Node) dropNeighbor(dead string) {
	if !n.Neighbors[dead] {
		return
	}
	delete(n.Neighbors, dead)
	n.lost[dead] = true
	n.log.Info("NEIGHBOR_DOWN", "lc", n.clock.Tick(), "node", dead)
	n.syncOwnEdges()
}

// lostList returns the lost neighbors, sorted.
func (n *Node) lostList() []string {
	return slices.Sorted(maps.Keys(n.lost))
}

// syncOwnEdges updates our own entry in the leader's graph.
func (n *Node) syncOwnEdges() {
	n.mem.graph[n.ID] = n.neighborList()
}

// noteGone runs on the leader when dead was removed from the members: it
// records who lost dead as a neighbor and removes dead from the graph.
func (n *Node) noteGone(dead string) {
	by := n.mem.lostBy[dead]
	if by == nil {
		by = make(map[string]bool)
		n.mem.lostBy[dead] = by
	}
	for _, id := range n.mem.graph[dead] {
		by[id] = true
	}
	for id, nbs := range n.mem.graph {
		if slices.Contains(nbs, dead) {
			by[id] = true
		}
	}
	if n.Neighbors[dead] || n.lost[dead] {
		by[n.ID] = true
	}
	delete(by, dead)
	delete(n.mem.hubOf, dead) // a new failure: repair it again
	delete(n.mem.heard, dead)
	removeNode(n.mem.graph, dead)
}

// noteLost runs on the leader for each lost neighbor a HEARTBEAT reports.
// If that failure was repaired already, the sender missed it (its
// heartbeat was older than the repair, or it learned of the failure
// later): it gets the same hub. Otherwise it waits for the next batch.
func (n *Node) noteLost(from, dead string) {
	if hub, ok := n.mem.hubOf[dead]; ok && n.mem.members[hub] {
		m := transport.Msg{Type: transport.TypeRepair, Down: []string{dead}}
		if hub != from {
			m.Neighbors = []string{hub}
			addEdge(n.mem.graph, hub, from)
		}
		n.sendOrApply(from, m)
		return
	}
	by := n.mem.lostBy[dead]
	if by == nil {
		by = make(map[string]bool)
		n.mem.lostBy[dead] = by
	}
	by[from] = true
}

// graphReady reports whether the leader has heard a HEARTBEAT from every
// member since it became the leader, so it knows the whole graph.
func (n *Node) graphReady() bool {
	for id := range n.mem.members {
		if id != n.ID && !n.mem.heard[id] {
			return false
		}
	}
	return true
}

// repairIfNeeded repairs the graph on the leader once it knows it.
// Called by Run after every event, so nodes that die in one event (e.g.
// all members before us in an election) are repaired together.
func (n *Node) repairIfNeeded() {
	if len(n.mem.lostBy) == 0 || !n.isLeader() || n.killed || !n.graphReady() {
		return
	}
	dead := slices.Sorted(maps.Keys(n.mem.lostBy))
	set := make(map[string]bool)
	for _, d := range dead {
		for id := range n.mem.lostBy[d] {
			if n.mem.members[id] {
				set[id] = true
			}
		}
	}
	n.mem.lostBy = make(map[string]map[string]bool)
	live := slices.Sorted(maps.Keys(set)) // S
	if len(live) == 0 {
		return
	}

	hub := live[0]
	for _, d := range dead {
		n.mem.hubOf[d] = hub
	}
	for _, id := range live[1:] {
		addEdge(n.mem.graph, hub, id)
	}
	n.log.Info("REPAIR_START", "lc", n.clock.Tick(), "dead", dead, "lostBy", live, "hub", hub)

	// before:   A   B   C          after:   B ─ A ─ C   (hub A)
	//            \  |  /
	//               X
	for _, id := range live[1:] {
		n.sendOrApply(id, transport.Msg{Type: transport.TypeRepair, Down: dead, Neighbors: []string{hub}})
	}
	n.sendOrApply(hub, transport.Msg{Type: transport.TypeRepair, Down: dead}) // last, see above
}

// sendOrApply sends a REPAIR, or applies it at once if it is for us.
func (n *Node) sendOrApply(to string, m transport.Msg) {
	if to == n.ID {
		m.From = n.ID
		n.onRepair(m)
		return
	}
	n.send(to, m)
}

// onRepair applies the leader's REPAIR: the dead nodes are no longer lost,
// and a new neighbor (the hub) is added and told with CONNECT.
func (n *Node) onRepair(m transport.Msg) {
	for _, d := range m.Down {
		delete(n.lost, d)
	}
	reason := "repair after " + strings.Join(m.Down, ",")
	for _, nb := range m.Neighbors {
		if nb == n.ID {
			continue
		}
		n.connect(nb, reason)
		n.send(nb, transport.Msg{Type: transport.TypeConnect, Node: n.ID})
	}
	n.log.Info("REPAIR_RECV", "lc", n.clock.Now(), "from", m.From, "dead", m.Down,
		"neighbors", n.neighborList())
}

// cleanupAfter cleans up the state that depended on a node that failed
// or left. Only a failure needs a rollback; a node that left has handed
// its work over, so it just leaves the epoch.
func (n *Node) cleanupAfter(dead string, failed bool) {
	if n.waitingForWork && n.workRequestTo == dead {
		// The answer will never come; step asks another neighbor.
		n.waitingForWork = false
		n.workRequestTo = ""
		n.log.Info("WORK_REQUEST lost, will ask another neighbor", "lc", n.clock.Now(), "to", dead)
	}

	if n.snapshotActive() {
		// The node will not send its part and the graph has changed.
		n.abortSnapshot("node " + dead + " removed")
	}

	if failed {
		n.markForRollback(dead)
	} else {
		n.epochMembers = slices.DeleteFunc(slices.Clone(n.epochMembers),
			func(id string) bool { return id == dead })
	}
}

// resetLeaderGraph starts the leader's view of the graph with only our own
// neighbors; the others come with their heartbeats. Lost neighbors we
// know of wait for the repair.
func (n *Node) resetLeaderGraph() {
	n.mem.graph = map[string][]string{n.ID: n.neighborList()}
	n.mem.heard = make(map[string]bool)
	n.mem.lostBy = make(map[string]map[string]bool)
	n.mem.hubOf = make(map[string]string)
	for d := range n.lost {
		n.mem.lostBy[d] = map[string]bool{n.ID: true}
	}
}

// copyGraph returns a deep copy of g.
func copyGraph(g map[string][]string) map[string][]string {
	c := make(map[string][]string, len(g))
	for id, nbs := range g {
		c[id] = slices.Clone(nbs)
	}
	return c
}

// addEdge adds the undirected edge a - b to g, keeping lists sorted.
func addEdge(g map[string][]string, a, b string) {
	for _, e := range [][2]string{{a, b}, {b, a}} {
		if !slices.Contains(g[e[0]], e[1]) {
			g[e[0]] = append(g[e[0]], e[1])
			slices.Sort(g[e[0]])
		}
	}
}

// removeNode removes id from g, as a node and from all neighbor lists.
func removeNode(g map[string][]string, id string) {
	delete(g, id)
	for k, nbs := range g {
		g[k] = slices.DeleteFunc(nbs, func(nb string) bool { return nb == id })
	}
}
