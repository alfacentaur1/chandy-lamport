package node

import "slices"

// Topology repair after a node failure.
//
// Every live node has a copy of the graph. When node X dies, each node
// computes the same repair from its own copy, without more messages:
//
//	S   = former neighbors of X that are still live
//	hub = smallest ID in S
//	every other node of S gets an edge to hub
//
// Both ends of a new edge compute the same thing, so edges stay
// symmetric, and everything that went through X now goes through hub,
// so the graph stays connected.

// repairAfter repairs the graph after dead was removed from members.
// A second call for the same node does nothing.
func (n *Node) repairAfter(dead string) {
	former := n.formerNeighbors(dead)

	// repaired?
	if _, ok := n.mem.graph[dead]; !ok && len(former) == 0 && !n.Neighbors[dead] {
		return // already repaired, or never known
	}

	// former neighbors of X that are still live
	var live []string // S
	for _, id := range former {
		if id != dead && n.mem.members[id] {
			live = append(live, id)
		}
	}

	// my neighbor? true -> delete him
	changed := false
	if n.Neighbors[dead] {
		delete(n.Neighbors, dead)
		n.log.Info("NEIGHBOR_DOWN", "lc", n.clock.Tick(), "node", dead)
		changed = true
	}

	// Connect the live former neighbors of dead through hub. With fewer than
	// two of them there is nothing to connect (dead was a leaf).
	//before:   A   B   C          after:   B ─ A ─ C
	//			 \  |  /
	//				X
	if len(live) > 1 {
		hub := live[0] // smallest ID, live is sorted
		for _, id := range live[1:] {
			// Every node records the new edge in its copy of the graph.
			addEdge(n.mem.graph, hub, id)

			// Only the two ends of the edge add each other as neighbors.
			switch n.ID {
			case hub:
				changed = n.addNeighbor(id, dead, hub) || changed
			case id:
				changed = n.addNeighbor(hub, dead, hub) || changed
			}
		}
	}

	removeNode(n.mem.graph, dead)
	n.mem.graph[n.ID] = n.neighborList()
	if changed {
		n.log.Info("TOPOLOGY", "lc", n.clock.Now(), "neighbors", n.neighborList())
	}
}

// addNeighbor adds an edge to id made by the repair after dead. It
// returns false if the edge already existed.
func (n *Node) addNeighbor(id, dead, hub string) bool {
	if n.Neighbors[id] {
		return false
	}
	n.Neighbors[id] = true
	n.log.Info("EDGE_ADDED", "lc", n.clock.Tick(), "with", id,
		"reason", "repair after "+dead, "hub", hub)
	return true
}

// formerNeighbors returns the neighbors of dead in our copy of the
// graph, sorted. Both directions are read, so a copy that is a bit out
// of date on one side still gives the full list.
func (n *Node) formerNeighbors(dead string) []string {
	list := slices.Clone(n.mem.graph[dead])
	for id, nbs := range n.mem.graph {
		if slices.Contains(nbs, dead) {
			list = append(list, id)
		}
	}
	if n.Neighbors[dead] {
		list = append(list, n.ID)
	}
	slices.Sort(list)
	return slices.Compact(list)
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
