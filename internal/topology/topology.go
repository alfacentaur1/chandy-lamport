// Package topology describes the graph of nodes: who is whose neighbor.
// It has generators for common graphs, validation, and loading from JSON.
package topology

import (
	"encoding/json"
	"fmt"
	"os"
	"slices"
)

// Graph is an undirected graph: node ID → IDs of its neighbors.
// Every edge is listed at both of its ends.
type Graph map[string][]string

// newGraph returns a graph with the given nodes and no edges. Each node
// gets an empty (not nil) list, so it is written to JSON as [].
func newGraph(ids []string) Graph {
	g := make(Graph, len(ids))
	for _, id := range ids {
		g[id] = []string{}
	}
	return g
}

// addEdge connects a and b. It ignores self-loops and existing edges.
func (g Graph) addEdge(a, b string) {
	if a == b || slices.Contains(g[a], b) {
		return
	}
	g[a] = append(g[a], b)
	g[b] = append(g[b], a)
}

// Single returns one node without neighbors.
func Single(id string) Graph {
	return newGraph([]string{id})
}

// Pair returns two connected nodes.
func Pair(a, b string) Graph {
	g := newGraph([]string{a, b})
	g.addEdge(a, b)
	return g
}

// Line returns ids[0] - ids[1] - ... - ids[n-1].
func Line(ids []string) Graph {
	g := newGraph(ids)
	for i := 1; i < len(ids); i++ {
		g.addEdge(ids[i-1], ids[i])
	}
	return g
}

// Ring returns a line whose ends are connected. With 1 node it has no
// edge, with 2 nodes one edge (the closing edge would be a duplicate).
func Ring(ids []string) Graph {
	g := Line(ids)
	if len(ids) >= 3 {
		g.addEdge(ids[len(ids)-1], ids[0])
	}
	return g
}

// FullMesh returns a graph where every node is connected to every other.
func FullMesh(ids []string) Graph {
	g := newGraph(ids)
	for i := range ids {
		for j := i + 1; j < len(ids); j++ {
			g.addEdge(ids[i], ids[j])
		}
	}
	return g
}

// Tree returns a k-ary tree with root ids[0], filled level by level:
// the parent of ids[i] is ids[(i-1)/k].
func Tree(ids []string, k int) Graph {
	g := newGraph(ids)
	if k < 1 {
		k = 1
	}
	for i := 1; i < len(ids); i++ {
		g.addEdge(ids[(i-1)/k], ids[i])
	}
	return g
}

// Edges returns the number of undirected edges.
func Edges(g Graph) int {
	ends := 0
	for _, nbs := range g {
		ends += len(nbs)
	}
	return ends / 2
}

// IDs returns the node IDs in sorted order.
func IDs(g Graph) []string {
	ids := make([]string, 0, len(g))
	for id := range g {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// Validate checks that g is a correct undirected graph: every neighbor
// is a node, edges are symmetric, there are no self-loops or duplicate
// neighbors, and the graph is connected.
func Validate(g Graph) error {
	if len(g) == 0 {
		return fmt.Errorf("graph has no nodes")
	}

	for _, id := range IDs(g) {
		seen := make(map[string]bool)
		for _, nb := range g[id] {
			switch {
			case nb == id:
				return fmt.Errorf("node %q: edge to itself", id)
			case seen[nb]:
				return fmt.Errorf("node %q: neighbor %q listed twice", id, nb)
			}
			seen[nb] = true

			back, ok := g[nb]
			if !ok {
				return fmt.Errorf("node %q: neighbor %q is not a node", id, nb)
			}
			if !slices.Contains(back, id) {
				return fmt.Errorf("edge %q - %q is not symmetric: %q does not list %q", id, nb, nb, id)
			}
		}
	}

	// Connectivity: walk from one node and check that all were reached.
	ids := IDs(g)
	reached := map[string]bool{ids[0]: true}
	queue := []string{ids[0]}
	for len(queue) > 0 {
		id := queue[0]
		queue = queue[1:]
		for _, nb := range g[id] {
			if !reached[nb] {
				reached[nb] = true
				queue = append(queue, nb)
			}
		}
	}
	for _, id := range ids {
		if !reached[id] {
			return fmt.Errorf("graph is not connected: %q cannot be reached from %q", id, ids[0])
		}
	}
	return nil
}

// Load reads a graph from a JSON file {"id": ["neighbor", ...], ...}
// and validates it.
func Load(path string) (Graph, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read topology: %w", err)
	}
	var g Graph
	if err := json.Unmarshal(data, &g); err != nil {
		return nil, fmt.Errorf("parse topology %s: %w", path, err)
	}
	if err := Validate(g); err != nil {
		return nil, fmt.Errorf("invalid topology %s: %w", path, err)
	}
	return g, nil
}
