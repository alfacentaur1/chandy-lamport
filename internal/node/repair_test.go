package node

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/topology"
)

// repaired returns nil when the live nodes agree after a failure:
//   - every live node has the same members (the live nodes), the same
//     leader (the smallest live ID) and no election running,
//   - the graph made of the live nodes' Neighbors is valid (symmetric,
//     connected, no dead neighbor) and equals the leader's graph,
//   - every other node knows only its own neighbors and has none lost.
func (c *cluster) repaired() error {
	alive := c.alive()
	leader := c.leader
	if leader == "" {
		leader = alive[0]
	}
	actual := make(topology.Graph) // from n.Neighbors
	graphs := make(map[string]map[string][]string)
	for _, id := range alive {
		st, err := c.nodes[id].Status()
		if err != nil {
			return err
		}
		if st.Leader != leader || st.Electing || st.WaitingCoordinator || !slices.Equal(st.Members, alive) {
			return fmt.Errorf("%s: leader %q, members %v", id, st.Leader, st.Members)
		}
		actual[id] = st.Neighbors
		graphs[id] = st.Graph
	}

	if err := topology.Validate(actual); err != nil {
		return fmt.Errorf("neighbors: %w", err)
	}
	if !sameGraph(graphs[leader], actual) {
		return fmt.Errorf("leader %s: graph %v, neighbors %v", leader, graphs[leader], actual)
	}
	for _, id := range alive {
		if id == leader {
			continue
		}
		want := map[string][]string{id: actual[id]}
		if !sameGraph(graphs[id], want) {
			return fmt.Errorf("%s: knows %v, want only its own neighbors", id, graphs[id])
		}
		if lost := c.nodes[id].lostNow(); len(lost) > 0 {
			return fmt.Errorf("%s: lost neighbors %v not repaired", id, lost)
		}
	}
	return nil
}

// lostNow returns the node's lost neighbors, read in its event loop.
func (n *Node) lostNow() []string {
	var l []string
	n.Do(func() { l = n.lostList() })
	return l
}

// sameGraph compares two graphs, ignoring the order of neighbors.
func sameGraph(a, b map[string][]string) bool {
	return maps.EqualFunc(a, b, func(x, y []string) bool {
		x, y = slices.Clone(x), slices.Clone(y)
		slices.Sort(x)
		slices.Sort(y)
		return slices.Equal(x, y)
	})
}

// waitRepaired waits until c.repaired returns nil.
func (c *cluster) waitRepaired(t *testing.T, what string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		err := c.repaired()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: not repaired: %v; state:\n%s", what, err, c.describe())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// snapshot runs a snapshot from node from and checks that the collector
// gets a result from every live node.
func (c *cluster) snapshot(t *testing.T, from string) {
	t.Helper()
	id := startNext(t, c.nodes[from])
	results, err := collector.Collect(c.inbox, id, 5*time.Second)
	if err != nil {
		t.Fatalf("snapshot %d: %v", id, err)
	}
	if rep := collector.Evaluate(id, results); rep.Nodes != len(c.alive()) {
		t.Errorf("snapshot %d: %d results, want %d live nodes", id, rep.Nodes, len(c.alive()))
	}
}

func TestRepair(t *testing.T) {
	tree := topology.Tree(nodeIDs(7), 2) // n0 -> n1, n2; n1 -> n3, n4; n2 -> n5, n6
	cases := []struct {
		name string
		g    topology.Graph
		kill []string
	}{
		{"tree7-root", tree, []string{"n0"}}, // the root is also the leader
		{"tree7-inner", tree, []string{"n1"}},
		{"tree7-leaf", tree, []string{"n6"}},
		{"line5-middle", topology.Line(nodeIDs(5)), []string{"n2"}},
		{"ring5", topology.Ring(nodeIDs(5)), []string{"n3"}},
		{"mesh5", topology.FullMesh(nodeIDs(5)), []string{"n2"}},
		{"tree7-root-and-child", tree, []string{"n0", "n1"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, tc.g)
			c.waitRepaired(t, "start")

			for _, id := range tc.kill {
				c.stop(id)
			}
			c.waitRepaired(t, "repair")
			c.snapshot(t, c.alive()[0])
		})
	}
}

// After the root of Tree(7,2) dies, S = {n1, n2}, the hub is n1, so the
// only new edge is n1 - n2.
func TestRepairTreeRootEdges(t *testing.T) {
	c := startCluster(t, topology.Tree(nodeIDs(7), 2))
	c.waitRepaired(t, "start")
	c.stop("n0")
	c.waitRepaired(t, "repair")

	want := topology.Graph{
		"n1": {"n2", "n3", "n4"},
		"n2": {"n1", "n5", "n6"},
		"n3": {"n1"}, "n4": {"n1"}, "n5": {"n2"}, "n6": {"n2"},
	}
	st, err := c.nodes["n1"].Status()
	if err != nil {
		t.Fatal(err)
	}
	if !sameGraph(st.Graph, want) {
		t.Errorf("graph = %v, want %v", st.Graph, want)
	}
}

// An inner node of Tree(7,2) dies: n1 had n0, n3, n4. The leader n0
// computes S = {n0, n3, n4}, hub n0, and sends REPAIR; n3 and n4 connect
// to n0. The others know only their own neighbors.
func TestRepairTreeInnerEdges(t *testing.T) {
	c := startCluster(t, topology.Tree(nodeIDs(7), 2))
	c.waitRepaired(t, "start")
	c.stop("n1")
	c.waitRepaired(t, "repair")

	want := topology.Graph{
		"n0": {"n2", "n3", "n4"},
		"n2": {"n0", "n5", "n6"},
		"n3": {"n0"}, "n4": {"n0"}, "n5": {"n2"}, "n6": {"n2"},
	}
	st, err := c.nodes["n0"].Status()
	if err != nil {
		t.Fatal(err)
	}
	if !sameGraph(st.Graph, want) {
		t.Errorf("leader graph = %v, want %v", st.Graph, want)
	}
	st, err = c.nodes["n3"].Status()
	if err != nil {
		t.Fatal(err)
	}
	if !sameGraph(st.Graph, topology.Graph{"n3": {"n0"}}) {
		t.Errorf("n3 knows %v, want only its own neighbors", st.Graph)
	}
}

// n2 in Line(3) has only n1 as neighbor and keeps asking it for work.
// When n1 dies, the unanswered WORK_REQUEST must not block n2: after
// the repair (new edge n0 - n2) n2 asks n0. N=10 runs long enough.
func TestRepairWorkRequestToDead(t *testing.T) {
	c := startCluster(t, topology.Line(nodeIDs(3)))
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(10); err != nil {
		t.Fatal(err)
	}

	c.stop("n1")
	c.waitRepaired(t, "repair")
	waitFor(t, "WORK_REQUEST from n2 to n0", func() bool {
		c.tr.mu.Lock()
		defer c.tr.mu.Unlock()
		return c.tr.requestsTo[[2]string{"n2", "n0"}] > 0
	}, c)
}

// A node dies during a snapshot: in a full mesh every live node waits
// for its MARK, so all of them must abort the snapshot. The next
// snapshot must pass.
func TestRepairSnapshotAborted(t *testing.T) {
	c := startCluster(t, topology.FullMesh(nodeIDs(5)))
	c.waitRepaired(t, "start")

	c.stop("n4")
	if err := c.nodes["n0"].StartSnapshot(1); err != nil {
		t.Fatal(err)
	}

	waitFor(t, "snapshot 1 aborted everywhere", func() bool {
		for _, id := range c.alive() {
			st, err := c.nodes[id].Status()
			if err != nil || st.SnapshotActive || st.LastSnapshotAborted != 1 {
				return false
			}
		}
		return true
	}, c)
	c.waitRepaired(t, "repair")
	c.snapshot(t, "n0")
}
