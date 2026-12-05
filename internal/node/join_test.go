package node

import (
	"fmt"
	"slices"
	"testing"

	"chandy-lamport-global-snapshot/internal/topology"
)

// checkEpoch checks that every live node is in epoch want.
func (c *cluster) checkEpoch(t *testing.T, want int) {
	t.Helper()
	for _, id := range c.alive() {
		st, err := c.nodes[id].Status()
		if err != nil {
			t.Fatal(err)
		}
		if st.Epoch != want {
			t.Errorf("%s: epoch %d, want %d", id, st.Epoch, want)
		}
	}
}

// boardsTo returns how many boards were sent to id in TASKs so far.
func (c *cluster) boardsTo(id string) int {
	c.tr.mu.Lock()
	defer c.tr.mu.Unlock()
	return c.tr.boardsTo[id]
}

// waitBoards waits until more than `after` boards were sent to id.
func (c *cluster) waitBoards(t *testing.T, id string, after int) {
	t.Helper()
	waitFor(t, "work for "+id, func() bool { return c.boardsTo(id) > after }, c)
}

// A new node joins before the computation: all nodes agree on members
// and graph, the new node has two neighbors (via and one more), gets
// work, and the computation finds 92 solutions without a rollback.
func TestJoin(t *testing.T) {
	cases := []struct {
		name string
		g    topology.Graph
		via  string
	}{
		{"ring5", topology.Ring(nodeIDs(5)), "n2"},
		{"tree7", topology.Tree(nodeIDs(7), 2), "n4"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, tc.g)
			c.waitRepaired(t, "start")

			id := fmt.Sprintf("n%d", len(tc.g))
			c.join(id, tc.via)
			c.waitRepaired(t, "join") // also checks the graph with topology.Validate

			st, err := c.nodes[id].Status()
			if err != nil {
				t.Fatal(err)
			}
			if len(st.Neighbors) != 2 || !slices.Contains(st.Neighbors, tc.via) {
				t.Errorf("%s: neighbors %v, want 2 including %s", id, st.Neighbors, tc.via)
			}

			if err := c.nodes["n0"].StartCompute(8); err != nil {
				t.Fatal(err)
			}
			c.waitBoards(t, id, 0)
			c.finishCompute(t, 0)
			c.checkEpoch(t, 0)
		})
	}
}

// A node joins while the computation runs; snapshots after the join
// still count all 92 solutions.
func TestJoinDuringCompute(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})

	c.join("n5", "n3")
	c.waitRepaired(t, "join")
	c.waitBoards(t, "n5", 0)
	c.finishCompute(t, 0)
	c.checkEpoch(t, 0)
}

// A killed node is started again with the same ID and -join. It comes
// back in the current epoch, so its messages are not dropped as stale:
// its WORK_REQUESTs get answers (TASKs, empty near the end of the
// computation). The computation finds 92 solutions.
func TestRestartWithJoin(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})
	c.takeSnapshot(t, 1)
	c.waitComplete(t, 1)

	c.stop("n3")
	c.waitRepaired(t, "repair after n3")
	epoch := c.waitRollback(t, 0)

	answers := func() int {
		c.tr.mu.Lock()
		defer c.tr.mu.Unlock()
		return c.tr.tasksTo["n3"]
	}
	before := answers()
	c.join("n3", "n0")
	c.waitRepaired(t, "n3 joined again")
	c.checkEpoch(t, epoch)
	waitFor(t, "answer to a WORK_REQUEST of n3", func() bool { return answers() > before }, c)
	c.finishCompute(t, 1)
}

// A node with a smaller ID than the leader joins: the leader does not
// change, and the new node is last in the succession order, so after
// the leader fails its successor, not the new node, takes over.
func TestJoinSmallerIDKeepsLeader(t *testing.T) {
	ids := []string{"n1", "n2", "n3", "n4", "n5"}
	c := startCluster(t, topology.Ring(ids))
	c.waitRepaired(t, "start")

	c.leader = "n1"
	c.join("n0", "n3")
	c.waitRepaired(t, "n0 joined")
	for _, id := range c.alive() {
		st, err := c.nodes[id].Status()
		if err != nil {
			t.Fatal(err)
		}
		want := []string{"n1", "n2", "n3", "n4", "n5", "n0"}
		if !slices.Equal(st.Order, want) {
			t.Errorf("%s: order %v, want %v", id, st.Order, want)
		}
	}

	c.stop("n1")
	c.leader = "n2"
	c.waitRepaired(t, "leader n1 down")
}
