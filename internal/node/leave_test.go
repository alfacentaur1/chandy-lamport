package node

import (
	"testing"

	"chandy-lamport-global-snapshot/internal/topology"
)

// waitGone waits until node id has stopped by itself.
func (c *cluster) waitGone(t *testing.T, id string) {
	t.Helper()
	waitFor(t, id+" stopped", func() bool {
		select {
		case <-c.done[id]:
			return true
		default:
			return false
		}
	}, c)
}

// leave makes node id leave and waits until it has stopped.
func (c *cluster) leave(t *testing.T, id string) {
	t.Helper()
	if err := c.nodes[id].Leave(); err != nil {
		t.Fatalf("Leave %s: %v", id, err)
	}
	c.waitGone(t, id)
}

// A node with work leaves in the middle of the computation: the graph
// is repaired and stays connected, nobody rolls back, and the work it
// handed over still gives 92 solutions.
func TestLeave(t *testing.T) {
	tree := topology.Tree(nodeIDs(7), 2) // n0 -> n1, n2; n1 -> n3, n4; n2 -> n5, n6
	cases := []struct {
		name string
		g    topology.Graph
		node string
	}{
		{"ring5", topology.Ring(nodeIDs(5)), "n3"},
		{"mesh5", topology.FullMesh(nodeIDs(5)), "n3"},
		{"tree7-leaf", tree, "n6"},
		{"tree7-inner", tree, "n1"},
		{"tree7-leader", tree, "n0"}, // n1 becomes the leader
		{"ring5-leader", topology.Ring(nodeIDs(5)), "n0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, tc.g)
			c.waitRepaired(t, "start")
			if _, err := c.nodes["n0"].StartCompute(8); err != nil {
				t.Fatal(err)
			}
			c.waitWork(t, []string{tc.node})

			c.leave(t, tc.node)
			c.waitRepaired(t, "leave") // connected graph, new leader if needed
			c.checkEpoch(t, 0)
			c.finishCompute(t)
			c.checkEpoch(t, 0) // no rollback at all
		})
	}
}

// A node fails after another one left: the rollback goes back to the
// snapshot taken before the leave, in which the node that left still
// had its part. Its part is redistributed like a dead node's.
func TestFailureAfterLeave(t *testing.T) {
	c := startCluster(t, topology.Tree(nodeIDs(7), 2))
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n2", "n4"})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)

	c.leave(t, "n2")
	c.waitRepaired(t, "leave n2")
	c.checkEpoch(t, 0)

	c.stop("n4")
	c.waitRepaired(t, "repair after n4")
	c.waitRollback(t, 0)
	c.finishCompute(t)
}

// A node leaves while it runs a snapshot: the snapshot is aborted and
// never becomes complete; the next one passes.
func TestLeaveDuringSnapshot(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}

	// Both in one event, so the snapshot surely runs when the leave starts.
	n := c.nodes["n3"]
	var err error
	n.Do(func() {
		if err = n.startSnapshot(1, false); err == nil {
			err = n.startLeave()
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	c.waitGone(t, "n3")
	c.waitRepaired(t, "leave n3")

	waitFor(t, "snapshot 1 aborted", func() bool {
		for _, id := range c.alive() {
			st, err := c.nodes[id].Status()
			if err != nil || st.SnapshotActive || st.LastCompleteSnapshotID != 0 {
				return false
			}
		}
		return true
	}, c)

	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)
	c.finishCompute(t)
}
