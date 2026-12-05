package node

import (
	"fmt"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/topology"
)

// waitWork waits until every node in ids has at least two boards.
func (c *cluster) waitWork(t *testing.T, ids []string) {
	t.Helper()
	waitFor(t, fmt.Sprintf("work on %v", ids), func() bool {
		for _, id := range ids {
			st, err := c.nodes[id].Status()
			if err != nil || st.Pending < 2 {
				return false
			}
		}
		return true
	}, c)
}

// takeSnapshot runs snapshot id from the leader and returns the
// collector's report. Every snapshot must count all 92 solutions.
func (c *cluster) takeSnapshot(t *testing.T, id int) collector.Report {
	t.Helper()
	alive := c.alive()
	if err := c.nodes[alive[0]].StartSnapshot(id); err != nil {
		t.Fatalf("StartSnapshot(%d): %v", id, err)
	}
	results, err := collector.Collect(c.inbox, id, 5*time.Second)
	if err != nil {
		t.Fatalf("snapshot %d: %v", id, err)
	}
	rep := collector.Evaluate(id, results)
	if rep.Total != 92 {
		t.Errorf("snapshot %d: Total = %d, want 92 (report %+v)", id, rep.Total, rep)
	}
	if rep.Nodes != len(alive) {
		t.Errorf("snapshot %d: %d results, want %d live nodes", id, rep.Nodes, len(alive))
	}
	return rep
}

// waitComplete waits until the leader and its successor keep snapshot
// id as the last complete one.
func (c *cluster) waitComplete(t *testing.T, id int) {
	t.Helper()
	keepers := c.alive()[:2]
	waitFor(t, fmt.Sprintf("snapshot %d complete on %v", id, keepers), func() bool {
		for _, k := range keepers {
			st, err := c.nodes[k].Status()
			if err != nil || st.LastCompleteSnapshotID != id {
				return false
			}
		}
		return true
	}, c)
}

// waitRollback waits until all live nodes are in the same epoch, newer
// than prev, and returns it.
func (c *cluster) waitRollback(t *testing.T, prev int) int {
	t.Helper()
	epoch := 0
	waitFor(t, fmt.Sprintf("rollback after epoch %d", prev), func() bool {
		epoch = -1
		for _, id := range c.alive() {
			st, err := c.nodes[id].Status()
			if err != nil || st.Epoch <= prev || (epoch >= 0 && st.Epoch != epoch) {
				return false
			}
			epoch = st.Epoch
		}
		return true
	}, c)
	return epoch
}

// runRollback computes N=8, stops the node groups in kills one group at
// a time (the nodes of one group at the same moment) and checks that the
// computation still finds all 92 solutions. With snapshots, a snapshot
// is taken and completed before each group is stopped.
func runRollback(t *testing.T, g topology.Graph, kills [][]string, snapshots bool) {
	// Delayed messages, so boards are in channels at snapshots and failures.
	c := startClusterDelay(t, g, 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatalf("StartCompute: %v", err)
	}

	snapID, epoch := 0, 0
	for _, group := range kills {
		c.waitWork(t, group)
		if snapshots {
			snapID++
			c.takeSnapshot(t, snapID)
			c.waitComplete(t, snapID)
		}
		for _, id := range group {
			c.stop(id)
		}
		c.waitRepaired(t, fmt.Sprintf("repair after %v", group))
		epoch = c.waitRollback(t, epoch)
	}

	c.finishCompute(t, snapID)
}

// finishCompute takes snapshots, with IDs after lastID, until one shows
// the end of the computation. Every snapshot must count 92 solutions,
// and so must the live nodes at the end.
func (c *cluster) finishCompute(t *testing.T, lastID int) {
	t.Helper()
	snapID := lastID
	deadline := time.Now().Add(60 * time.Second)
	for {
		snapID++
		rep := c.takeSnapshot(t, snapID)
		if rep.Terminated {
			if rep.Solutions != 92 {
				t.Errorf("terminated snapshot %d: Solutions = %d, want 92", snapID, rep.Solutions)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("computation did not terminate, last snapshot %d: %+v", snapID, rep)
		}
		time.Sleep(20 * time.Millisecond)
	}

	sum := 0
	for _, id := range c.alive() {
		st, err := c.nodes[id].Status()
		if err != nil {
			t.Fatal(err)
		}
		sum += st.Solutions
	}
	if sum != 92 {
		t.Errorf("solutions on live nodes = %d, want 92", sum)
	}
}

func TestRollback(t *testing.T) {
	cases := []struct {
		name      string
		kills     [][]string
		snapshots bool
	}{
		{"node", [][]string{{"n3"}}, true},
		{"leader", [][]string{{"n0"}}, true},
		{"two-in-sequence", [][]string{{"n3"}, {"n1"}}, true},
		{"two-at-once", [][]string{{"n0", "n3"}}, true},
		{"no-snapshot", [][]string{{"n3"}}, false}, // computation starts again
	}
	for _, gr := range []struct {
		name string
		g    topology.Graph
	}{
		{"tree7", topology.Tree(nodeIDs(7), 2)},
		{"ring5", topology.Ring(nodeIDs(5))},
		{"mesh5", topology.FullMesh(nodeIDs(5))},
	} {
		for _, tc := range cases {
			t.Run(gr.name+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				runRollback(t, gr.g, tc.kills, tc.snapshots)
			})
		}
	}
}

// With delays as large as CheckDelays allows, the results of a snapshot
// of Tree(7,2) arrive far apart. The keepers must still store it as the
// last complete snapshot instead of dropping it as incomplete.
// Started from a leaf, the snapshot needs the most hops: the results
// come from 2 to 5 hops after the start.
func TestSnapshotCompleteAtDelayLimit(t *testing.T) {
	send, jitter := 12*time.Millisecond, 3*time.Millisecond
	if 2*(send+jitter) > testTimeout/2 {
		t.Fatal("bad test: delays over the CheckDelays limit")
	}
	c := startClusterDelay(t, topology.Tree(nodeIDs(7), 2), send, jitter)
	c.waitRepaired(t, "start")
	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}

	for id := 1; id <= 3; id++ {
		if err := c.nodes["n6"].StartSnapshot(id); err != nil {
			t.Fatalf("StartSnapshot(%d): %v", id, err)
		}
		if _, err := collector.Collect(c.inbox, id, 5*time.Second); err != nil {
			t.Fatalf("snapshot %d: %v", id, err)
		}
		c.waitComplete(t, id)
	}
}
