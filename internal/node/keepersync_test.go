package node

import (
	"fmt"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
)

// runTwoKeepersDie takes one snapshot, then kills first and, after the
// rollback, second, with no snapshot in between. The new keeper got the
// snapshot by KEEPER_SYNC, so the second rollback still uses it instead
// of restarting the computation, and the result is 92.
func runTwoKeepersDie(t *testing.T, g topology.Graph, first, second, synced string) {
	c := startClusterDelay(t, g, 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{first, second})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)

	c.stop(first)
	c.waitRepaired(t, "failure of "+first)
	epoch := c.waitRollback(t, 0)
	waitFor(t, "KEEPER_SYNC to "+synced, func() bool {
		for _, e := range c.events.find("KEEPER_SYNC_RECV") {
			if e.node == synced && fmt.Sprint(e.attrs["snapshot"]) == fmt.Sprint(id) {
				return true
			}
		}
		return false
	}, c)

	c.stop(second)
	c.waitRepaired(t, "failure of "+second)
	c.waitRollback(t, epoch)

	rollbacks := c.events.find("ROLLBACK_START")
	last := rollbacks[len(rollbacks)-1]
	if got := fmt.Sprint(last.attrs["snapshot"]); got != fmt.Sprint(id) {
		t.Errorf("second rollback by %s used snapshot %s, want %d (0 = restart)", last.node, got, id)
	}
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}

// The leader dies, then the new leader dies before any new snapshot.
func TestKeeperSyncLeaderThenNewLeader(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			runTwoKeepersDie(t, gr.g, "n0", "n1", "n2")
		})
	}
}

// The successor dies, then the leader dies before any new snapshot.
func TestKeeperSyncSuccessorThenLeader(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			runTwoKeepersDie(t, gr.g, "n1", "n0", "n2")
		})
	}
}
