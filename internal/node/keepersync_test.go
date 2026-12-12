package node

import (
	"fmt"
	"log/slog"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// runTwoKeepersDie takes one snapshot, then kills first and, after the
// rollback, second, with no snapshot in between. The new keeper got the
// snapshot by KEEPER_SYNC, so the second rollback still uses it instead
// of restarting the computation, and the result is 92.
//
// "No snapshot in between" needs the computation to run until the second
// failure: once it ends, the termination detection takes a snapshot
// (auto), and the second rollback rightly uses that newer one. With 1 ms
// steps N=8 lasted under a second and the second failure came at up to
// 0.4 s, so under load (-race, the whole suite) it sometimes ended
// first. 10 ms steps make it about ten times longer than that window.
func runTwoKeepersDie(t *testing.T, g topology.Graph, first, second, synced string) {
	mem := transport.NewMemory(0)
	d := transport.NewDelay(mem, slog.New(slog.DiscardHandler))
	d.SetDelays(2*time.Millisecond, 0, 2*time.Millisecond)
	c := startClusterWith(t, g, d, mem, testTiming, nil, 10*time.Millisecond)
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

	if n := c.events.autoSnapshots(); n > 0 {
		t.Fatalf("bad test: the computation ended before the second failure (%d automatic snapshots)", n)
	}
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
