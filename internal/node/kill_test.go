package node

import (
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
)

// kill cuts node id off; it is no longer live for the checks.
func (c *cluster) kill(t *testing.T, id string) {
	t.Helper()
	if err := c.nodes[id].Kill(); err != nil {
		t.Fatalf("Kill %s: %v", id, err)
	}
	c.killed[id] = true
}

// revive brings node id back through via ("" = its own choice) and
// returns the node it joins through.
func (c *cluster) revive(t *testing.T, id, via string) string {
	t.Helper()
	got, err := c.nodes[id].Revive(via)
	if err != nil {
		t.Fatalf("Revive %s: %v", id, err)
	}
	delete(c.killed, id)
	return got
}

// checkSilent checks that the killed node id sends nothing for 10
// heartbeat intervals and still answers Status.
func (c *cluster) checkSilent(t *testing.T, id string) {
	t.Helper()
	before := c.tr.sentFrom(id)
	time.Sleep(10 * c.tm.heartbeat)
	if sent := c.tr.sentFrom(id) - before; sent > 0 {
		t.Errorf("killed %s sent %d messages", id, sent)
	}
	st, err := c.nodes[id].Status()
	if err != nil || !st.Killed {
		t.Errorf("killed %s: status %+v, %v, want killed", id, st, err)
	}
}

// checkNeighbors checks that node id has want neighbors.
func (c *cluster) checkNeighbors(t *testing.T, id string, want int) {
	t.Helper()
	st, err := c.nodes[id].Status()
	if err != nil {
		t.Fatal(err)
	}
	if len(st.Neighbors) != want {
		t.Errorf("%s: neighbors %v, want %d", id, st.Neighbors, want)
	}
}

// runKillRevive computes N=8 on ring5, kills victim after a complete
// snapshot, waits for the failure detection and rollback, revives it
// and checks that it joins again and the computation ends with 92.
func runKillRevive(t *testing.T, victim, wantVia, newLeader string) {
	c := startClusterDelay(t, topology.Ring(nodeIDs(5)), 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{victim})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)

	c.kill(t, victim)
	c.leader = newLeader
	c.checkSilent(t, victim)
	c.waitRepaired(t, "failure of "+victim)
	epoch := c.waitRollback(t, 0)

	if via := c.revive(t, victim, ""); via != wantVia {
		t.Errorf("revive via %s, want %s", via, wantVia)
	}
	c.waitRepaired(t, victim+" joined again")
	c.checkEpoch(t, epoch) // an ordinary join: no rollback
	c.checkNeighbors(t, victim, 2)
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}

// A killed node is detected as failed (rollback); revived, it joins
// through the last leader it knew.
func TestKillRevive(t *testing.T) {
	t.Parallel()
	runKillRevive(t, "n3", "n0", "n0")
}

// A killed leader is replaced; revived, it joins through its first
// former neighbor and goes to the end of the succession order.
func TestKillReviveLeader(t *testing.T) {
	t.Parallel()
	runKillRevive(t, "n0", "n1", "n1")
}

// Revived before its failure was detected, the node is still a member:
// the leader removes it as failed (rollback) and adds it again.
func TestReviveBeforeDetection(t *testing.T) {
	t.Parallel()
	c := startClusterDelay(t, topology.Ring(nodeIDs(5)), 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)

	start := time.Now()
	c.kill(t, "n3")
	c.revive(t, "n3", "")
	if d := time.Since(start); d >= c.tm.timeout {
		t.Fatalf("bad test: revive took %v, failureTimeout %v", d, c.tm.timeout)
	}
	c.waitRollback(t, 0)
	c.waitRepaired(t, "n3 removed and added again")
	c.checkNeighbors(t, "n3", 2)

	downs := c.events.find("NODE_DOWN")
	joined := c.events.find("NODE_JOINED")
	if len(downs) == 0 || len(joined) == 0 || downs[0].node != "n0" || downs[0].attrs["node"] != "n3" {
		t.Errorf("want the leader n0 to remove n3 on its JOIN: NODE_DOWN %v, NODE_JOINED %v", downs, joined)
	}
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}
