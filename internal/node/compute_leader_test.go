package node

import (
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// computeNOf returns the board size node id knows of (computeN).
func (c *cluster) computeNOf(t *testing.T, id string) int {
	t.Helper()
	n := c.nodes[id]
	var size int
	if !n.Do(func() { size = n.computeN }) {
		t.Fatalf("%s stopped", id)
	}
	return size
}

// After StartCompute on the leader every node knows N within about two
// heartbeats from HEARTBEAT_ACK alone: no node steps, so no TASK
// carries it.
func TestComputeNSpreadsByHeartbeat(t *testing.T) {
	mem := transport.NewMemory(0)
	c := startClusterWith(t, topology.Ring(nodeIDs(5)), mem, mem, productionTiming, nil, time.Hour)
	waitForIn(t, "agreement on n0", 20*time.Second, func() bool { return c.agree("n0") }, c)

	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	// One heartbeat until the next HEARTBEAT is sent, its ACK carries N;
	// a little more for the scheduling.
	waitForIn(t, "computeN 8 on every node", 2*productionTiming.heartbeat+500*time.Millisecond, func() bool {
		for _, id := range c.alive() {
			if c.computeNOf(t, id) != 8 {
				return false
			}
		}
		return true
	}, c)
	if got := c.boardsTo("n1"); got != 0 {
		t.Errorf("n1 got %d boards, want 0 (no node steps)", got)
	}
}

// The leader dies 2 s after it started the computation, before any
// snapshot. Its successor n1 never gets a TASK (its WORK_REQUESTs are
// lost), so it knows N only from HEARTBEAT_ACK. As the new leader it
// restarts the computation, which ends with 92.
func TestComputeLeaderDiesBeforeSnapshot(t *testing.T) {
	mem := transport.NewMemory(0)
	// 10 ms steps: N=8 lasts several seconds on four working nodes.
	c := startClusterWith(t, topology.Ring(nodeIDs(5)), mem, mem, testTiming, nil, 10*time.Millisecond)
	c.waitRepaired(t, "start")
	c.tr.mu.Lock()
	c.tr.drop = func(_ string, m transport.Msg) bool {
		return m.From == "n1" && m.Type == transport.TypeWorkRequest
	}
	c.tr.mu.Unlock()

	if err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)

	if st, err := c.nodes["n0"].Status(); err != nil || st.Terminated || len(c.events.find("TERMINATION_DETECTED")) > 0 {
		t.Fatalf("computation not running after 2 s (test too slow?): %+v %v", st, err)
	}
	if got := c.computeNOf(t, "n1"); got != 8 {
		t.Fatalf("successor n1 has computeN %d, want 8 from HEARTBEAT_ACK", got)
	}
	if got := c.boardsTo("n1"); got != 0 {
		t.Fatalf("n1 got %d boards, want 0", got)
	}

	c.stop("n0")
	c.tr.mu.Lock()
	c.tr.drop = nil
	c.tr.mu.Unlock()

	c.waitRepaired(t, "repair after n0")
	c.waitTerminated(t, 1)
	if got := c.rollbackSnapshot(t); got != 0 {
		t.Errorf("rollback to snapshot %d, want 0 (restart, no snapshot)", got)
	}
	if st, _ := c.nodes["n1"].Status(); !st.IsLeader {
		t.Errorf("n1 is not the leader: %s", c.describe())
	}
	c.checkSolutions(t)
}
