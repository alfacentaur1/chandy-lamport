package node

import (
	"sync"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// computeOf returns the computation node id knows of.
func (c *cluster) computeOf(t *testing.T, id string) transport.Compute {
	t.Helper()
	n := c.nodes[id]
	var cmp transport.Compute
	if !n.Do(func() { cmp = n.compute }) {
		t.Fatalf("%s stopped", id)
	}
	return cmp
}

// waitCompute waits until every live node has computation want.
func (c *cluster) waitCompute(t *testing.T, want transport.Compute, timeout time.Duration) {
	t.Helper()
	waitForIn(t, "computation "+want.String()+" on every node", timeout, func() bool {
		for _, id := range c.alive() {
			if c.computeOf(t, id) != want {
				return false
			}
		}
		return true
	}, c)
}

// A computation started on a node that is not the leader reaches every
// node by the COMPUTE_START flood, long before a heartbeat could carry
// it: no node steps, so no TASK carries it either.
func TestComputeSpreadsByFlood(t *testing.T) {
	mem := transport.NewMemory(0)
	c := startClusterWith(t, topology.Ring(nodeIDs(5)), mem, mem, productionTiming, nil, time.Hour)
	waitForIn(t, "agreement on n0", 20*time.Second, func() bool { return c.agree("n0") }, c)

	cmp, err := c.nodes["n3"].StartCompute(8)
	if err != nil {
		t.Fatal(err)
	}
	if cmp.Node != "n3" || cmp.N != 8 || cmp.Clock == 0 {
		t.Fatalf("computation %+v, want {clock>0, n3, 8}", cmp)
	}
	c.waitCompute(t, cmp, productionTiming.heartbeat/2)
	if got := c.boardsTo("n1"); got != 0 {
		t.Errorf("n1 got %d boards, want 0 (no node steps)", got)
	}
}

// Any node starts the computation; it ends with 92, every node agrees
// on it, and a second start anywhere is refused while it runs.
func TestComputeOnAnyNode(t *testing.T) {
	for _, gr := range graphs[:2] { // ring5, mesh5
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			c.waitRepaired(t, "start")
			cmp, err := c.nodes["n3"].StartCompute(8)
			if err != nil {
				t.Fatal(err)
			}
			c.waitCompute(t, cmp, 5*time.Second)
			if _, err := c.nodes["n1"].StartCompute(8); err != ErrComputeRunning {
				t.Errorf("second StartCompute on n1: got %v, want ErrComputeRunning", err)
			}
			c.waitTerminated(t, 1)
			c.checkSolutions(t)
		})
	}
}

// Two nodes start a computation at the same time, each unaware of the
// other's (their COMPUTE_STARTs are lost). Every node ends up with the
// one with the larger Lamport timestamp, learned from TASKs, WORK_REQUESTs
// and heartbeats alone (a node may take over the older one first), and
// it ends with 92: the older one is dropped everywhere, nothing of it is
// counted.
func TestConcurrentCompute(t *testing.T) {
	c := startClusterDelay(t, topology.Ring(nodeIDs(5)), 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	c.tr.mu.Lock()
	c.tr.drop = func(_ string, m transport.Msg) bool { return m.Type == transport.TypeComputeStart }
	c.tr.mu.Unlock()

	var wg sync.WaitGroup
	var c1, c3 transport.Compute
	var err1, err3 error
	wg.Add(2)
	go func() { defer wg.Done(); c1, err1 = c.nodes["n1"].StartCompute(8) }()
	go func() { defer wg.Done(); c3, err3 = c.nodes["n3"].StartCompute(8) }()
	wg.Wait()
	if err1 != nil || err3 != nil {
		t.Fatalf("StartCompute: n1 %v, n3 %v", err1, err3)
	}
	c.tr.mu.Lock()
	c.tr.drop = nil
	c.tr.mu.Unlock()

	winner, loser := c1, c3
	if c3.Compare(c1) > 0 {
		winner, loser = c3, c1
	}
	c.waitCompute(t, winner, 5*time.Second)
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
	// The node that started the older one dropped it for the newer one.
	switched := false
	for _, e := range c.events.find("COMPUTE_ADOPTED") {
		if e.node == loser.Node && e.attrs["compute"] == winner.String() && e.attrs["old"] == loser.String() {
			switched = true
		}
	}
	if !switched {
		t.Errorf("%s did not switch from %v to %v", loser.Node, loser, winner)
	}
}

// The computation does not need a leader: started right after the
// leader died, before anybody noticed, it still ends with 92.
func TestComputeWithoutLeader(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	c.stop("n0")
	c.leader = "n1"
	if _, err := c.nodes["n2"].StartCompute(8); err != nil {
		t.Fatalf("StartCompute on n2 with a dead leader: %v", err)
	}
	c.waitRepaired(t, "repair after n0")
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}

// The leader dies 2 s after it started the computation, before any
// snapshot. Its successor n1 never gets a TASK (its WORK_REQUESTs are
// lost), so it knows the computation only from COMPUTE_START. As the new
// leader it restarts the computation, which ends with 92.
func TestComputeLeaderDiesBeforeSnapshot(t *testing.T) {
	mem := transport.NewMemory(0)
	// 10 ms steps: N=8 lasts several seconds on four working nodes. The
	// test expects n1 to take over; with the 60 ms failure timeout of
	// testTiming a starved n1 (-race, the whole suite in parallel) was
	// sometimes declared dead by the others meanwhile, and n2 led. Four
	// times longer timeouts leave room for that and cost under a second.
	slower := timing{4 * testHeartbeat, 4 * testTimeout, 4 * testElection}
	c := startClusterWith(t, topology.Ring(nodeIDs(5)), mem, mem, slower, nil, 10*time.Millisecond)
	c.waitRepaired(t, "start")
	c.tr.mu.Lock()
	c.tr.drop = func(_ string, m transport.Msg) bool {
		return m.From == "n1" && m.Type == transport.TypeWorkRequest
	}
	c.tr.mu.Unlock()

	cmp, err := c.nodes["n0"].StartCompute(8)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(2 * time.Second)

	if st, err := c.nodes["n0"].Status(); err != nil || st.Terminated || len(c.events.find("TERMINATION_DETECTED")) > 0 {
		t.Fatalf("computation not running after 2 s (test too slow?): %+v %v", st, err)
	}
	if got := c.computeOf(t, "n1"); got != cmp {
		t.Fatalf("successor n1 has computation %v, want %v", got, cmp)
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
