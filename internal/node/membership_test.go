package node

import (
	"context"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// Short heartbeat and election timing for tests.
const (
	testHeartbeat = 10 * time.Millisecond
	testTimeout   = 60 * time.Millisecond
	testElection  = 40 * time.Millisecond
)

// timing is the heartbeat interval, failure timeout and election
// timeout of a test cluster.
type timing struct {
	heartbeat, timeout, election time.Duration
}

// testTiming is the default timing of test clusters.
var testTiming = timing{testHeartbeat, testTimeout, testElection}

// cluster is a set of running nodes on one in-memory network.
type cluster struct {
	g      topology.Graph
	tr     *countingTransport
	mem    *transport.Memory    // the network under tr (Disconnect, Queued)
	inbox  <-chan transport.Msg // collector's messages
	nodes  map[string]*Node
	cancel map[string]context.CancelFunc
	done   map[string]chan struct{}
	leader string          // expected leader; "" = the smallest live ID
	tm     timing          // timing of every node
	events *eventLog       // termination events of all nodes
	step   time.Duration   // step interval of every node
	killed map[string]bool // nodes cut off by Kill, not live until Revive
}

// startCluster runs one node per vertex of g. Every node knows all
// nodes of g as members, like with -topology.
func startCluster(t *testing.T, g topology.Graph) *cluster {
	t.Helper()
	mem := transport.NewMemory(time.Millisecond)
	return startClusterOn(t, g, mem, mem, testTiming)
}

// startClusterDelay is startCluster with messages delayed by the
// DelayTransport, like POST /setDelay does.
func startClusterDelay(t *testing.T, g topology.Graph, send, jitter time.Duration) *cluster {
	t.Helper()
	return startClusterDelayTiming(t, g, send, jitter, testTiming)
}

// startClusterDelayTiming is startClusterDelay with the given timing.
func startClusterDelayTiming(t *testing.T, g topology.Graph, send, jitter time.Duration, tm timing) *cluster {
	t.Helper()
	mem := transport.NewMemory(0)
	d := transport.NewDelay(mem, slog.New(slog.DiscardHandler))
	d.SetDelays(send, 0, jitter)
	return startClusterOn(t, g, d, mem, tm)
}

// startClusterOn runs the nodes on tr, which runs on top of mem (the
// collector reads mem directly). Closing tr must close mem too.
func startClusterOn(t *testing.T, g topology.Graph, tr transport.Transport, mem *transport.Memory, tm timing) *cluster {
	t.Helper()
	return startClusterWith(t, g, tr, mem, tm, nil, time.Millisecond)
}

// startClusterWith is startClusterOn where the nodes in routes send and
// receive through their own transport (on top of mem), and every node
// steps every step.
func startClusterWith(t *testing.T, g topology.Graph, tr transport.Transport, mem *transport.Memory, tm timing,
	routes map[string]transport.Transport, step time.Duration) *cluster {
	t.Helper()
	c := &cluster{
		g:      g,
		mem:    mem,
		tm:     tm,
		tr:     newCountingTransport(tr),
		nodes:  make(map[string]*Node),
		cancel: make(map[string]context.CancelFunc),
		done:   make(map[string]chan struct{}),
		events: &eventLog{},
		step:   step,
		killed: make(map[string]bool),
	}
	for id, r := range routes {
		c.tr.routes[id] = r
	}
	inbox, err := mem.Consume(transport.CollectorID)
	if err != nil {
		t.Fatal(err)
	}
	c.inbox = inbox
	for _, id := range topology.IDs(g) {
		c.start(id)
	}

	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
		tr.Close()
	})
	return c
}

// start runs a new node with the given ID. Used at start and to
// restart a stopped node, which comes back with a fresh state.
func (c *cluster) start(id string) {
	n := New(id, c.g[id], c.tr, c.events.logger(id))
	n.SetGraph(c.g)
	c.launch(n)
}

// join runs a new node with the given ID that joins through via, like
// node -join via. It replaces a stopped node with the same ID.
func (c *cluster) join(id, via string) {
	n := New(id, nil, c.tr, c.events.logger(id))
	n.SetJoin(via)
	c.launch(n)
}

// launch sets the test timing and runs n.
func (c *cluster) launch(n *Node) {
	id := n.ID
	n.SetHeartbeat(c.tm.heartbeat, c.tm.timeout, c.tm.election)
	n.stepInterval = c.step

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	c.nodes[id], c.cancel[id], c.done[id] = n, cancel, done
	go func() {
		n.Run(ctx)
		close(done)
	}()
}

// stop ends the node's event loop, like a crash: it says nothing to anyone.
func (c *cluster) stop(id string) {
	c.cancel[id]()
	<-c.done[id]
}

// alive returns the IDs of the nodes that are still running and not
// killed, sorted.
func (c *cluster) alive() []string {
	var ids []string
	for id := range c.nodes {
		select {
		case <-c.done[id]:
		default:
			if !c.killed[id] {
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	return ids
}

// agree reports whether every running node has the given leader, no
// election in progress and exactly the running nodes as members.
func (c *cluster) agree(leader string) bool {
	want := c.alive()
	for _, id := range want {
		st, err := c.nodes[id].Status()
		if err != nil || st.Leader != leader || st.Electing || st.WaitingCoordinator ||
			!slices.Equal(st.Members, want) {
			return false
		}
	}
	return true
}

// coordinatorSenders returns the nodes that sent at least one COORDINATOR.
func (c *cluster) coordinatorSenders() []string {
	c.tr.mu.Lock()
	defer c.tr.mu.Unlock()
	var ids []string
	for id := range c.tr.coordinators {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids
}

// describe returns the election state of every running node, for errors.
func (c *cluster) describe() string {
	var b strings.Builder
	for _, id := range c.alive() {
		st, _ := c.nodes[id].Status()
		b.WriteString(id + ": leader=" + st.Leader + " members=[" + strings.Join(st.Members, ",") + "]")
		b.WriteString(" epoch=" + strconv.Itoa(st.Epoch))
		if st.Electing {
			b.WriteString(" electing")
		}
		if st.WaitingCoordinator {
			b.WriteString(" waitingCoordinator")
		}
		b.WriteString("\n")
	}
	return b.String()
}

// waitFor polls cond until it is true or 5 s pass.
func waitFor(t *testing.T, what string, cond func() bool, c *cluster) {
	t.Helper()
	waitForIn(t, what, 5*time.Second, cond, c)
}

// waitForIn polls cond until it is true or the timeout expires.
func waitForIn(t *testing.T, what string, timeout time.Duration, cond func() bool, c *cluster) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timeout waiting for %s; state:\n%s", what, c.describe())
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// graphs are the topologies every membership test runs on.
var graphs = []struct {
	name string
	g    topology.Graph
}{
	{"ring5", topology.Ring(nodeIDs(5))},
	{"mesh5", topology.FullMesh(nodeIDs(5))},
	{"tree7", topology.Tree(nodeIDs(7), 2)},
}

// forGraphs runs test on every graph in parallel.
func forGraphs(t *testing.T, test func(t *testing.T, c *cluster)) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			test(t, startCluster(t, gr.g))
		})
	}
}

func TestElectionAtStart(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		if got := c.coordinatorSenders(); !slices.Equal(got, []string{"n0"}) {
			t.Errorf("COORDINATOR sent by %v, want only n0", got)
		}
	})
}

func TestNodeDown(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		c.stop("n3")
		waitFor(t, "n3 removed, leader still n0", func() bool { return c.agree("n0") }, c)
	})
}

func TestLeaderDown(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		c.stop("n0")
		waitFor(t, "new leader n1", func() bool { return c.agree("n1") }, c)
	})
}

func TestLeaderAndNextDown(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		// Both at once, like a crashed VM running two nodes.
		c.stop("n0")
		c.stop("n1")
		waitFor(t, "new leader n2", func() bool { return c.agree("n2") }, c)
	})
}

// An old leader that restarts does not take the leadership back.
func TestOldLeaderRestarts(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		c.stop("n0")
		waitFor(t, "new leader n1", func() bool { return c.agree("n1") }, c)

		// n0 comes back with a fresh state (like a process restarted
		// with -topology instead of -join) and, as the first in the
		// order, announces itself as the leader. The others know it is
		// dead and drop that; the leader n1 fences it, so it joins again
		// at the end of the succession order and n1 stays the leader.
		// (Before, n0 took the leadership back: a joining node never does,
		// and a node coming back after a failure now always joins.)
		c.start("n0")
		waitFor(t, "n0 member again, n1 still leader", func() bool { return c.agree("n1") }, c)
		if len(c.events.find("FENCED")) == 0 {
			t.Error("n0 was not fenced")
		}
		if st, _ := c.nodes["n1"].Status(); slices.Index(st.Order, "n0") < slices.Index(st.Order, "n1") {
			t.Errorf("succession order %v, want n0 after n1", st.Order)
		}
	})
}

func TestConcurrentElections(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

		// Two nodes start an election at the same moment.
		start := make(chan struct{})
		done := make(chan struct{})
		for _, id := range []string{"n3", "n4"} {
			n := c.nodes[id]
			go func() {
				<-start
				n.Do(n.startElection)
				done <- struct{}{}
			}()
		}
		close(start)
		<-done
		<-done

		waitFor(t, "single leader n0", func() bool { return c.agree("n0") }, c)
	})
}

func TestSingleIsLeaderAndSilent(t *testing.T) {
	c := startCluster(t, topology.Single("n0"))

	st, err := c.nodes["n0"].Status()
	if err != nil {
		t.Fatal(err)
	}
	if !st.IsLeader || st.Leader != "n0" {
		t.Errorf("status = %+v, want n0 as its own leader", st)
	}

	// Nothing can be awaited here: wait some heartbeats and check that
	// nothing was sent.
	time.Sleep(10 * testHeartbeat)
	c.tr.mu.Lock()
	defer c.tr.mu.Unlock()
	if c.tr.sent != 0 {
		t.Errorf("single node sent %d messages, want 0", c.tr.sent)
	}
}

// The election and heartbeats run alongside the computation and must
// not disturb it.
func TestComputeWithElection(t *testing.T) {
	forGraphs(t, func(t *testing.T, c *cluster) {
		var nodes []*Node
		for _, id := range topology.IDs(c.g) {
			nodes = append(nodes, c.nodes[id])
		}

		if _, err := c.nodes["n0"].StartCompute(8); err != nil {
			t.Fatal(err)
		}
		var cur totals
		waitFor(t, "end of computation", func() bool {
			cur = readTotals(t, nodes)
			return cur.processed > 0 && cur.processed == cur.created+1
		}, c)

		if cur.solutions != 92 {
			t.Errorf("solutions = %d, want 92", cur.solutions)
		}
		if !c.agree("n0") {
			t.Errorf("membership changed during the computation:\n%s", c.describe())
		}
	})
}

// Delays as large as CheckDelays allows must not cause false failure
// detections, even while the computation sends many messages: every
// node sends more heartbeats per second than 1 / delay.
//
// The timing is twice the default, so a short pause of the whole test
// process (all tests run in parallel) is not taken for a failure; the
// delays are close to the CheckDelays limit of this timing (40 ms).
func TestNoFalseFailuresAtDelayLimit(t *testing.T) {
	tm := timing{2 * testHeartbeat, 2 * testTimeout, 2 * testElection}
	send, jitter := 30*time.Millisecond, 6*time.Millisecond
	if err := checkDelays(send+jitter, tm.heartbeat, tm.timeout, tm.election); err != nil {
		t.Fatalf("bad test: %v", err)
	}
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startClusterDelayTiming(t, gr.g, send, jitter, tm)
			waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

			if _, err := c.nodes["n0"].StartCompute(8); err != nil {
				t.Fatal(err)
			}
			// Nothing to wait for: let ~100 heartbeat intervals pass.
			time.Sleep(100 * tm.heartbeat)
			// A node declared dead and taken back keeps the members, but
			// not its edges, so check the failures and the graph too.
			c.tr.mu.Lock()
			downs := c.tr.nodeDowns
			c.tr.mu.Unlock()
			if downs > 0 {
				t.Errorf("%d NODE_DOWN sent, no node failed", downs)
			}
			if err := c.repaired(); err != nil {
				t.Errorf("graph or membership changed: %v\n%s", err, c.describe())
			}
		})
	}
}
