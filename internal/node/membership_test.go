package node

import (
	"context"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// Short heartbeat timing for tests.
const (
	testHeartbeat = 10 * time.Millisecond
	testTimeout   = 60 * time.Millisecond
)

// cluster is a set of running nodes on one in-memory network.
type cluster struct {
	tr     *countingTransport
	nodes  map[string]*Node
	cancel map[string]context.CancelFunc
	done   map[string]chan struct{}
}

// startCluster runs one node per vertex of g. Every node knows all
// nodes of g as members, like with -topology.
func startCluster(t *testing.T, g topology.Graph) *cluster {
	t.Helper()
	mem := transport.NewMemory(time.Millisecond)
	c := &cluster{
		tr:     newCountingTransport(mem),
		nodes:  make(map[string]*Node),
		cancel: make(map[string]context.CancelFunc),
		done:   make(map[string]chan struct{}),
	}

	for _, id := range topology.IDs(g) {
		n := New(id, g[id], c.tr, slog.New(slog.DiscardHandler))
		n.SetMembers(topology.IDs(g))
		n.SetHeartbeat(testHeartbeat, testTimeout)
		n.stepInterval = time.Millisecond

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		c.nodes[id], c.cancel[id], c.done[id] = n, cancel, done
		go func() {
			n.Run(ctx)
			close(done)
		}()
	}

	t.Cleanup(func() {
		for id := range c.nodes {
			c.stop(id)
		}
		mem.Close()
	})
	return c
}

// stop ends the node's event loop, like a crash: it says nothing to anyone.
func (c *cluster) stop(id string) {
	c.cancel[id]()
	<-c.done[id]
}

// alive returns the IDs of the nodes that are still running, sorted.
func (c *cluster) alive() []string {
	var ids []string
	for id := range c.nodes {
		select {
		case <-c.done[id]:
		default:
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids
}

// agree reports whether every running node has the given leader and
// exactly the running nodes as members.
func (c *cluster) agree(leader string) bool {
	want := c.alive()
	for _, id := range want {
		st, err := c.nodes[id].Status()
		if err != nil || st.Leader != leader || !slices.Equal(st.Members, want) {
			return false
		}
	}
	return true
}

// describe returns leader and members of every running node, for errors.
func (c *cluster) describe() string {
	s := ""
	for _, id := range c.alive() {
		st, _ := c.nodes[id].Status()
		s += id + ": leader=" + st.Leader + " members=[" + strings.Join(st.Members, ",") + "]\n"
	}
	return s
}

// waitFor polls cond until it is true or the timeout expires.
func waitFor(t *testing.T, what string, cond func() bool, c *cluster) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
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

func TestLeaderAtStart(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)
		})
	}
}

func TestNodeDown(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

			c.stop("n3")
			waitFor(t, "n3 removed, leader still n0", func() bool { return c.agree("n0") }, c)
		})
	}
}

func TestLeaderDown(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

			c.stop("n0")
			waitFor(t, "new leader n1", func() bool { return c.agree("n1") }, c)
		})
	}
}

func TestLeaderAndNextDown(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			waitFor(t, "agreement on n0", func() bool { return c.agree("n0") }, c)

			// Both at once, like a crashed VM running two nodes.
			c.stop("n0")
			c.stop("n1")
			waitFor(t, "new leader n2", func() bool { return c.agree("n2") }, c)
		})
	}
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

// Heartbeats run alongside the computation and must not disturb it.
func TestComputeWithHeartbeats(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			c := startCluster(t, gr.g)
			var nodes []*Node
			for _, id := range topology.IDs(gr.g) {
				nodes = append(nodes, c.nodes[id])
			}

			if err := c.nodes["n0"].StartCompute(8); err != nil {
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
}
