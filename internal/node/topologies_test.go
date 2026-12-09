package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// countingTransport wraps a Transport and counts the messages sent
// through it, so tests can check the snapshot without changing the node.
type countingTransport struct {
	transport.Transport

	mu           sync.Mutex
	marks        map[int]int            // snapshot ID -> MARKs sent
	results      map[int]map[string]int // snapshot ID -> node -> results sent to the collector
	workRequests int
	requestsTo   map[[2]string]int // [from, to] -> WORK_REQUESTs
	sent         int               // all messages
	coordinators map[string]int    // node -> COORDINATOR messages it sent
	boardsTo     map[string]int    // node -> boards sent to it in TASKs
	tasksTo      map[string]int    // node -> TASKs sent to it, also empty ones
	nodeDowns    int               // NODE_DOWN messages, i.e. failures detected
	byType       map[transport.MsgType]int
	requestTimes map[string][]time.Time                // node -> when it sent each WORK_REQUEST
	drop         func(to string, m transport.Msg) bool // if set and true, m is not sent
	sentBy       map[string]int                        // node -> messages it sent
	routes       map[string]transport.Transport        // node -> its own transport (e.g. delayed); set before start
	boardsSentAt map[string]time.Time                  // node -> when it last sent a TASK with boards
}

func newCountingTransport(tr transport.Transport) *countingTransport {
	return &countingTransport{
		Transport:  tr,
		marks:      make(map[int]int),
		results:    make(map[int]map[string]int),
		requestsTo: make(map[[2]string]int),

		coordinators: make(map[string]int),
		boardsTo:     make(map[string]int),
		tasksTo:      make(map[string]int),
		byType:       make(map[transport.MsgType]int),
		requestTimes: make(map[string][]time.Time),
		sentBy:       make(map[string]int),
		routes:       make(map[string]transport.Transport),
		boardsSentAt: make(map[string]time.Time),
	}
}

// Consume receives through the node's own transport, if it has one.
func (c *countingTransport) Consume(id string) (<-chan transport.Msg, error) {
	if r, ok := c.routes[id]; ok {
		return r.Consume(id)
	}
	return c.Transport.Consume(id)
}

// StopConsuming, Purge and Connected go to the node's own transport too.
func (c *countingTransport) StopConsuming(id string) error {
	if r, ok := c.routes[id]; ok {
		return r.StopConsuming(id)
	}
	return c.Transport.StopConsuming(id)
}

func (c *countingTransport) Purge(id string) error {
	if r, ok := c.routes[id]; ok {
		return r.Purge(id)
	}
	return c.Transport.Purge(id)
}

func (c *countingTransport) Connected(id string) bool {
	if r, ok := c.routes[id]; ok {
		return r.Connected(id)
	}
	return c.Transport.Connected(id)
}

// sentFrom returns how many messages node id sent.
func (c *countingTransport) sentFrom(id string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sentBy[id]
}

// Send counts m and passes it on.
func (c *countingTransport) Send(to string, m transport.Msg) error {
	c.mu.Lock()
	if c.drop != nil && c.drop(to, m) {
		c.mu.Unlock()
		return nil // lost on the way
	}
	c.sent++
	c.sentBy[m.From]++
	c.byType[m.Type]++
	switch m.Type {
	case transport.TypeMark:
		c.marks[m.SnapshotID]++
	case transport.TypeSnapshotResult:
		if to != transport.CollectorID {
			break // copy for a keeper
		}
		if c.results[m.SnapshotID] == nil {
			c.results[m.SnapshotID] = make(map[string]int)
		}
		c.results[m.SnapshotID][m.From]++
	case transport.TypeWorkRequest:
		c.workRequests++
		c.requestsTo[[2]string{m.From, to}]++
		c.requestTimes[m.From] = append(c.requestTimes[m.From], time.Now())
	case transport.TypeCoordinator:
		c.coordinators[m.From]++
	case transport.TypeNodeDown:
		c.nodeDowns++
	case transport.TypeTask:
		c.boardsTo[to] += len(m.Boards)
		c.tasksTo[to]++
		if len(m.Boards) > 0 {
			c.boardsSentAt[m.From] = time.Now()
		}
	}
	inner, ok := c.routes[m.From]
	c.mu.Unlock()
	if ok {
		return inner.Send(to, m)
	}
	return c.Transport.Send(to, m)
}

// lastBoardsFrom returns when node id last sent a TASK with boards
// (zero if never). It is the time the node handed it to its transport,
// before any delay.
func (c *countingTransport) lastBoardsFrom(id string) time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.boardsSentAt[id]
}

func (c *countingTransport) marksOf(id int) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.marks[id]
}

// nodeIDs returns n IDs: n0, n1, ...
func nodeIDs(n int) []string {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("n%d", i)
	}
	return ids
}

// TestTopologies runs the whole system (n-queens for N=8 plus repeated
// snapshots) on different graphs and checks every snapshot.
func TestTopologies(t *testing.T) {
	cases := []struct {
		name    string
		g       topology.Graph
		starter string // node that starts the snapshots; the leader starts the computation
	}{
		{"single", topology.Single("n0"), "n0"},
		{"pair", topology.Pair("n0", "n1"), "n0"},
		{"line5", topology.Line(nodeIDs(5)), "n0"},
		{"ring5", topology.Ring(nodeIDs(5)), "n0"},
		{"mesh5", topology.FullMesh(nodeIDs(5)), "n0"},
		{"tree7-root", topology.Tree(nodeIDs(7), 2), "n0"},
		{"tree7-leaf", topology.Tree(nodeIDs(7), 2), "n6"},
	}
	seeds := []uint64{1, 2}

	for _, tc := range cases {
		for _, seed := range seeds {
			t.Run(fmt.Sprintf("%s/seed%d", tc.name, seed), func(t *testing.T) {
				t.Parallel()
				runTopology(t, tc.g, tc.starter, seed)
			})
		}
	}
}

// runTopology starts one node per vertex of g, computes N=8 from the
// leader (the smallest ID) and takes snapshots from starter until one
// shows the computation has terminated.
func runTopology(t *testing.T, g topology.Graph, starter string, seed uint64) {
	if err := topology.Validate(g); err != nil {
		t.Fatalf("bad test graph: %v", err)
	}

	mem := transport.NewMemorySeeded(2*time.Millisecond, seed)
	tr := newCountingTransport(mem)
	inbox, err := mem.Consume(transport.CollectorID)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	nodes := make(map[string]*Node)
	for _, id := range topology.IDs(g) {
		n := New(id, g[id], tr, slog.New(slog.DiscardHandler))
		n.SetGraph(g) // like -topology: every node knows all nodes
		n.stepInterval = time.Millisecond
		nodes[id] = n
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := n.Run(ctx); err != nil {
				t.Errorf("Run %s: %v", id, err)
			}
		}()
	}
	stopAll := func() {
		cancel()
		wg.Wait()
	}
	defer mem.Close()
	defer stopAll()

	first := nodes[starter]
	single := len(g) == 1

	if _, err := nodes[topology.IDs(g)[0]].StartCompute(8); err != nil { // the leader
		t.Fatalf("StartCompute: %v", err)
	}

	wantMarks := 2 * topology.Edges(g)
	deadline := time.Now().Add(60 * time.Second)
	id, mid := 0, 0
	var ids []int // snapshots taken by the test
	for {
		id = startNext(t, first)
		ids = append(ids, id)
		if single {
			// Without neighbors the snapshot must finish inside StartSnapshot.
			st, err := first.Status()
			if err != nil {
				t.Fatal(err)
			}
			if st.SnapshotActive {
				t.Fatalf("snapshot %d still running on a single node", id)
			}
		}

		results, err := collector.Collect(inbox, id, 10*time.Second)
		if err != nil {
			t.Fatalf("snapshot %d: %v", id, err)
		}
		rep := collector.Evaluate(id, results)

		if rep.Total != 92 {
			t.Errorf("snapshot %d: Total = %d, want 92 (report %+v)", id, rep.Total, rep)
		}
		// All results are in, so every node has already sent its MARKs.
		if got := tr.marksOf(id); got != wantMarks {
			t.Errorf("snapshot %d: %d MARKs sent, want 2 × %d edges = %d", id, got, wantMarks/2, wantMarks)
		}

		if rep.Terminated {
			if rep.Solutions != 92 {
				t.Errorf("terminated snapshot %d: Solutions = %d, want 92", id, rep.Solutions)
			}
			break
		}
		mid++

		if time.Now().After(deadline) {
			t.Fatalf("computation did not terminate, last snapshot %d: %+v", id, rep)
		}
		// Let the computation go on a bit before the next snapshot.
		// This only spaces the snapshots out; nothing waits on it.
		time.Sleep(20 * time.Millisecond)
	}
	if mid == 0 {
		t.Error("no snapshot was taken while the computation was running")
	}

	// Stop the nodes so nothing more is sent, then check the counts.
	stopAll()

	tr.mu.Lock()
	defer tr.mu.Unlock()
	for _, sid := range ids {
		for _, nid := range topology.IDs(g) {
			if c := tr.results[sid][nid]; c != 1 {
				t.Errorf("snapshot %d: node %s sent %d results, want 1", sid, nid, c)
			}
		}
	}
	if single && tr.workRequests != 0 {
		t.Errorf("single node sent %d WORK_REQUESTs, want 0", tr.workRequests)
	}
	t.Logf("%s: %d snapshots (%d during the computation), %d MARKs each",
		t.Name(), len(ids), mid, wantMarks)
}

// startNext starts a snapshot from n with the next free ID and returns
// the ID. An automatic snapshot (termination detection) may be running
// on n: then it tries again.
func startNext(t *testing.T, n *Node) int {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		id, err := n.StartNextSnapshot()
		if err == nil {
			return id
		}
		if !errors.Is(err, ErrSnapshotRunning) || time.Now().After(deadline) {
			t.Fatalf("StartNextSnapshot: %v", err)
		}
		time.Sleep(time.Millisecond)
	}
}
