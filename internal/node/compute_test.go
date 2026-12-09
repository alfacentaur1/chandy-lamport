package node

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// totals is the sum of the counters of all nodes.
type totals struct {
	solutions, created, processed int
}

// readTotals reads the counters of every node through Do, so the
// event loops are never accessed from the test goroutine directly.
func readTotals(t *testing.T, nodes []*Node) totals {
	t.Helper()
	var sum totals
	for _, n := range nodes {
		ok := n.Do(func() {
			sum.solutions += n.app.Solutions
			sum.created += n.app.Created
			sum.processed += n.app.Processed
		})
		if !ok {
			t.Fatalf("node %s stopped", n.ID)
		}
	}
	return sum
}

// Five nodes share the work of the 8-queens problem over an in-memory
// network with random delays. Together they must find all 92 solutions.
func TestDistributedCompute(t *testing.T) {
	graph := map[string][]string{
		"A": {"B", "C"},
		"B": {"A", "C"},
		"C": {"A", "B", "D"},
		"D": {"C", "E"},
		"E": {"D"},
	}

	tr := transport.NewMemory(2 * time.Millisecond)
	defer tr.Close()

	ctx, cancel := context.WithCancel(context.Background())
	errs := make(chan error, len(graph))

	var nodes []*Node
	for id, neighbors := range graph {
		n := New(id, neighbors, tr, slog.New(slog.DiscardHandler))
		n.stepInterval = time.Millisecond // 500 ms would make the test take minutes
		nodes = append(nodes, n)
		go func() { errs <- n.Run(ctx) }()
	}
	// Stop all nodes and wait for them before the test returns.
	defer func() {
		cancel()
		for range nodes {
			if err := <-errs; err != nil {
				t.Errorf("Run: %v", err)
			}
		}
	}()

	// Any node can start the computation; the test starts it on A, the
	// leader from the start (smallest ID), which then holds all boards.
	var leader *Node
	for _, n := range nodes {
		if n.ID == "A" {
			leader = n
		}
	}
	if _, err := leader.StartCompute(8); err != nil {
		t.Fatalf("StartCompute: %v", err)
	}

	// Termination detection runs on the 1 s heartbeat here, too slow
	// for this test, so poll: the computation is done when every created
	// board has been processed (+1 for the empty root board). The
	// counters are read node by node, not at one instant, so require
	// the same result twice in a row.
	deadline := time.After(30 * time.Second)
	var prev totals
	for {
		select {
		case <-deadline:
			t.Fatalf("computation did not finish, last totals %+v", prev)
		case <-time.After(50 * time.Millisecond):
		}

		cur := readTotals(t, nodes)
		done := cur.processed > 0 && cur.processed == cur.created+1
		if done && cur == prev {
			break
		}
		prev = cur
	}

	if prev.solutions != 92 {
		t.Errorf("total solutions = %d, want 92", prev.solutions)
	}

	// The work should really be distributed, not all done by one node.
	busy := 0
	for _, n := range nodes {
		n.Do(func() {
			if n.app.Processed > 0 {
				busy++
			}
		})
	}
	if busy < 2 {
		t.Errorf("only %d node(s) processed boards, want at least 2", busy)
	}
}
