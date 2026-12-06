package node

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/collector"
	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// With delayed messages, snapshots taken during the computation must
// catch boards in channels (InChannels > 0) and still count all 92
// solutions.
func TestSnapshotsWithDelays(t *testing.T) {
	g := topology.Ring(nodeIDs(5))

	mem := transport.NewMemory(0)
	tr := transport.NewDelay(mem, slog.New(slog.DiscardHandler))
	tr.SetDelays(5*time.Millisecond, 0, 5*time.Millisecond)
	defer tr.Close() // also closes mem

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
			n.Run(ctx)
		}()
	}
	defer func() {
		cancel()
		wg.Wait()
	}()

	first := nodes["n0"]
	if err := first.StartCompute(8); err != nil {
		t.Fatalf("StartCompute: %v", err)
	}

	deadline := time.Now().Add(90 * time.Second)
	withChannels := 0
	id, count := 0, 0
	for {
		id = startNext(t, first)
		count++
		results, err := collector.Collect(inbox, id, 20*time.Second)
		if err != nil {
			t.Fatalf("snapshot %d: %v", id, err)
		}
		rep := collector.Evaluate(id, results)

		if rep.Total != 92 {
			t.Errorf("snapshot %d: Total = %d, want 92 (report %+v)", id, rep.Total, rep)
		}
		if rep.InChannels > 0 {
			withChannels++
		}
		if rep.Terminated {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("computation did not terminate, last snapshot %d: %+v", id, rep)
		}
		// Only spaces the snapshots out; nothing waits on it.
		time.Sleep(20 * time.Millisecond)
	}

	if withChannels == 0 {
		t.Errorf("none of %d snapshots caught boards in channels", count)
	}
	t.Logf("%d snapshots, %d with boards in channels", count, withChannels)
}

// CheckDelays takes d = send + recv + jitter just under 1.5 s and
// rejects it at the limit.
func TestCheckDelays(t *testing.T) {
	ms := time.Millisecond
	cases := []struct {
		send, recv, jitter time.Duration
		ok                 bool
	}{
		{0, 0, 0, true},
		{1000 * ms, 0, 0, true},
		{600 * ms, 400 * ms, 200 * ms, true},
		{1499 * ms, 0, 0, true},
		{1000 * ms, 300 * ms, 199 * ms, true},
		{1500 * ms, 0, 0, false},
		{1000 * ms, 400 * ms, 100 * ms, false},
		{2 * time.Second, 0, 0, false},
	}
	for _, tc := range cases {
		err := CheckDelays(tc.send, tc.recv, tc.jitter)
		if (err == nil) != tc.ok {
			t.Errorf("CheckDelays(%v, %v, %v) = %v, want ok %v", tc.send, tc.recv, tc.jitter, err, tc.ok)
		}
	}
}
