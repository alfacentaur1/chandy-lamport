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
	if _, err := first.StartCompute(8); err != nil {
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

// productionTiming is the timing of a real node (the constants).
var productionTiming = timing{defaultHeartbeatInterval, defaultFailureTimeout, defaultElectionTimeout}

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

// Other timeouts move the limit: min(election/2, (failure - heartbeat)/2).
// Invalid combinations are rejected by Validate.
func TestCheckDelaysOtherTiming(t *testing.T) {
	s := time.Second
	ms := time.Millisecond
	cases := []struct {
		tm                 Timing
		send, recv, jitter time.Duration
		ok                 bool
	}{
		{Timing{s, 10 * s, 6 * s}, 2 * s, 0, 0, true}, // the recommendation for 2 s delays
		{Timing{s, 10 * s, 6 * s}, 2 * s, 500 * ms, 499 * ms, true},
		{Timing{s, 10 * s, 6 * s}, 2 * s, 500 * ms, 500 * ms, false}, // 3 s = election/2
		{Timing{s, 6 * s, 3 * s}, 2 * s, 0, 0, false},                // the defaults: under 1.5 s
		{Timing{s, 6 * s, 5 * s}, 2 * s, 0, 0, true},                 // (6 - 1)/2 = 2.5 s
		{Timing{s, 5 * s, 4 * s}, 2 * s, 0, 0, false},                // (5 - 1)/2 = 2 s
		{Timing{500 * ms, 3 * s, 2 * s}, 999 * ms, 0, 0, true},       // faster heartbeats
	}
	for _, tc := range cases {
		if err := tc.tm.Validate(); err != nil {
			t.Fatalf("bad test timing %+v: %v", tc.tm, err)
		}
		err := tc.tm.CheckDelays(tc.send, tc.recv, tc.jitter)
		if (err == nil) != tc.ok {
			t.Errorf("%+v.CheckDelays(%v, %v, %v) = %v, want ok %v", tc.tm, tc.send, tc.recv, tc.jitter, err, tc.ok)
		}
	}
	if got := (Timing{s, 10 * s, 6 * s}).MaxDelay(); got != 3*s {
		t.Errorf("MaxDelay = %v, want 3s", got)
	}

	for _, bad := range []Timing{
		{0, 6 * s, 3 * s},  // no heartbeat
		{s, 1500 * ms, ms}, // failure < 2 × heartbeat
		{s, 6 * s, 6 * s},  // election not shorter than failure
		{s, 6 * s, 0},      // no election timeout
	} {
		if bad.Validate() == nil {
			t.Errorf("Validate(%+v) = nil, want an error", bad)
		}
	}
}

// A node with other timeouts uses them: the status shows them and a
// node rejects SetTiming with bad values.
func TestSetTiming(t *testing.T) {
	n, _ := newTestNode(t, "A")
	tm := Timing{time.Second, 10 * time.Second, 6 * time.Second}
	if err := n.SetTiming(tm); err != nil {
		t.Fatal(err)
	}
	if n.Timing() != tm || n.mem.failureTimeout != tm.FailureTimeout || n.elect.timeout != tm.ElectionTimeout ||
		n.mem.heartbeatInterval != tm.Heartbeat {
		t.Errorf("timing not applied: %+v", n.Timing())
	}
	if err := n.SetTiming(Timing{time.Second, time.Second, time.Second}); err == nil {
		t.Error("SetTiming with failure < 2 × heartbeat accepted")
	}
	if n.Timing() != tm {
		t.Error("a rejected SetTiming changed the timing")
	}
}

// One node whose messages are delayed by at least 1 s, with the real
// timing: no false failure, no election after the start, a snapshot
// catches boards in channels and termination is detected with 92.
func TestSlowNode(t *testing.T) {
	ms := time.Millisecond
	delays := []struct {
		name               string
		send, recv, jitter time.Duration
	}{
		{"send1000", 1000 * ms, 0, 0},
		{"send600recv400jitter200", 600 * ms, 400 * ms, 200 * ms},
	}
	for _, gr := range graphs[:2] { // ring5, mesh5
		for _, d := range delays {
			t.Run(gr.name+"/"+d.name, func(t *testing.T) {
				t.Parallel()
				if err := CheckDelays(d.send, d.recv, d.jitter); err != nil {
					t.Fatalf("bad test: %v", err)
				}
				runSlowNode(t, gr.g, "n0", d.send, d.recv, d.jitter)
			})
		}
	}
}

// runSlowNode runs g with the real timing, where node slow sends and
// receives through a DelayTransport with the given delays. The
// computation starts on the slow node (any node can start one; here it
// is the leader n0), so at first all boards come from it, delayed. The snapshots start on the
// fast node n2: a neighbor of n0 gets its first MARK from another
// neighbor and records the channel from n0 until n0's delayed MARK
// comes, catching the delayed TASKs. (Started on n0, its MARK would come
// after its TASKs and every channel from n0 would be empty.)
func runSlowNode(t *testing.T, g topology.Graph, slow string, send, recv, jitter time.Duration) {
	mem := transport.NewMemory(0)
	d := transport.NewDelay(mem, slog.New(slog.DiscardHandler))
	d.SetDelays(send, recv, jitter)
	t.Cleanup(func() { d.Close() }) // after the nodes stopped; closes mem too
	// 10 ms steps: the computation lasts several seconds, long enough
	// for the snapshots below.
	c := startClusterWith(t, g, mem, mem, productionTiming,
		map[string]transport.Transport{slow: d}, 10*time.Millisecond)

	waitForIn(t, "agreement on n0", 20*time.Second, func() bool { return c.agree("n0") }, c)
	// Delayed ELECTIONs of the start may still be on the way.
	time.Sleep(3 * (send + recv + jitter))
	settled := time.Now()

	if _, err := c.nodes[slow].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	// A snapshot catches boards in a channel only if a TASK of the slow
	// node is on the way when it runs. Waiting for luck made the test
	// flaky: with 10 ms steps the computation lasts a few seconds, so
	// only two or three snapshots fit in, and under -race sometimes none
	// caught one. So each snapshot starts right after the slow node has
	// sent a TASK with boards: that TASK is still delayed (at least
	// window more), while n2's MARK reaches the slow node's neighbors
	// within milliseconds; they record the channel from the slow node,
	// and its own MARK comes only after the TASK (FIFO).
	window := send / 3
	withChannels := 0
	for withChannels == 0 {
		deadline := time.Now().Add(20 * time.Second)
		for time.Since(c.tr.lastBoardsFrom(slow)) > window && len(c.events.find("TERMINATION_DETECTED")) == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("%s sent no TASK with boards for 20 s", slow)
			}
			time.Sleep(time.Millisecond)
		}
		id := startNext(t, c.nodes["n2"])
		results, err := collector.Collect(c.inbox, id, 20*time.Second)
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
	}
	if withChannels == 0 {
		t.Error("no snapshot caught boards in channels")
	}

	waitForIn(t, "termination on every node", 60*time.Second, func() bool {
		if len(c.events.find("TERMINATION_DETECTED")) == 0 {
			return false
		}
		for _, id := range c.alive() {
			st, err := c.nodes[id].Status()
			if err != nil || !st.Terminated || st.TotalSolutions != 92 {
				return false
			}
		}
		return true
	}, c)
	c.checkSolutions(t)

	for _, ev := range []string{"NODE_DOWN", "LEADER_DOWN"} {
		if list := c.events.find(ev); len(list) > 0 {
			t.Errorf("%d %s, no node failed: %v", len(list), ev, list)
		}
	}
	for _, e := range c.events.find("ELECTION_START") {
		if e.at.After(settled) {
			t.Errorf("election after the start: %s at %v", e.node, e.at.Sub(settled))
		}
	}
	if err := c.repaired(); err != nil {
		t.Errorf("graph or membership changed: %v", err)
	}
}

// The step interval only sets the speed of the computation: the timing,
// the delay limit and the failure detection do not depend on it. A
// cluster whose nodes step once an hour still detects a dead node within
// the failure timeout.
func TestStepIntervalIndependent(t *testing.T) {
	for _, step := range []time.Duration{50 * time.Millisecond, time.Hour} {
		n, _ := newTestNode(t, "A")
		n.SetStepInterval(step)
		if n.Timing() != DefaultTiming {
			t.Errorf("step %v changed the timing to %+v", step, n.Timing())
		}
		if got, want := n.Timing().MaxDelay(), DefaultTiming.MaxDelay(); got != want {
			t.Errorf("step %v: delay limit %v, want %v", step, got, want)
		}
	}

	mem := transport.NewMemory(0)
	c := startClusterWith(t, topology.Ring(nodeIDs(5)), mem, mem, testTiming, nil, time.Hour)
	c.waitRepaired(t, "start")
	start := time.Now()
	c.stop("n3")
	c.waitRepaired(t, "failure of n3 with 1 h steps")
	if took := time.Since(start); took > 20*testTimeout {
		t.Errorf("detection took %v, failure timeout %v", took, testTimeout)
	}
}
