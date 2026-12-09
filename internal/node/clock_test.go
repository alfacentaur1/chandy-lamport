package node

import (
	"context"
	"log/slog"
	"sync"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// msgEvents records the SEND and RECV log lines (lc per message) of all
// nodes, like cmd/lclog -check reads them from the logs.
type msgEvents struct {
	mu   sync.Mutex
	sent map[msgKey]int // message -> sender's lc at SEND
	recv []recvEvent
}

type msgKey struct {
	from string
	inc  int64
	seq  uint64
}

type recvEvent struct {
	key msgKey
	lc  int
	at  string // receiver
}

type msgHandler struct {
	ev   *msgEvents
	node string
}

func (h msgHandler) Enabled(context.Context, slog.Level) bool { return true }
func (h msgHandler) WithAttrs([]slog.Attr) slog.Handler       { return h }
func (h msgHandler) WithGroup(string) slog.Handler            { return h }

func (h msgHandler) Handle(_ context.Context, r slog.Record) error {
	if r.Message != "SEND" && r.Message != "RECV" {
		return nil
	}
	var lc int
	var k msgKey
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "lc":
			lc = int(a.Value.Int64())
		case "from":
			k.from = a.Value.String()
		case "inc":
			k.inc = a.Value.Int64()
		case "seq":
			k.seq = a.Value.Uint64()
		}
		return true
	})
	h.ev.mu.Lock()
	defer h.ev.mu.Unlock()
	if r.Message == "SEND" {
		k.from = h.node
		h.ev.sent[k] = lc
	} else {
		h.ev.recv = append(h.ev.recv, recvEvent{k, lc, h.node})
	}
	return nil
}

// Lamport's clock condition on a whole run with a computation, snapshots
// and a failure: every message is received at a larger logical time
// than it was sent. That is what makes the order of the merged logs by
// lc (cmd/lclog) consistent with causality.
func TestLamportClockCondition(t *testing.T) {
	g := topology.Ring(nodeIDs(5))
	mem := transport.NewMemory(time.Millisecond)
	defer mem.Close()
	ev := &msgEvents{sent: make(map[msgKey]int)}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	nodes := make(map[string]*Node)
	stops := make(map[string]context.CancelFunc)
	for _, id := range topology.IDs(g) {
		n := New(id, g[id], mem, slog.New(msgHandler{ev, id}))
		n.SetGraph(g)
		n.SetHeartbeat(testHeartbeat, testTimeout, testElection)
		n.stepInterval = time.Millisecond
		nodes[id] = n
		nctx, stop := context.WithCancel(ctx)
		stops[id] = stop
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Run(nctx)
		}()
	}
	time.Sleep(10 * testHeartbeat)
	if _, err := nodes["n2"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		time.Sleep(20 * time.Millisecond)
		startNext(t, nodes["n1"])
	}
	stops["n4"]() // a failure: detection, repair, rollback
	time.Sleep(20 * testTimeout)

	ev.mu.Lock()
	defer ev.mu.Unlock()
	checked := 0
	for _, r := range ev.recv {
		sent, ok := ev.sent[r.key]
		if !ok {
			continue // e.g. from the test or the collector
		}
		checked++
		if r.lc <= sent {
			t.Errorf("message %v: sent at lc %d, received by %s at lc %d", r.key, sent, r.at, r.lc)
		}
	}
	if checked < 100 {
		t.Errorf("only %d messages checked", checked)
	}
}
