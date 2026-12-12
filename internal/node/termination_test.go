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

// event is one log line about termination, recorded by eventLog.
type event struct {
	node, msg string
	at        time.Time
	attrs     map[string]any
}

// eventLog records the termination log lines of all nodes of a cluster.
type eventLog struct {
	mu   sync.Mutex
	list []event
}

// watched are the log messages eventLog keeps.
var watched = map[string]bool{
	"TERMINATION_DETECTED":       true,
	"COMPUTATION_TERMINATED":     true,
	"COMPUTATION_RESUMED":        true,
	"SNAPSHOT_START":             true,
	"ROLLBACK_START":             true,
	"NODE_DOWN":                  true,
	"LEADER_DOWN":                true,
	"ELECTION_START":             true,
	"NODE_JOINED":                true,
	"JOIN_SENT":                  true,
	"KILLED":                     true,
	"REVIVED":                    true,
	"JOIN_DEADLOCK_RESOLVED":     true,
	"KEEPER_SYNC_SENT":           true,
	"KEEPER_SYNC_RECV":           true,
	"FENCED":                     true,
	"FENCED_SENT":                true,
	"COMPUTE_ADOPTED":            true,
	"COMPUTE_START":              true,
	"TRANSPORT_DOWN":             true,
	"TRANSPORT_UP":               true,
	"QUEUE_PURGED":               true,
	"DUPLICATE, message dropped": true,
	"LEADER_ANNOUNCED":           true,
	"LEADER_ELECTED":             true,
}

// logger returns a logger for node id that writes into l.
func (l *eventLog) logger(id string) *slog.Logger {
	return slog.New(eventHandler{log: l, node: id})
}

// find returns the events with message msg, in order.
func (l *eventLog) find(msg string) []event {
	l.mu.Lock()
	defer l.mu.Unlock()
	var list []event
	for _, e := range l.list {
		if e.msg == msg {
			list = append(list, e)
		}
	}
	return list
}

// autoSnapshots returns how many snapshots termination detection started.
func (l *eventLog) autoSnapshots() int {
	count := 0
	for _, e := range l.find("SNAPSHOT_START") {
		if e.attrs["auto"] == true {
			count++
		}
	}
	return count
}

// eventHandler is the slog.Handler behind eventLog.logger.
type eventHandler struct {
	log  *eventLog
	node string
}

func (h eventHandler) Enabled(_ context.Context, l slog.Level) bool { return l >= slog.LevelInfo }
func (h eventHandler) WithAttrs([]slog.Attr) slog.Handler           { return h }
func (h eventHandler) WithGroup(string) slog.Handler                { return h }

func (h eventHandler) Handle(_ context.Context, r slog.Record) error {
	if !watched[r.Message] {
		return nil
	}
	e := event{node: h.node, msg: r.Message, at: r.Time, attrs: make(map[string]any)}
	r.Attrs(func(a slog.Attr) bool {
		e.attrs[a.Key] = a.Value.Any()
		return true
	})
	h.log.mu.Lock()
	h.log.list = append(h.log.list, e)
	h.log.mu.Unlock()
	return nil
}

// requests returns when node id sent its WORK_REQUESTs.
func (c *cluster) requests(id string) []time.Time {
	c.tr.mu.Lock()
	defer c.tr.mu.Unlock()
	return append([]time.Time(nil), c.tr.requestTimes[id]...)
}

// waitTerminated waits until termination was detected at least
// detections times and every live node is terminated with 92 solutions.
func (c *cluster) waitTerminated(t *testing.T, detections int) {
	t.Helper()
	waitForIn(t, "termination on every node", 30*time.Second, func() bool {
		if len(c.events.find("TERMINATION_DETECTED")) < detections {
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
}

// checkSolutions checks that the live nodes hold 92 solutions together.
func (c *cluster) checkSolutions(t *testing.T) {
	t.Helper()
	sum := 0
	for _, id := range c.alive() {
		st, err := c.nodes[id].Status()
		if err != nil {
			t.Fatal(err)
		}
		sum += st.Solutions
	}
	if sum != 92 {
		t.Errorf("solutions on live nodes = %d, want 92", sum)
	}
}

// runTermination computes N=8 without manual snapshots and checks the
// detection. maxDelay is the longest delay of one message.
func runTermination(t *testing.T, c *cluster, maxDelay time.Duration) {
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitTerminated(t, 1)
	time.Sleep(10 * c.tm.heartbeat) // late WORK_REQUESTs would show up now

	det := c.events.find("TERMINATION_DETECTED")
	if len(det) != 1 || det[0].node != "n0" {
		t.Fatalf("TERMINATION_DETECTED %v, want once on the leader n0", det)
	}
	if got := det[0].attrs["solutions"]; got != int64(92) {
		t.Errorf("leader's total = %v, want 92", got)
	}
	if got := c.events.autoSnapshots(); got > 2 {
		t.Errorf("%d automatic snapshots, want at most 2", got)
	}
	c.checkSolutions(t)

	// The flag comes in the ACK of the next heartbeat: one interval, plus
	// the way there and back, plus a little scheduling time.
	limit := det[0].at.Add(c.tm.heartbeat + 2*maxDelay + 2*time.Millisecond)
	var latest time.Duration // last WORK_REQUEST, relative to the detection
	for _, id := range c.alive() {
		r := c.requests(id)
		if len(r) == 0 {
			continue
		}
		latest = max(latest, r[len(r)-1].Sub(det[0].at))
		if r[len(r)-1].After(limit) {
			t.Errorf("%s sent a WORK_REQUEST %v after the detection, limit %v",
				id, r[len(r)-1].Sub(det[0].at), limit.Sub(det[0].at))
		}
	}
	t.Logf("%d automatic snapshots, last WORK_REQUEST %v after the detection",
		c.events.autoSnapshots(), latest)
}

// Every node ends terminated with the total of 92 from the leader, with
// at most 2 automatic snapshots, and the WORK_REQUESTs stop.
func TestTermination(t *testing.T) {
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			runTermination(t, startCluster(t, gr.g), time.Millisecond)
		})
	}
}

// The same with delayed messages (DelayTransport).
func TestTerminationWithDelays(t *testing.T) {
	send, jitter := 2*time.Millisecond, 2*time.Millisecond
	for _, gr := range graphs {
		t.Run(gr.name, func(t *testing.T) {
			t.Parallel()
			runTermination(t, startClusterDelay(t, gr.g, send, jitter), send+jitter)
		})
	}
}

// A node dies during the computation: after the rollback the
// termination is still detected with 92 solutions.
func TestTerminationAfterRollback(t *testing.T) {
	c := startClusterDelay(t, topology.Ring(nodeIDs(5)), 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)
	c.stop("n3")
	c.waitRepaired(t, "repair after n3")
	c.waitRollback(t, 0)

	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}

// The leader dies right after it detected termination, before any node
// heard of it: its successor finds the termination in the last complete
// snapshot it keeps, and every node ends terminated with 92.
func TestTerminationLeaderDies(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	c.tr.mu.Lock()
	c.tr.drop = func(_ string, m transport.Msg) bool { // n0 cannot announce it
		return m.From == "n0" && m.Type == transport.TypeHeartbeatAck && m.Terminated
	}
	c.tr.mu.Unlock()

	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	waitForIn(t, "termination on n0", 30*time.Second, func() bool {
		st, err := c.nodes["n0"].Status()
		return err == nil && st.Terminated
	}, c)
	c.stop("n0")

	c.waitTerminated(t, 2)
	det := c.events.find("TERMINATION_DETECTED")
	if det[1].node != "n1" {
		t.Errorf("second detection on %s, want the successor n1", det[1].node)
	}
	if st, _ := c.nodes["n1"].Status(); !st.IsLeader {
		t.Errorf("n1 is not the leader: %s", c.describe())
	}
	c.checkSolutions(t)
}

// A node that joins after the termination stops asking for work once
// it got a HEARTBEAT_ACK.
func TestTerminationJoin(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitTerminated(t, 1)

	c.join("n5", "n2")
	c.waitTerminated(t, 1) // n5 too
	before := len(c.requests("n5"))
	time.Sleep(20 * c.tm.heartbeat)
	if after := len(c.requests("n5")); after != before {
		t.Errorf("n5 sent %d WORK_REQUESTs after its ACK", after-before)
	}
}

// A second computation after the termination, started on another node
// than the first one, terminates again with 92. Its Lamport timestamp is
// larger: n2 has seen the end of the first one.
func TestTerminationSecondCompute(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	first, err := c.nodes["n0"].StartCompute(8)
	if err != nil {
		t.Fatal(err)
	}
	c.waitTerminated(t, 1)

	second, err := c.nodes["n2"].StartCompute(8)
	if err != nil {
		t.Fatalf("StartCompute on n2 after the termination: %v", err)
	}
	if second.Compare(first) <= 0 {
		t.Errorf("second computation %v is not newer than the first %v", second, first)
	}
	c.waitTerminated(t, 2)
	c.checkSolutions(t)
	if len(c.events.find("COMPUTATION_RESUMED")) == 0 {
		t.Error("no COMPUTATION_RESUMED logged")
	}
}

// An idle node backs off: after each empty TASK the wait for its next
// WORK_REQUEST doubles from one step up to backoffMaxSteps steps. With
// no computation it asks nobody; after the termination it sends none.
func TestTerminationBackoff(t *testing.T) {
	c := startCluster(t, topology.Pair("n0", "n1"))
	n := c.nodes["n1"]
	step := n.stepInterval // set before Run, not changed later

	const count = 7
	var gaps []time.Duration
	n.Do(func() {
		n.resetBackoff()
		for range count - 1 {
			now := time.Now()
			n.backoffAfterEmpty()
			gaps = append(gaps, n.term.nextRequest.Sub(now))
		}
		n.resetBackoff()
	})
	for i, gap := range gaps {
		want := min(step<<i, backoffMaxSteps*step)
		if gap < want || gap > want+step {
			t.Errorf("wait %d = %v, want %v", i, gap, want)
		}
	}

	time.Sleep(20 * c.tm.heartbeat)
	if r := len(c.requests("n0")) + len(c.requests("n1")); r != 0 {
		t.Errorf("%d WORK_REQUESTs with no computation, want 0", r)
	}

	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitTerminated(t, 1)
	before := len(c.requests("n0")) + len(c.requests("n1"))
	time.Sleep(20 * c.tm.heartbeat)
	if after := len(c.requests("n0")) + len(c.requests("n1")); after != before {
		t.Errorf("%d WORK_REQUESTs after the termination, want 0", after-before)
	}
}

// startSecond runs a first computation to its end, then starts a second
// one from the leader n0 and waits until it has spread to n3. It returns the
// newest snapshot ID of the first computation.
func startSecond(t *testing.T) (*cluster, int) {
	t.Helper()
	c := startClusterDelay(t, topology.Ring(nodeIDs(5)), 2*time.Millisecond, 2*time.Millisecond)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitTerminated(t, 1)
	first := 0
	for _, id := range c.alive() {
		st, err := c.nodes[id].Status()
		if err != nil {
			t.Fatal(err)
		}
		first = max(first, st.LastCompleteSnapshotID)
	}
	if first == 0 {
		t.Fatal("no complete snapshot of the first computation")
	}

	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})
	return c, first
}

// rollbackSnapshot returns the snapshot ID of the only ROLLBACK_START.
func (c *cluster) rollbackSnapshot(t *testing.T) int {
	t.Helper()
	rb := c.events.find("ROLLBACK_START")
	if len(rb) != 1 {
		t.Fatalf("%d ROLLBACK_START, want 1", len(rb))
	}
	return int(rb[0].attrs["snapshot"].(int64))
}

// A node dies in a second computation before it has a complete
// snapshot: the rollback restarts the second computation (snapshot 0),
// never going back to the first one.
func TestSecondComputeFailureNoSnapshot(t *testing.T) {
	c, _ := startSecond(t)
	c.stop("n3")
	c.waitRepaired(t, "repair after n3")
	c.waitTerminated(t, 2)
	if got := c.rollbackSnapshot(t); got != 0 {
		t.Errorf("rollback to snapshot %d, want 0 (restart)", got)
	}
	c.checkEpoch(t, 1)
	c.checkSolutions(t)
}

// With a complete snapshot of the second computation, the rollback
// uses that one.
func TestSecondComputeFailureWithSnapshot(t *testing.T) {
	c, first := startSecond(t)
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)
	if id <= first {
		t.Fatalf("snapshot %d is not newer than the first computation's %d", id, first)
	}
	c.stop("n3")
	c.waitRepaired(t, "repair after n3")
	c.waitTerminated(t, 2)
	if got := c.rollbackSnapshot(t); got != id {
		t.Errorf("rollback to snapshot %d, want %d", got, id)
	}
	c.checkSolutions(t)
}

// The leader dies in a second computation: its successor must not roll
// back to a snapshot of the first computation.
func TestSecondComputeLeaderDies(t *testing.T) {
	c, first := startSecond(t)
	c.stop("n0")
	c.waitRepaired(t, "repair after n0")
	c.waitTerminated(t, 2)
	if got := c.rollbackSnapshot(t); got != 0 && got <= first {
		t.Errorf("rollback to snapshot %d of the first computation (last %d)", got, first)
	}
	c.checkSolutions(t)
}
