package node

import (
	"log/slog"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// queueTransport keeps every message until the test delivers it, so the
// order of events is exact. No event loop runs: tests call handle.
type queueTransport struct{ q map[string][]transport.Msg }

func (t *queueTransport) Send(to string, m transport.Msg) error {
	t.q[to] = append(t.q[to], m)
	return nil
}
func (t *queueTransport) Consume(string) (<-chan transport.Msg, error) { return nil, nil }
func (t *queueTransport) StopConsuming(string) error                   { return nil }
func (t *queueTransport) Purge(string) error                           { return nil }
func (t *queueTransport) Connected(string) bool                        { return true }
func (t *queueTransport) Close() error                                 { return nil }

// deliver hands the first waiting message from `from` to `to`.
func (t *queueTransport) deliver(t0 *testing.T, nodes map[string]*Node, from, to string) {
	t0.Helper()
	for i, m := range t.q[to] {
		if m.From == from {
			t.q[to] = append(t.q[to][:i:i], t.q[to][i+1:]...)
			nodes[to].handle(m)
			return
		}
	}
	t0.Fatalf("no message %s -> %s", from, to)
}

// drain delivers everything waiting for the nodes in ids, in order, until
// nothing is left for them or rounds run out.
func (t *queueTransport) drain(nodes map[string]*Node, rounds int, ids ...string) {
	for range rounds {
		for _, id := range ids {
			for len(t.q[id]) > 0 {
				m := t.q[id][0]
				t.q[id] = t.q[id][1:]
				nodes[id].handle(m)
			}
		}
	}
}

// triangle makes nodes a, b and c, all neighbors, with the given leader.
func triangle(tr *queueTransport, leader string) map[string]*Node {
	g := map[string][]string{"a": {"b", "c"}, "b": {"a", "c"}, "c": {"a", "b"}}
	nodes := map[string]*Node{}
	for id, nbs := range g {
		n := New(id, nbs, tr, slog.New(slog.DiscardHandler))
		n.SetGraph(g)
		n.startMembership()
		n.mem.leader = leader
		nodes[id] = n
	}
	return nodes
}

// A snapshot that a node starts just before it starts a computation: the
// others save their state before they learn of the computation. The
// snapshot predates the computation, so it must not end it (it used to
// report the computation ended with 0 solutions while the origin still
// held the first board).
func TestSnapshotAcrossComputeStart(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "a")
	a := nodes["a"]
	if err := a.startSnapshot(1, false); err != nil {
		t.Fatal(err)
	}
	if err := a.startCompute(8); err != nil {
		t.Fatal(err)
	}
	for _, x := range []string{"b", "c"} {
		tr.deliver(t, nodes, "a", x) // MARK
		tr.deliver(t, nodes, "a", x) // COMPUTE_START
	}
	tr.deliver(t, nodes, "b", "c")
	tr.deliver(t, nodes, "c", "b")
	tr.deliver(t, nodes, "b", "a")
	tr.deliver(t, nodes, "c", "a")
	tr.drain(nodes, 1, "a")
	if a.term.terminated {
		t.Errorf("computation reported ended (total %d) while the origin holds %d boards", a.term.total, len(a.app.Pending))
	}
}

// Two neighbors leave at once and each is the other's heir. Their boards
// must reach a node that stays, and both LEAVEs the leader (they used to
// bounce the boards between them for ever, and never got LEAVE_ACK).
func TestLeaveMutualHeirs(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "c")
	for _, n := range nodes {
		n.compute = transport.Compute{Clock: 1, Node: "c", N: 8}
		n.computeN = 8
		n.app = AppState{N: 8}
	}
	nodes["a"].app.Pending = [][]int{{0}, {1}}
	nodes["b"].app.Pending = [][]int{{2}}
	if err := nodes["a"].startLeave(); err != nil {
		t.Fatal(err)
	}
	if err := nodes["b"].startLeave(); err != nil {
		t.Fatal(err)
	}
	tr.drain(nodes, 5, "a", "b")
	if len(tr.q["a"])+len(tr.q["b"]) > 0 {
		t.Errorf("still bouncing: %d messages for a, %d for b", len(tr.q["a"]), len(tr.q["b"]))
	}
	boards, leaves := 0, map[string]bool{}
	for _, m := range tr.q["c"] {
		switch m.Type {
		case transport.TypeTask:
			boards += len(m.Boards)
		case transport.TypeLeave:
			leaves[m.Node] = true
		}
	}
	if boards != 3 {
		t.Errorf("boards sent to c: %d, want 3", boards)
	}
	if !leaves["a"] || !leaves["b"] {
		t.Errorf("LEAVEs reaching the leader c: %v, want a and b", leaves)
	}
}

// ringNode makes node id of a ring of ids, not running; tests call handle.
func ringNode(t *testing.T, id string, ids []string) *Node {
	g := topology.Ring(ids)
	n, _ := newTestNode(t, id, g[id]...)
	n.SetGraph(g)
	n.startMembership()
	return n
}

// The same incarnation sends JOIN twice (resent, or to two candidates that
// both pass it to the leader). The second is answered again; it is not a
// restart (that used to roll back and pick neighbors the node never learnt).
func TestJoinRepeatedSameIncarnation(t *testing.T) {
	n := ringNode(t, "A", []string{"A", "B", "C", "D"})
	n.mem.leader = "A"
	n.computeN = 8
	n.handle(transport.Msg{Type: transport.TypeJoin, From: "X", Node: "B", Inc: 100, Seq: 1})
	first := append([]string(nil), n.mem.graph["X"]...)
	n.handle(transport.Msg{Type: transport.TypeJoin, From: "X", Node: "C", Inc: 100, Seq: 2})
	if n.needRollback {
		t.Error("a repeated JOIN of the same incarnation caused NODE_DOWN and a rollback")
	}
	if got := n.mem.graph["X"]; len(got) != len(first) || got[0] != first[0] || got[1] != first[1] {
		t.Errorf("neighbors of X changed from %v to %v", first, got)
	}
}

// A node revived before its failure was noticed: B already heard from the
// new incarnation (200) when the leader's NODE_DOWN about the old one
// (100) arrives. B must still take messages of 200 (it used to mark the
// live incarnation dead and drop them for good).
func TestNodeDownAfterNewIncarnation(t *testing.T) {
	n := ringNode(t, "B", []string{"A", "B", "C", "D"})
	n.mem.leader = "A"
	n.handle(transport.Msg{Type: transport.TypeHeartbeatAck, From: "A", Inc: 1, Seq: 1, Members: []string{"A", "B", "C", "D"}, Graph: n.mem.graph})
	n.handle(transport.Msg{Type: transport.TypeOK, From: "C", Inc: 100, Seq: 5})
	n.handle(transport.Msg{Type: transport.TypeJoin, From: "C", Node: "B", Inc: 200, Seq: 1})
	n.handle(transport.Msg{Type: transport.TypeNodeDown, From: "A", Inc: 1, Seq: 2, Node: "C", DeadInc: 100})
	n.handle(transport.Msg{Type: transport.TypeConnect, From: "A", Inc: 1, Seq: 3, Node: "C"})
	if !n.firstDelivery(transport.Msg{Type: transport.TypeWorkRequest, From: "C", Inc: 200, Seq: 2}) {
		t.Errorf("message of the live incarnation 200 dropped (dead incarnation noted: %d)", n.deadInc["C"])
	}
}

// countType counts the messages of type typ in q.
func countType(q []transport.Msg, _ string, typ transport.MsgType) int {
	k := 0
	for _, m := range q {
		if m.Type == typ {
			k++
		}
	}
	return k
}

// Leader a is killed and revived through b before b notices a's failure.
// b redirects the JOIN (leader still a), then times out the leader:
// onLeaderDown marks the last incarnation heard (the NEW one) dead, and
// every later JOIN of the revived a is dropped.
func TestLeaderRevivedBeforeLeaderDown(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "a")
	old := nodes["a"]
	old.send("b", transport.Msg{Type: transport.TypeCoordinator})
	tr.deliver(t, nodes, "a", "b")
	time.Sleep(time.Millisecond)
	// revive: a new incarnation of a
	old.killed = true
	a2 := New("a", []string{"b", "c"}, tr, slog.New(slog.DiscardHandler))
	a2.startMembership()
	a2.clearState()
	nodes["a"] = a2
	if _, err := a2.startJoin("b"); err != nil {
		t.Fatal(err)
	}
	tr.deliver(t, nodes, "a", "b") // JOIN -> b redirects to a
	tr.q["a"] = nil
	nodes["b"].onLeaderDown() // b's lastAck runs out
	t.Logf("b leader=%q deadInc[a]=%d a2.inc=%d", nodes["b"].mem.leader, nodes["b"].deadInc["a"], a2.inc)
	a2.sendJoin("b")
	tr.q["a"] = nil
	tr.deliver(t, nodes, "a", "b")
	if countType(tr.q["a"], "a", transport.TypeJoinAck) == 0 {
		t.Errorf("revived a got no JOIN_ACK from new leader b; queue for a: %v", len(tr.q["a"]))
	}
}

// The leader a is killed; before its failure is noticed, c leaves with
// heir a (its smallest neighbor). b notices the leader down (no NODE_DOWN
// is broadcast on that path), becomes leader and rolls back; c gets its
// part back and must hand it to a live member, not to the dead heir a
// (then removed as left, nothing would recover those boards).
func TestLeaveHeirIsDeadLeader(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "a")
	c0 := transport.Compute{Clock: 1, Node: "a", N: 6}
	parts := map[string]transport.SnapshotResult{
		"a": {Node: "a", N: 6, Pending: [][]int{{0}}},
		"b": {Node: "b", N: 6, Pending: [][]int{{1}}},
		"c": {Node: "c", N: 6, Pending: [][]int{{2}, {3}}},
	}
	for _, n := range nodes {
		n.compute, n.computeN = c0, 6
		n.app = AppState{N: 6}
		n.lastComplete = completeSnapshot{id: 1, parts: parts}
	}
	nodes["c"].app.Pending = [][]int{{2}, {3}}
	nodes["a"].killed = true // POST /kill
	if err := nodes["c"].startLeave(); err != nil {
		t.Fatal(err)
	}
	t.Logf("c heir=%s", nodes["c"].heir)
	nodes["b"].onLeaderDown()
	nodes["b"].rollbackIfNeeded()
	tr.drain(nodes, 3, "c")
	nodes["c"].sendLeave() // resend after failureTimeout, now to b
	tr.drain(nodes, 3, "b", "c")
	// The boards c handed to a before the rollback are restored by it from the
	// snapshot; those after it must go to a live node. All 4 are at b now.
	if got := len(nodes["b"].app.Pending); got != 4 {
		t.Errorf("b holds %d boards after the rollback and c's leave, want all 4", got)
	}
}

// c is killed, then the leader a dies; /revive of c without via joins
// through the last leader it knew (a) and never tries anyone else.
func TestReviveViaDeadLeader(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "a")
	c := nodes["c"]
	if err := c.kill(); err != nil {
		t.Fatal(err)
	}
	nodes["a"].killed = true
	via, err := c.revive("")
	if err != nil {
		t.Fatal(err)
	}
	for range 5 {
		c.joinTick(time.Now().Add(time.Hour))
	}
	t.Logf("via=%s joins to a=%d to b=%d", via, countType(tr.q["a"], "a", transport.TypeJoin), countType(tr.q["b"], "b", transport.TypeJoin))
	if countType(tr.q["b"], "b", transport.TypeJoin) == 0 {
		t.Errorf("revived c only ever sends JOIN to the dead leader %s", via)
	}
}

// The leader tells every member at once that the computation has ended,
// not only with their next HEARTBEAT_ACK (until then idle nodes kept
// asking for work).
func TestTerminationPushedToMembers(t *testing.T) {
	tr := &queueTransport{q: map[string][]transport.Msg{}}
	nodes := triangle(tr, "a")
	a := nodes["a"]
	a.mem.leader = "a"
	c := transport.Compute{Clock: 1, Node: "a", N: 6}
	a.compute, a.computeN = c, 6
	a.lastComplete = completeSnapshot{id: 3, parts: map[string]transport.SnapshotResult{
		"a": {Node: "a", N: 6, Solutions: 2}, "b": {Node: "b", N: 6, Solutions: 1}, "c": {Node: "c", N: 6, Solutions: 1},
	}}
	a.checkTermination()
	if !a.term.terminated || a.term.total != 4 {
		t.Fatalf("leader: terminated %v total %d, want true 4", a.term.terminated, a.term.total)
	}
	for _, id := range []string{"b", "c"} {
		ok := false
		for _, m := range tr.q[id] {
			ok = ok || m.Type == transport.TypeHeartbeatAck && m.Terminated && m.Solutions == 4
		}
		if !ok {
			t.Errorf("%s got no HEARTBEAT_ACK with the end of the computation", id)
		}
	}
}
