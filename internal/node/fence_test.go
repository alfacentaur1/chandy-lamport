package node

import (
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/topology"
	"chandy-lamport-global-snapshot/internal/transport"
)

// A killed node does not take anything from its queue: messages for it
// wait there like for a dead machine. Revived, it drops them (they were
// meant for its previous incarnation) and joins again.
func TestKillLeavesQueue(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	c.kill(t, "n3")

	const count = 20
	for i := range count {
		// No incarnation: a node would handle them, the test sees if it did.
		c.mem.Send("n3", transport.Msg{From: "x", Type: transport.TypeNodeLeft, Node: "n9", Clock: i})
	}
	time.Sleep(10 * c.tm.heartbeat)
	// One message of each link may wait in its goroutine, not counted.
	if got := c.mem.Queued("n3"); got < count-1 {
		t.Fatalf("%d messages wait for the killed n3, want at least %d", got, count-1)
	}

	c.leader = "n0"
	c.waitRepaired(t, "failure of n3")
	c.revive(t, "n3", "")
	c.waitRepaired(t, "n3 joined again")
	if len(c.events.find("QUEUE_PURGED")) == 0 {
		t.Error("n3 did not purge its queue on revive")
	}
	if got := c.mem.Queued("n3"); got >= count {
		t.Errorf("%d messages still wait for n3 after the revive", got)
	}
}

// runCutOff computes N=8 on g, cuts victim off the network (like a
// pulled cable) after a complete snapshot, until the others have
// declared it dead and rolled back, then connects it again. The node
// still has its old state, which the rollback gave to the others: it
// must be fenced, restart and join again, and the result is still 92,
// so nothing was counted twice.
func runCutOff(t *testing.T, g topology.Graph, victim, newLeader string) {
	c := startCluster(t, g)
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{victim})
	id, _ := c.takeSnapshot(t)
	c.waitComplete(t, id)

	c.mem.Disconnect(victim)
	c.killed[victim] = true // not live for the checks while cut off
	c.leader = newLeader
	c.waitRepaired(t, "failure of "+victim)
	epoch := c.waitRollback(t, 0)

	c.mem.Reconnect(victim)
	delete(c.killed, victim)
	c.waitRepaired(t, victim+" fenced and joined again")
	fenced := false
	for _, e := range c.events.find("FENCED") {
		fenced = fenced || e.node == victim
	}
	if !fenced {
		t.Errorf("%s was not fenced", victim)
	}
	if up := c.events.find("TRANSPORT_UP"); len(up) == 0 || up[0].node != victim {
		t.Errorf("TRANSPORT_UP %v, want it on %s", up, victim)
	}
	c.checkEpoch(t, epoch) // the join after the fencing needs no rollback
	c.waitTerminated(t, 1)
	c.checkSolutions(t)
}

func TestCutOff(t *testing.T) {
	for _, gr := range graphs[:2] { // ring5, mesh5
		t.Run(gr.name+"/node", func(t *testing.T) {
			t.Parallel()
			runCutOff(t, gr.g, "n3", "n0")
		})
		// The cut-off leader announces itself again when it is back;
		// the new leader n1 fences it.
		t.Run(gr.name+"/leader", func(t *testing.T) {
			t.Parallel()
			runCutOff(t, gr.g, "n0", "n1")
		})
	}
}

// A short cut (well under the failure timeout) changes nothing: the
// messages waited in the queue, nobody is declared dead or fenced.
func TestShortCutOff(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	if _, err := c.nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	c.waitWork(t, []string{"n3"})
	c.mem.Disconnect("n3")
	time.Sleep(c.tm.timeout / 3)
	c.mem.Reconnect("n3")

	c.waitTerminated(t, 1)
	c.checkSolutions(t)
	for _, ev := range []string{"NODE_DOWN", "FENCED", "ROLLBACK_START"} {
		if list := c.events.find(ev); len(list) > 0 {
			t.Errorf("%s after a short cut: %v", ev, list)
		}
	}
}

// A message delivered twice (RabbitMQ does that when an acknowledgement
// is lost) is handled once; a message of an older incarnation of its
// sender is dropped.
func TestDuplicateDropped(t *testing.T) {
	n, _ := newTestNode(t, "A", "B")
	task := func(inc int64, seq uint64) transport.Msg {
		return transport.Msg{From: "B", Type: transport.TypeTask, Inc: inc, Seq: seq, N: 8, Boards: [][]int{{0}}}
	}
	n.handle(task(5, 1))
	n.handle(task(5, 1)) // duplicate
	n.handle(task(5, 2))
	n.handle(task(4, 9)) // older incarnation
	n.handle(task(6, 1)) // B restarted
	if got := len(n.app.Pending); got != 3 {
		t.Errorf("%d boards, want 3", got)
	}
}

// A leader that is cut off without noticing it (all its messages are
// lost, its transport stays connected: e.g. a starved process) declares
// every member dead and stays alone; the others elect a new leader and
// declare it dead. When the messages flow again, the lone leader must
// find the others: it announces itself to the nodes it declared dead,
// the new leader fences it, and it joins again.
func TestLoneLeaderRejoins(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(5)))
	c.waitRepaired(t, "start")
	c.stop("n0")
	c.leader = "n1"
	c.waitRepaired(t, "n1 leader after n0")

	c.tr.mu.Lock()
	c.tr.drop = func(to string, m transport.Msg) bool { return to == "n1" || m.From == "n1" }
	c.tr.mu.Unlock()
	waitFor(t, "n1 alone, the others with a new leader", func() bool {
		st, err := c.nodes["n1"].Status()
		if err != nil || len(st.Members) != 1 || !st.IsLeader {
			return false
		}
		st2, err := c.nodes["n2"].Status()
		return err == nil && st2.IsLeader && len(st2.Members) == 3
	}, c)
	c.tr.mu.Lock()
	c.tr.drop = nil
	c.tr.mu.Unlock()

	c.leader = "n2"
	c.waitRepaired(t, "n1 back in n2's system")
	fenced := false
	for _, e := range c.events.find("FENCED") {
		fenced = fenced || e.node == "n1"
	}
	if !fenced {
		t.Error("n1 was not fenced")
	}
}

// All nodes cut off from each other at once (e.g. the broker queues stall
// for longer than the failure timeout): every node ends up a lone leader
// that declared all others dead. When messages flow again they fence each
// other and join through each other; the first in the order must stop
// waiting and found the system again, so all three end up in one.
func TestTotalSplitHeals(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(3)))
	c.waitRepaired(t, "start")

	c.tr.mu.Lock()
	c.tr.drop = func(string, transport.Msg) bool { return true }
	c.tr.mu.Unlock()
	waitFor(t, "every node alone", func() bool {
		for _, id := range c.alive() {
			st, err := c.nodes[id].Status()
			if err != nil || len(st.Members) != 1 {
				return false
			}
		}
		return true
	}, c)
	c.tr.mu.Lock()
	c.tr.drop = nil
	c.tr.mu.Unlock()

	c.leader = "n0"
	deadline := time.Now().Add(10 * time.Second)
	for c.repaired() != nil {
		if time.Now().After(deadline) {
			t.Fatalf("not one system again: %v; state:\n%s", c.repaired(), c.describe())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The deadlock seen after a total split on three VMs: every node is
// fenced at once and joins through another node that is joining too
// (n0 through n1, n1 through n2, n2 through n0). A joining node answers
// JOIN with JOIN_REDIRECT "joining"; once all candidates answered so, the
// smallest ID among them stops joining and becomes the leader, and the
// others join it. The system is one again, led by n0.
func TestJoinDeadlockResolved(t *testing.T) {
	c := startCluster(t, topology.Ring(nodeIDs(3)))
	c.waitRepaired(t, "start")

	// All three restart while no message gets through, as when they were
	// fenced during one outage; none of them is a member of a system then.
	c.tr.mu.Lock()
	c.tr.drop = func(string, transport.Msg) bool { return true }
	c.tr.mu.Unlock()
	via := map[string]string{"n0": "n1", "n1": "n2", "n2": "n0"}
	for id, v := range via {
		c.nodes[id].Do(func() { c.nodes[id].restart(v, "test: all fenced") })
	}
	c.tr.mu.Lock()
	c.tr.drop = nil
	c.tr.mu.Unlock()

	c.leader = "n0"
	deadline := time.Now().Add(10 * time.Second)
	for c.repaired() != nil {
		if time.Now().After(deadline) {
			t.Fatalf("still deadlocked: %v; state:\n%s", c.repaired(), c.describe())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(c.events.find("JOIN_DEADLOCK_RESOLVED")) == 0 {
		t.Error("no JOIN_DEADLOCK_RESOLVED logged")
	}
}
