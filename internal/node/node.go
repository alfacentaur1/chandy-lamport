// Package node implements one process of the distributed system:
// its event loop, the n-queens computation and the Chandy-Lamport
// snapshot.
package node

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"slices"
	"time"

	"chandy-lamport-global-snapshot/internal/logging"
	"chandy-lamport-global-snapshot/internal/transport"
)

// defaultStepInterval is how often the node does one step of local work.
const defaultStepInterval = 500 * time.Millisecond

// Node is one process of the distributed system.
//
// All fields are read and written only by the goroutine running Run
// (the event loop). Other goroutines, such as REST handlers, must not
// touch them directly; they submit work through Do instead.
type Node struct {
	ID        string
	Neighbors map[string]bool

	tr             transport.Transport
	log            *slog.Logger
	clock          logging.Clock
	cmds           chan func()   // work submitted by other goroutines
	stopped        chan struct{} // closed when Run returns
	app            AppState
	waitingForWork bool          // a WORK_REQUEST is out, no answer yet
	workRequestTo  string        // where the last WORK_REQUEST went, if node dead, abort and resend to another one
	stepInterval   time.Duration // how often step runs; tests make it shorter
	snap           snapshot      // running snapshot, zero value = none
	lastSnapID     int           // ID of the last finished or aborted snapshot, for old mark to not turn on new snapshot
	lastAbortedID  int           // ID of the last aborted snapshot, 0 if none, for get status
	mem            membership    // live nodes and the leader
	elect          election      // running bully election, zero value = none

	// Recovery after failures (rollback.go).
	epoch        int                      // raised by every rollback; older messages are dropped
	epochMembers []string                 // live nodes when the epoch started
	needRollback bool                     // a member died and no rollback has covered it yet
	deferred     []transport.Msg          // messages of a newer epoch, handled after its ROLLBACK
	computeN     int                      // board size of the computation, 0 if none was started
	partials     map[int]*partialSnapshot // leader and successor: results still coming in
	lastComplete completeSnapshot         // leader and successor: last snapshot with all results
	holders      []string                 // leader: nodes known to hold lastComplete (keepersync.go)

	// Join and leave (join.go, leave.go).
	joinVia    string     // set by SetJoin: join through this node at start, no election
	joining    *joinState // JOIN sent, no JOIN_ACK yet; nil otherwise
	leaving    bool       // POST /leave: work handed over, only forwards boards
	heir       string     // leaving: the node that gets our work
	leaveAt    time.Time  // leaving: when Run ends; zero until LEAVE_ACK
	leaveRetry time.Time  // leaving: when to send LEAVE (again)
	leaveSent  bool       // leaving: LEAVE was sent at least once
	exit       bool       // Run returns after the current event

	term termination // termination detection and work request backoff (termination.go)

	killed bool // POST /kill: no messages in or out, no ticks (kill.go)
}

// New creates a node with the given ID and neighbors. It does not
// start it; call Run for that.
func New(id string, neighbors []string, tr transport.Transport, log *slog.Logger) *Node {
	neighMap := make(map[string]bool, len(neighbors))
	for _, nb := range neighbors {
		neighMap[nb] = true
	}

	n := &Node{
		ID:        id,
		Neighbors: neighMap,
		tr:        tr,
		log:       log,
		cmds:      make(chan func()),
		stopped:   make(chan struct{}),

		stepInterval: defaultStepInterval,
		mem: membership{
			heartbeatInterval: defaultHeartbeatInterval,
			failureTimeout:    defaultFailureTimeout,
		},
		elect:    election{timeout: defaultElectionTimeout},
		partials: make(map[int]*partialSnapshot),
	}
	// Without a topology file the node knows only itself and its neighbors.
	g := map[string][]string{id: neighbors}
	for _, nb := range neighbors {
		g[nb] = []string{id}
	}
	n.SetGraph(g)
	return n
}

// Run is the event loop. It receives messages, does periodic work
// and executes commands submitted through Do, one at a time, until
// ctx is cancelled or the transport closes.
func (n *Node) Run(ctx context.Context) error {
	defer close(n.stopped)

	msgs, err := n.tr.Consume(n.ID) // rabbitmq sub
	if err != nil {
		return err
	}

	ticker := time.NewTicker(n.stepInterval)
	defer ticker.Stop()
	heartbeat := time.NewTicker(n.mem.heartbeatInterval)
	defer heartbeat.Stop()

	n.log.Info("START", "lc", n.clock.Tick(), "neighbors", n.neighborList())
	n.startMembership()
	if n.joinVia != "" {
		n.startJoin(n.joinVia) // the leader sends us the members, no election
	} else {
		n.startElection()
	}

	for { // same as while true
		select { // wait for event
		case m, ok := <-msgs: // msg arrived
			if !ok {
				n.log.Error("STOP transport closed", "lc", n.clock.Tick())
				return errors.New("transport closed")
			}
			n.handle(m)

		case <-ticker.C: // 500ms passed
			n.step()

		case <-heartbeat.C:
			n.heartbeatTick()

		case f := <-n.cmds: // do func
			f()

		case <-ctx.Done(): // ctrl c
			n.log.Info("STOP", "lc", n.clock.Tick())
			return nil
		}
		// After every event, so NODE_DOWN goes out before ROLLBACK and
		// KEEPER_SYNC.
		n.rollbackIfNeeded()
		n.syncKeepers()
		if n.exit {
			n.log.Info("LEFT", "lc", n.clock.Tick())
			return nil
		}
	}
}

// Do runs f inside the event loop and waits until it has finished.
// It is the only safe way for other goroutines (REST handlers) to
// read or change the node. It returns false if the node has stopped.
// Do must not be called from the event loop itself.
func (n *Node) Do(f func()) bool {
	done := make(chan struct{})
	wrapped := func() { // wrap
		f()
		close(done)
	}

	select { // give func to event loop chan
	case n.cmds <- wrapped:
	case <-n.stopped:
		return false
	}

	select {
	case <-done:
		return true
	case <-n.stopped:
		return false
	}
}

// send stamps m with the node ID, the logical time and, for messages
// that belong to an epoch, the current epoch, and sends it.
func (n *Node) send(to string, m transport.Msg) {
	if n.dropKilled(m, "out") {
		return
	}
	m.From = n.ID
	m.Clock = n.clock.Tick()
	switch m.Type {
	case transport.TypeTask, transport.TypeWorkRequest, transport.TypeMark, transport.TypeSnapshotResult:
		m.Epoch = n.epoch
	}

	if err := n.tr.Send(to, m); err != nil {
		n.log.Error("SEND failed", "lc", m.Clock, "to", to, "type", m.Type, "err", err)
		return
	}
	n.log.Debug("SEND", "lc", m.Clock, "to", to, "type", m.Type)
}

// handle processes one received message.
func (n *Node) handle(m transport.Msg) {
	if n.dropKilled(m, "in") {
		return // consumed, so nothing piles up in the queue
	}
	lc := n.clock.Update(m.Clock)
	n.log.Debug("RECV", "lc", lc, "from", m.From, "type", m.Type)
	n.dispatch(m)
}

// dispatch calls the handler for m. Computation and snapshot messages
// are handled only in their own epoch (epochCurrent).
func (n *Node) dispatch(m transport.Msg) {
	if n.joining != nil && m.Type != transport.TypeJoinRedirect && m.Type != transport.TypeJoinAck {
		n.holdWhileJoining(m)
		return
	}
	if n.leaving {
		n.dispatchLeaving(m)
		return
	}

	switch m.Type {
	case transport.TypeWorkRequest:
		if n.epochCurrent(m) {
			n.recordIfNeeded(m)
			n.onWorkRequest(m)
		}
	case transport.TypeTask:
		if n.epochCurrent(m) {
			n.recordIfNeeded(m)
			n.onTask(m)
		}
	case transport.TypeMark:
		if n.epochCurrent(m) {
			n.onMark(m)
		}
	case transport.TypeSnapshotResult:
		if n.epochCurrent(m) {
			n.onSnapshotResult(m)
		}
	case transport.TypeRollback:
		n.onRollback(m)
	case transport.TypeKeeperSync:
		n.onKeeperSync(m)
	case transport.TypeJoin:
		n.onJoin(m)
	case transport.TypeJoinRedirect:
		n.onJoinRedirect(m)
	case transport.TypeJoinAck:
		n.onJoinAck(m)
	case transport.TypeConnect:
		n.onConnect(m)
	case transport.TypeLeave:
		n.onLeave(m)
	case transport.TypeNodeLeft:
		n.onNodeLeft(m)
	case transport.TypeHeartbeat:
		n.onHeartbeat(m)
	case transport.TypeHeartbeatAck:
		n.onHeartbeatAck(m)
	case transport.TypeNodeDown:
		n.onNodeDown(m)
	case transport.TypeElection:
		n.onElection(m)
	case transport.TypeOK:
		n.onOK(m)
	case transport.TypeCoordinator:
		n.onCoordinator(m)
	default:
		n.log.Warn("unknown message type", "lc", n.clock.Now(), "from", m.From, "type", m.Type)
	}
}

// SetStepInterval sets how often the node does one step of work. It is
// only for tests (like SetHeartbeat); call it before Run.
func (n *Node) SetStepInterval(d time.Duration) {
	n.stepInterval = d
}

// Clock returns the node's Lamport time. Safe to call from any goroutine.
func (n *Node) Clock() int {
	return n.clock.Now()
}

// randomNeighbor returns a random neighbor, or false if there is none.
func (n *Node) randomNeighbor() (string, bool) {
	list := n.neighborList()
	if len(list) == 0 {
		return "", false
	}
	return list[rand.IntN(len(list))], true
}

// neighborList returns the IDs of the node's neighbors, sorted so
// that log output is deterministic.
func (n *Node) neighborList() []string {
	list := make([]string, 0, len(n.Neighbors))
	for id, ok := range n.Neighbors {
		if ok {
			list = append(list, id)
		}
	}
	slices.Sort(list)
	return list
}
