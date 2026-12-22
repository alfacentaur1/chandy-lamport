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
	lost      map[string]bool // former neighbors that died or left, until the leader's REPAIR (repair.go)

	tr             transport.Transport
	msgs           <-chan transport.Msg // from the transport; nil while killed, so nothing is taken from the queue
	log            *slog.Logger
	clock          logging.Clock
	cmds           chan func()   // work submitted by other goroutines
	stopped        chan struct{} // closed when Run returns
	app            AppState
	waitingForWork bool          // a WORK_REQUEST is out, no answer yet
	workRequestTo  string        // where the last WORK_REQUEST went, if node dead, abort and resend to another one
	stepInterval   time.Duration // how often step runs; tests make it shorter
	timing         Timing        // heartbeat, failure and election timing (timing.go); set before Run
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

	// Computation started on any node (compute.go).
	compute transport.Compute // newest computation this node knows, zero = none

	// Incarnations, duplicates and the connection (fence.go).
	inc        int64                // incarnation: creation time in ns, new after /revive and FENCED
	seq        uint64               // number of the last message sent in this incarnation
	lastFrom   map[string]msgOrder  // newest message seen per sender
	deadInc    map[string]int64     // per node, the newest incarnation known to be dead
	joinedInc  map[string]int64     // leader: per node, the incarnation it admitted by JOIN
	workInc    map[string]int64     // per node, the incarnation of its last message other than JOIN
	netUp      bool                 // the transport is connected
	netDownAt  time.Time            // when the connection was lost
	fencedSent map[string]time.Time // leader: when FENCED last went to a node
	nextProbe  time.Time            // lone leader: when to announce itself to the dead nodes again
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
		lost:      make(map[string]bool),
		tr:        tr,
		log:       log,
		cmds:      make(chan func()),
		stopped:   make(chan struct{}),

		stepInterval: defaultStepInterval,
		timing:       DefaultTiming,
		mem: membership{
			heartbeatInterval: DefaultTiming.Heartbeat,
			failureTimeout:    DefaultTiming.FailureTimeout,
		},
		elect:    election{timeout: DefaultTiming.ElectionTimeout},
		partials: make(map[int]*partialSnapshot),

		lastFrom:   make(map[string]msgOrder),
		deadInc:    make(map[string]int64),
		joinedInc:  make(map[string]int64),
		workInc:    make(map[string]int64),
		netUp:      true,
		fencedSent: make(map[string]time.Time),
	}
	n.newIncarnation()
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

	if n.joinVia != "" {
		// A node that joins at start may be a restart of a crashed one:
		// what waits in its queue was sent to the previous incarnation.
		n.purgeQueue()
	}
	msgs, err := n.tr.Consume(n.ID) // RabbitMQ sub
	if err != nil {
		return err
	}
	n.msgs = msgs

	ticker := time.NewTicker(n.stepInterval)
	defer ticker.Stop()
	heartbeat := time.NewTicker(n.mem.heartbeatInterval)
	defer heartbeat.Stop()

	// The timing must be the same on every node: it is in the log to compare.
	n.log.Info("START", "lc", n.clock.Tick(), "neighbors", n.neighborList(),
		"heartbeat", n.timing.Heartbeat, "failureTimeout", n.timing.FailureTimeout,
		"electionTimeout", n.timing.ElectionTimeout, "step", n.stepInterval)
	n.startMembership()
	if n.joinVia != "" {
		n.startJoin(n.joinVia) // the leader sends us the members, no election
	} else {
		n.startElection()
	}

	for { // same as while true
		select { // wait for event
		case m, ok := <-n.msgs: // msg arrived; never while killed (n.msgs is nil)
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
		n.repairIfNeeded()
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

// send stamps m with the node ID, the logical time, the incarnation
// and message number, for messages that belong to an epoch the current
// epoch, and for messages of a computation the computation (unless m
// already carries one, e.g. forwarded boards), and sends it.
func (n *Node) send(to string, m transport.Msg) {
	if n.dropKilled(m, "out") {
		return
	}
	m.From = n.ID
	m.Clock = n.clock.Tick()
	n.seq++
	m.Inc, m.Seq = n.inc, n.seq
	switch m.Type {
	case transport.TypeTask, transport.TypeWorkRequest, transport.TypeMark, transport.TypeSnapshotResult:
		m.Epoch = n.epoch
	}
	if carriesCompute(m.Type) && m.Compute.IsZero() {
		m.Compute = n.compute
	}

	if err := n.tr.Send(to, m); err != nil {
		level := slog.LevelError
		if errors.Is(err, transport.ErrDisconnected) {
			level = slog.LevelDebug // expected until the connection is back (TRANSPORT_DOWN)
		}
		n.log.Log(context.Background(), level, "SEND failed", "lc", m.Clock, "to", to, "type", m.Type, "seq", m.Seq, "err", err)
		return
	}
	n.log.Debug("SEND", "lc", m.Clock, "to", to, "type", m.Type, "inc", m.Inc, "seq", m.Seq)
}

// handle processes one received message: a duplicate or a message of
// an older incarnation of its sender is dropped, otherwise the Lamport
// clock takes the message's time into account and it is dispatched.
func (n *Node) handle(m transport.Msg) {
	if n.dropKilled(m, "in") {
		return // cannot happen: a killed node does not read its queue
	}
	if !n.firstDelivery(m) {
		return
	}
	lc := n.clock.Update(m.Clock)
	n.log.Debug("RECV", "lc", lc, "from", m.From, "type", m.Type, "inc", m.Inc, "seq", m.Seq)
	n.dispatch(m)
}

// dispatch calls the handler for m. Computation and snapshot messages
// are handled only in their own computation (computeCurrent) and epoch
// (epochCurrent). Messages from a node this node knows to be dead are
// dropped (the leader tells it with FENCED), except JOIN (it comes back)
// and FENCED (a lone leader that declared everyone dead must still hear
// that the others declared it dead, probeDead).
func (n *Node) dispatch(m transport.Msg) {
	if n.joining != nil && m.Type != transport.TypeJoinRedirect && m.Type != transport.TypeJoinAck {
		n.holdWhileJoining(m)
		return
	}
	if n.leaving {
		n.dispatchLeaving(m)
		return
	}
	if n.mem.down[m.From] && m.Type != transport.TypeJoin && m.Type != transport.TypeFenced {
		n.fromDeadNode(m)
		return
	}
	// Switch for incoming messages.
	switch m.Type {
	case transport.TypeComputeStart:
		n.onComputeStart(m)
	case transport.TypeWorkRequest:
		if n.computeCurrent(m) && n.epochCurrent(m) {
			n.recordIfNeeded(m)
			n.onWorkRequest(m)
		}
	case transport.TypeTask:
		if n.computeCurrent(m) && n.epochCurrent(m) {
			n.recordIfNeeded(m)
			n.onTask(m)
		}
	case transport.TypeMark:
		// Not filtered by computation: a snapshot covers whatever the
		// nodes hold, and its results carry the computation of the
		// saved state (the keepers drop results of other ones).
		if n.epochCurrent(m) {
			n.onMark(m)
		}
	case transport.TypeSnapshotResult:
		if n.computeCurrent(m) && n.epochCurrent(m) {
			n.onSnapshotResult(m)
		}
	case transport.TypeRollback:
		if !slices.Contains(m.Members, n.ID) {
			n.restart(m.From, "ROLLBACK without this node: declared dead")
			return
		}
		n.onRollback(m)
	case transport.TypeKeeperSync:
		if n.computeCurrent(m) {
			n.onKeeperSync(m)
		}
	case transport.TypeFenced:
		n.onFenced(m)
	case transport.TypeJoin:
		n.onJoin(m)
	case transport.TypeJoinRedirect:
		n.onJoinRedirect(m)
	case transport.TypeJoinAck:
		n.onJoinAck(m)
	case transport.TypeConnect:
		n.onConnect(m)
	case transport.TypeRepair:
		n.onRepair(m)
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

// StepInterval returns how often the node does one step of work.
func (n *Node) StepInterval() time.Duration {
	return n.stepInterval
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
