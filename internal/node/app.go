package node

import (
	"slices"

	"chandy-lamport-global-snapshot/internal/queens"
	"chandy-lamport-global-snapshot/internal/transport"
)

// AppState is the node's part of the n-queens computation.
// Pending is a stack: work is taken from the end, given away from the start.
// Σ Created + 1 = Σ Processed + Σ |Pending| + on the way
type AppState struct {
	N         int     // chess board size
	Pending   [][]int // queue of chessboards to process
	Solutions int     // how many solutions has node found
	Created   int     // how many chessboards has node created
	Processed int     // chessboards processed
}

// startCompute starts a new computation with a single empty board.
// Only the leader starts one: other nodes return *NotLeaderError (or
// ErrNoLeader during an election or a join), so the check below sees
// every computation. It returns ErrComputeRunning while the leader still
// has work or knows of a computation that has not terminated. The other
// nodes take N from the next HEARTBEAT_ACK and get boards by WORK_REQUEST.
func (n *Node) startCompute(size int) error {
	if n.killed {
		return ErrKilled
	}
	if n.joining != nil || n.mem.leader == "" {
		return ErrNoLeader
	}
	if !n.isLeader() {
		return &NotLeaderError{Leader: n.mem.leader}
	}
	if len(n.app.Pending) > 0 || (n.computeN > 0 && !n.term.terminated) {
		n.log.Warn("COMPUTE_START refused, computation in progress", "lc", n.clock.Now(),
			"pending", len(n.app.Pending), "computeN", n.computeN)
		return ErrComputeRunning
	}
	n.beginCompute(size)
	return nil
}

// beginCompute starts a computation without the checks of startCompute;
// the rollback uses it to restart one.
func (n *Node) beginCompute(size int) {
	n.app = AppState{
		N:       size,        // sets board size to size
		Pending: [][]int{{}}, // empty board start
	}
	n.computeN = size
	n.log.Info("COMPUTE_START", "lc", n.clock.Tick(), "n", size)
	n.forgetSnapshots() // keeper: never roll back into an older computation
	if n.term.terminated {
		n.resume("node", n.ID)
	}
}

// StartCompute runs startCompute in the event loop. Safe to call from other goroutines.
// It returns ErrStopped if the node has stopped.
func (n *Node) StartCompute(size int) error {
	var err error
	if !n.Do(func() { err = n.startCompute(size) }) {
		return ErrStopped
	}
	return err
}

// step processes one board, or asks a neighbor for work if there is none.
func (n *Node) step() {
	if n.killed || n.leaving {
		return // cut off, or takes no new work
	}
	if len(n.app.Pending) > 0 {
		n.processTask()
		return
	}
	if n.waitingForWork || !n.canRequestWork() {
		return // terminated, or waiting after empty TASKs
	}

	to, ok := n.randomNeighbor() // if node has neighbor
	if !ok {
		return
	}
	n.waitingForWork = true
	n.workRequestTo = to
	n.send(to, transport.Msg{Type: transport.TypeWorkRequest})
}

// processTask takes the last board and either counts it as a solution
// or pushes its children back to Pending.
func (n *Node) processTask() {
	last := len(n.app.Pending) - 1
	board := n.app.Pending[last]
	n.app.Pending = n.app.Pending[:last]
	n.app.Processed++

	if len(board) == n.app.N {
		n.app.Solutions++
		n.log.Info("SOLUTION", "lc", n.clock.Tick(), "board", board, "total", n.app.Solutions)
		return
	}

	kids := queens.Children(board, n.app.N)
	n.app.Created += len(kids)
	n.app.Pending = append(n.app.Pending, kids...)
}

// onWorkRequest sends half of Pending to the requester, or an empty TASK
// if there is not enough work.
func (n *Node) onWorkRequest(m transport.Msg) {
	if n.mem.down[m.From] {
		// Late request from a dead node: boards sent to it would be lost.
		n.log.Warn("WORK_REQUEST ignored, sender is down", "lc", n.clock.Now(), "from", m.From)
		return
	}
	if n.leaving || len(n.app.Pending) < 2 { // node has less than 2 items in todos queue, send empty message
		n.send(m.From, transport.Msg{Type: transport.TypeTask, N: n.app.N})
		return
	}

	half := len(n.app.Pending) / 2
	given := slices.Clone(n.app.Pending[:half])
	n.app.Pending = n.app.Pending[half:]

	n.send(m.From, transport.Msg{Type: transport.TypeTask, N: n.app.N, Boards: given})
	n.log.Info("TASK_SENT", "lc", n.clock.Now(), "to", m.From, "count", len(given))
}

// onTask adds received boards (and solutions of a leaving node) to the
// state and ends waiting for work. A leaving node forwards them instead.
func (n *Node) onTask(m transport.Msg) {
	n.waitingForWork = false
	n.workRequestTo = ""
	if m.N > 0 {
		n.computeN = m.N // remembered for a restart after a failure
	}
	if n.leaving {
		n.forwardTask(m)
		return
	}
	if len(m.Boards) > 0 && n.term.terminated {
		n.resume("from", m.From) // boards of a new computation
	}
	n.app.Solutions += m.Solutions
	if len(m.Boards) == 0 {
		n.backoffAfterEmpty()
		return
	}
	n.resetBackoff()

	n.app.N = m.N
	n.app.Pending = append(n.app.Pending, m.Boards...)
	n.log.Info("TASK_RECV", "lc", n.clock.Now(), "from", m.From, "count", len(m.Boards), "solutions", m.Solutions)
}
