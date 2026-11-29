package node

import (
	"slices"

	"chandy-lamport-global-snapshot/internal/queens"
	"chandy-lamport-global-snapshot/internal/transport"
)

// AppState is the node's part of the distributed n-queens computation.
//
// Pending is used as a stack: the node works on the last board (depth
// first search, so the stack stays small) and gives away boards from
// the beginning, which are closest to the root and therefore carry the
// most work.
type AppState struct {
	N         int     // board size
	Pending   [][]int // boards waiting to be processed
	Solutions int     // complete solutions found by this node
	Created   int     // boards this node created (children pushed to Pending)
	Processed int     // boards this node took from Pending and processed
}

// startCompute starts a new computation of the n-queens problem for
// a board of size size. The node starts with a single empty board,
// the root of the search tree.
func (n *Node) startCompute(size int) {
	n.app = AppState{
		N:       size,
		Pending: [][]int{{}},
	}
	n.log.Info("COMPUTE_START", "lc", n.clock.Tick(), "n", size)
}

// StartCompute starts the computation from another goroutine (main,
// REST handler). It runs startCompute inside the event loop through Do
// and returns false if the node has already stopped.
func (n *Node) StartCompute(size int) bool {
	return n.Do(func() { n.startCompute(size) })
}

// step does one unit of local work. Called periodically by Run.
// If the node has work, it processes one board. Otherwise it asks
// a random neighbor for work, but only if it is not already waiting
// for an answer to an earlier request.
func (n *Node) step() {
	if len(n.app.Pending) > 0 {
		n.processTask()
		return
	}
	if n.waitingForWork {
		return
	}

	to, ok := n.randomNeighbor()
	if !ok {
		return
	}
	n.waitingForWork = true
	n.send(to, transport.Msg{Type: transport.TypeWorkRequest})
}

// processTask takes the last board from Pending and processes it:
// a complete board is a solution, otherwise its valid children are
// pushed back to Pending.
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

// onWorkRequest answers a WORK_REQUEST. If the node has at least two
// boards, it sends half of them, taken from the beginning of Pending,
// to the requester. Otherwise it sends an empty TASK, so the requester
// knows it can ask someone else.
func (n *Node) onWorkRequest(m transport.Msg) {
	if len(n.app.Pending) < 2 {
		n.send(m.From, transport.Msg{Type: transport.TypeTask})
		return
	}

	half := len(n.app.Pending) / 2
	given := slices.Clone(n.app.Pending[:half])
	n.app.Pending = n.app.Pending[half:]

	n.send(m.From, transport.Msg{Type: transport.TypeTask, N: n.app.N, Boards: given})
	// Now() is the timestamp send just put on the message.
	n.log.Info("TASK_SENT", "lc", n.clock.Now(), "to", m.From, "count", len(given))
}

// onTask handles a TASK, the answer to our WORK_REQUEST. The request
// is no longer pending. Received boards are added to Pending.
func (n *Node) onTask(m transport.Msg) {
	n.waitingForWork = false
	if len(m.Boards) == 0 {
		return
	}

	n.app.N = m.N
	n.app.Pending = append(n.app.Pending, m.Boards...)
	// handle already updated the clock for this message.
	n.log.Info("TASK_RECV", "lc", n.clock.Now(), "from", m.From, "count", len(m.Boards))
}
