package node

import "chandy-lamport-global-snapshot/internal/transport"

// Status is a read-only view of the node's state, returned by GET /status.
type Status struct {
	ID                  string              `json:"id"`
	Neighbors           []string            `json:"neighbors"`
	Clock               int                 `json:"clock"`
	N                   int                 `json:"n"`
	Pending             int                 `json:"pending"`
	Solutions           int                 `json:"solutions"`
	WaitingForWork      bool                `json:"waitingForWork"`
	SnapshotActive      bool                `json:"snapshotActive"`
	SnapshotID          int                 `json:"snapshotId"`     // running snapshot, 0 if none
	LastSnapshotID      int                 `json:"lastSnapshotId"` // last finished snapshot
	Leader              string              `json:"leader"`
	IsLeader            bool                `json:"isLeader"`
	Members             []string            `json:"members"`             // live nodes as this node knows them
	Electing            bool                `json:"electing"`            // ELECTION sent, waiting for OK
	WaitingCoordinator  bool                `json:"waitingCoordinator"`  // got OK, waiting for COORDINATOR
	HeartbeatInterval   string              `json:"heartbeatInterval"`   // for information, e.g. "1s"
	FailureTimeout      string              `json:"failureTimeout"`      // for information, e.g. "6s"
	ElectionTimeout     string              `json:"electionTimeout"`     // for information, e.g. "3s"
	Graph               map[string][]string `json:"graph"`               // leader: the whole graph; others: only their own entry
	LastSnapshotAborted int                 `json:"lastSnapshotAborted"` // ID, 0 if none

	Epoch                  int `json:"epoch"`                  // raised by every rollback
	LastCompleteSnapshotID int `json:"lastCompleteSnapshotId"` // leader and successor: last snapshot with all results, 0 if none

	Leaving bool     `json:"leaving"` // POST /leave received, the node ends soon
	Joining bool     `json:"joining"` // JOIN sent, no JOIN_ACK yet
	Order   []string `json:"order"`   // succession order: who becomes leader after whom

	Terminated     bool `json:"terminated"`     // the computation has ended (detected by the leader)
	TotalSolutions int  `json:"totalSolutions"` // all solutions of the ended computation, 0 before

	Killed bool `json:"killed"` // POST /kill: cut off from the other nodes until /revive

	Compute   transport.Compute `json:"compute"`   // newest computation the node knows; zero = none
	Connected bool              `json:"connected"` // the transport reaches the network (RabbitMQ)
}

// Status returns the node's current state. It reads the state inside
// the event loop through Do, so it is safe to call from other goroutines.
// It returns ErrStopped if the node has stopped.
func (n *Node) Status() (Status, error) {
	var st Status
	ok := n.Do(func() {
		st = Status{
			ID:             n.ID,
			Neighbors:      n.neighborList(),
			Clock:          n.clock.Now(),
			N:              n.app.N,
			Pending:        len(n.app.Pending),
			Solutions:      n.app.Solutions,
			WaitingForWork: n.waitingForWork,
			SnapshotActive: n.snapshotActive(),
			SnapshotID:     n.snap.id,
			LastSnapshotID: n.lastSnapID,
			Leader:         n.mem.leader,
			IsLeader:       n.isLeader(),
			Members:        n.memberList(),

			Electing:           n.elect.electing,
			WaitingCoordinator: n.elect.waitingCoordinator,
			HeartbeatInterval:  n.mem.heartbeatInterval.String(),
			FailureTimeout:     n.mem.failureTimeout.String(),
			ElectionTimeout:    n.elect.timeout.String(),

			Graph:               copyGraph(n.mem.graph),
			LastSnapshotAborted: n.lastAbortedID,

			Epoch:                  n.epoch,
			LastCompleteSnapshotID: n.lastComplete.id,

			Leaving: n.leaving,
			Joining: n.joining != nil,
			Order:   n.succession(),

			Terminated:     n.term.terminated,
			TotalSolutions: n.term.total,

			Killed: n.killed,

			Compute:   n.compute,
			Connected: n.netUp,
		}
	})
	if !ok {
		return Status{}, ErrStopped
	}
	return st, nil
}
