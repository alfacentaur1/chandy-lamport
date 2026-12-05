// Package transport defines the message format and the transport
// layer used by nodes to communicate.
package transport

// MsgType identifies the kind of message.
type MsgType string

// Message types.
const (
	// Computation (n-queens).
	TypeTask        MsgType = "TASK"         // one or more boards handed to a neighbor
	TypeWorkRequest MsgType = "WORK_REQUEST" // "I have no work, send me some"

	// Snapshot (Chandy-Lamport).
	TypeMark           MsgType = "MARK"
	TypeSnapshotResult MsgType = "SNAPSHOT_RESULT" // node's part of a snapshot, sent to the collector

	// Membership: sent directly to node IDs, not along graph edges.
	TypeHeartbeat    MsgType = "HEARTBEAT"     // node -> leader, carries the node's neighbors
	TypeHeartbeatAck MsgType = "HEARTBEAT_ACK" // leader -> node, carries the live members and the graph
	TypeNodeDown     MsgType = "NODE_DOWN"     // leader -> all, Node is the dead node

	// Bully election (smallest ID wins), also sent directly to node IDs.
	TypeElection    MsgType = "ELECTION"    // to every smaller ID: "is anyone smaller alive?"
	TypeOK          MsgType = "OK"          // answer to ELECTION: "yes, I take over"
	TypeCoordinator MsgType = "COORDINATOR" // to all members: "I am the leader"

	// Recovery after a failure: leader -> every live node.
	TypeRollback MsgType = "ROLLBACK" // go back to the last complete snapshot, start a new epoch

	// Topology maintenance (added later).
	TypeConnect    MsgType = "CONNECT"
	TypeConnectAck MsgType = "CONNECT_ACK"
	TypeLeave      MsgType = "LEAVE"
)

// CollectorID is the ID of the process that gathers snapshot results.
const CollectorID = "collector"

// Msg is the body of every message sent through RabbitMQ - this struct defines it.
// It is encoded as JSON. Fields that a message type does not use
// are left empty and omitted from the JSON.
type Msg struct {
	From       string              `json:"from"`                 // sender ID (IP:port) - unique
	Type       MsgType             `json:"type"`                 // message type
	Clock      int                 `json:"clock"`                // Lamport timestamp
	Epoch      int                 `json:"epoch,omitempty"`      // TASK, WORK_REQUEST, MARK, SNAPSHOT_RESULT, ROLLBACK: epoch of the sender
	SnapshotID int                 `json:"snapshotId,omitempty"` // MARK, and to discard stale messages
	Boards     [][]int             `json:"boards,omitempty"`     // TASK: boards handed over; ROLLBACK: boards of dead nodes
	Neighbors  []string            `json:"neighbors,omitempty"`  // HEARTBEAT, CONNECT_ACK, LEAVE
	N          int                 `json:"n,omitempty"`          // TASK, ROLLBACK: board size
	Snapshot   *SnapshotResult     `json:"snapshot,omitempty"`   // SNAPSHOT_RESULT, ROLLBACK: the receiver's saved part
	Members    []string            `json:"members,omitempty"`    // HEARTBEAT_ACK, SNAPSHOT_RESULT, ROLLBACK: live nodes
	Node       string              `json:"node,omitempty"`       // NODE_DOWN: the dead node
	Down       []string            `json:"down,omitempty"`       // HEARTBEAT_ACK: nodes the leader declared dead
	Graph      map[string][]string `json:"graph,omitempty"`      // HEARTBEAT_ACK: leader's copy of the graph
	Solutions  int                 `json:"solutions,omitempty"`  // ROLLBACK: solutions of dead nodes added to the receiver
}

// SnapshotResult is one node's part of a global snapshot: its saved
// state and the messages recorded on its incoming channels.
type SnapshotResult struct {
	Node      string           `json:"node"`
	N         int              `json:"n"`
	Pending   [][]int          `json:"pending"`
	Solutions int              `json:"solutions"`
	Created   int              `json:"created"`
	Processed int              `json:"processed"`
	Channels  map[string][]Msg `json:"channels"`
}
