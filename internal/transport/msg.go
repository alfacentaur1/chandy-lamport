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
	TypeMark MsgType = "MARK"

	// Topology maintenance (added later).
	TypeHeartbeat  MsgType = "HEARTBEAT"
	TypeConnect    MsgType = "CONNECT"
	TypeConnectAck MsgType = "CONNECT_ACK"
	TypeLeave      MsgType = "LEAVE"
)

// Msg is the body of every message sent through RabbitMQ.
// It is encoded as JSON. Fields that a message type does not use
// are left empty and omitted from the JSON.
type Msg struct {
	From       string   `json:"from"`                 // sender ID (IP:port)
	Type       MsgType  `json:"type"`                 // message type
	Clock      int      `json:"clock"`                // Lamport timestamp
	SnapshotID int      `json:"snapshotId,omitempty"` // MARK, and to discard stale messages
	Boards     [][]int  `json:"boards,omitempty"`     // TASK: boards handed over
	Neighbors  []string `json:"neighbors,omitempty"`  // HEARTBEAT, CONNECT_ACK, LEAVE
	N          int      `json:"n,omitempty"`          // TASK: board size
}
