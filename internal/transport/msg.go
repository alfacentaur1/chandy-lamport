// Package transport defines the message format and the transport
// layer used by nodes to communicate.
package transport

import "fmt"

// MsgType identifies the kind of message.
type MsgType string

// Message types.
const (
	// Computation (n-queens).
	TypeComputeStart MsgType = "COMPUTE_START" // flooded along the edges: a new computation (Compute) started
	TypeTask         MsgType = "TASK"          // one or more boards handed to a neighbor
	TypeWorkRequest  MsgType = "WORK_REQUEST"  // "I have no work, send me some"

	// Snapshot (Chandy-Lamport).
	TypeMark           MsgType = "MARK"
	TypeSnapshotResult MsgType = "SNAPSHOT_RESULT" // node's part of a snapshot, sent to the collector

	// Membership: sent directly to node IDs, not along graph edges.
	TypeHeartbeat    MsgType = "HEARTBEAT"     // node -> leader, carries the node's neighbors and work counters
	TypeHeartbeatAck MsgType = "HEARTBEAT_ACK" // leader -> node, carries the live members, the graph and termination
	TypeNodeDown     MsgType = "NODE_DOWN"     // leader -> all, Node is the dead node
	TypeRepair       MsgType = "REPAIR"        // leader -> a node that lost neighbors Down: Neighbors is the hub to connect to (none for the hub)
	TypeFenced       MsgType = "FENCED"        // leader -> a node it declared dead that still talks: restart and join again

	// Bully election, also sent directly to node IDs. Nodes are ranked
	// by the succession order (Order), not by ID.
	TypeElection    MsgType = "ELECTION"    // to every node before us: "is anyone before me alive?"
	TypeOK          MsgType = "OK"          // answer to ELECTION: "yes, I take over"
	TypeCoordinator MsgType = "COORDINATOR" // to all members: "I am the leader"

	// Recovery after a failure: leader -> every live node.
	TypeRollback   MsgType = "ROLLBACK"    // go back to the last complete snapshot, start a new epoch
	TypeKeeperSync MsgType = "KEEPER_SYNC" // leader -> new keeper: the last complete snapshot

	// Join and leave, sent directly to node IDs.
	TypeJoin         MsgType = "JOIN"          // new node -> via or leader, Node is via
	TypeJoinRedirect MsgType = "JOIN_REDIRECT" // via -> new node, Node is the leader ("" = election, retry later); with Joining: via joins itself
	TypeJoinAck      MsgType = "JOIN_ACK"      // leader -> new node: members, order, graph, epoch, neighbors, N
	TypeConnect      MsgType = "CONNECT"       // leader -> new neighbor after a join, or repaired node -> hub: Node is the new neighbor
	TypeLeave        MsgType = "LEAVE"         // leaving node -> heir -> leader, Node is the leaving node
	TypeLeaveAck     MsgType = "LEAVE_ACK"     // leader -> leaving node
	TypeNodeLeft     MsgType = "NODE_LEFT"     // leader (or the leaving leader) -> all, Node left the system
)

// CollectorID is the ID of the process that gathers snapshot results.
const CollectorID = "collector"

// Msg is the body of every message sent through RabbitMQ - this struct defines it.
// It is encoded as JSON. Fields that a message type does not use
// are left empty and omitted from the JSON.
type Msg struct {
	From       string          `json:"from"`                 // sender ID (IP:port) - unique
	Type       MsgType         `json:"type"`                 // message type
	Clock      int             `json:"clock"`                // Lamport timestamp
	Inc        int64           `json:"inc,omitempty"`        // sender's incarnation (start time in ns, new after /revive or FENCED)
	Seq        uint64          `json:"seq,omitempty"`        // sender's message number in its incarnation, 1, 2, ...: duplicates are dropped
	Compute    Compute         `json:"compute,omitzero"`     // computation the message belongs to (TASK, WORK_REQUEST, MARK, SNAPSHOT_RESULT, COMPUTE_START, HEARTBEAT, HEARTBEAT_ACK, JOIN_ACK, ROLLBACK, KEEPER_SYNC)
	Epoch      int             `json:"epoch,omitempty"`      // TASK, WORK_REQUEST, MARK, SNAPSHOT_RESULT, ROLLBACK, JOIN_ACK: epoch of the sender; KEEPER_SYNC: of the snapshot
	SnapshotID int             `json:"snapshotId,omitempty"` // MARK, KEEPER_SYNC, and to discard stale messages; JOIN_ACK: the newest snapshot ID the leader knows
	Boards     [][]int         `json:"boards,omitempty"`     // TASK: boards handed over; ROLLBACK: boards of dead nodes
	Neighbors  []string        `json:"neighbors,omitempty"`  // HEARTBEAT: sender's neighbors; JOIN_ACK: new node's neighbors; REPAIR: the hub
	N          int             `json:"n,omitempty"`          // TASK, ROLLBACK: board size
	Snapshot   *SnapshotResult `json:"snapshot,omitempty"`   // SNAPSHOT_RESULT, ROLLBACK: the receiver's saved part
	Members    []string        `json:"members,omitempty"`    // HEARTBEAT_ACK, JOIN_ACK, SNAPSHOT_RESULT, ROLLBACK: live nodes; KEEPER_SYNC: the keepers
	Order      []string        `json:"order,omitempty"`      // HEARTBEAT_ACK, JOIN_ACK: succession order (who becomes leader after whom)
	Node       string          `json:"node,omitempty"`       // NODE_DOWN, NODE_LEFT, CONNECT, LEAVE: that node; JOIN: via; JOIN_REDIRECT: the leader (with Joining: the node the sender joins through)
	Down       []string        `json:"down,omitempty"`       // HEARTBEAT_ACK: nodes the leader declared dead; HEARTBEAT: sender's lost neighbors, not repaired yet; REPAIR: the dead nodes repaired
	DeadInc    int64           `json:"deadInc,omitempty"`    // NODE_DOWN: the incarnation of Node that died; its messages are dropped from now on
	Solutions  int             `json:"solutions,omitempty"`  // ROLLBACK: solutions of dead nodes; TASK: solutions of a leaving node; HEARTBEAT_ACK: total after termination
	Pending    int             `json:"pending,omitempty"`    // HEARTBEAT: boards waiting at the sender
	Processed  int             `json:"processed,omitempty"`  // HEARTBEAT: boards the sender has processed
	Terminated bool            `json:"terminated,omitempty"` // HEARTBEAT_ACK: the leader detected termination
	Joining    bool            `json:"joining,omitempty"`    // JOIN_REDIRECT: the sender is joining itself; Members: the nodes it may join through

	Parts map[string]SnapshotResult `json:"parts,omitempty"` // KEEPER_SYNC: every node's part of the snapshot
}

// Compute identifies one computation: the Lamport timestamp of its
// start (Clock, Node) and its board size N. Any node can start one; the
// timestamps order all computations totally and consistently with
// causality, so every node keeps the newest one it has heard of.
type Compute struct {
	Clock int    `json:"clock"` // Lamport time of the start on Node
	Node  string `json:"node"`  // node that started it
	N     int    `json:"n"`     // board size
}

// Compare orders computations by their Lamport timestamp (Clock, then
// Node): -1 if c is older than o, +1 if newer, 0 if the same. The zero
// Compute (no computation) is older than every other.
func (c Compute) Compare(o Compute) int {
	switch {
	case c.Clock != o.Clock:
		return cmpInt(c.Clock, o.Clock)
	case c.Node < o.Node:
		return -1
	case c.Node > o.Node:
		return 1
	}
	return 0
}

// IsZero reports whether c is no computation.
func (c Compute) IsZero() bool { return c == Compute{} }

// String returns c as "clock@node/n=N", e.g. "17@10.0.0.5:8081/n=8", or "none".
func (c Compute) String() string {
	if c.IsZero() {
		return "none"
	}
	return fmt.Sprintf("%d@%s/n=%d", c.Clock, c.Node, c.N)
}

func cmpInt(a, b int) int {
	if a < b {
		return -1
	}
	return 1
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
