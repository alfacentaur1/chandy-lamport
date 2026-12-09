package node

import "errors"

// Errors returned by the node's public methods. Callers compare them
// with errors.Is.
var (
	ErrStopped         = errors.New("node stopped")
	ErrComputeRunning  = errors.New("computation already running")
	ErrSnapshotRunning = errors.New("snapshot already running")
	ErrSnapshotOld     = errors.New("snapshot id is not newer than the last one")
	ErrAlreadyMember   = errors.New("node is already part of a system")
	ErrJoinTimeout     = errors.New("join did not finish in time")
	ErrLeaving         = errors.New("node is leaving")
	ErrKilled          = errors.New("node is killed, call /revive first")
	ErrNotKilled       = errors.New("node is not killed")
	ErrNoVia           = errors.New("no node to join through, give via")
	ErrNoSnapshot      = errors.New("no complete snapshot of the current computation yet")
	ErrNotKeeper       = errors.New("this node does not keep snapshots")
	ErrJoining         = errors.New("node is joining, try again after it joined")
)
