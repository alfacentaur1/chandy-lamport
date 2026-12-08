package node

import (
	"errors"
	"fmt"
)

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
	ErrNotLeader       = errors.New("not the leader")
	ErrNoLeader        = errors.New("no leader known, election running")
)

// NotLeaderError is returned by StartCompute on a node that is not the
// leader. Leader is the ID of the leader, where the request should go.
// errors.Is(err, ErrNotLeader) is true for it.
type NotLeaderError struct {
	Leader string
}

func (e *NotLeaderError) Error() string {
	return fmt.Sprintf("%v, start the computation on the leader %s", ErrNotLeader, e.Leader)
}

func (e *NotLeaderError) Unwrap() error { return ErrNotLeader }
