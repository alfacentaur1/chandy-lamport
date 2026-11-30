package node

import "errors"

// Errors returned by the node's public methods. Callers compare them
// with errors.Is.
var (
	ErrStopped         = errors.New("node stopped")
	ErrComputeRunning  = errors.New("computation already running")
	ErrSnapshotRunning = errors.New("snapshot already running")
	ErrSnapshotOld     = errors.New("snapshot id is not newer than the last one")
)
