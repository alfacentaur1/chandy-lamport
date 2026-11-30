package node

import "chandy-lamport-global-snapshot/internal/transport"

type Snapshot struct {
	snapID    int
	saved     *AppState
	recording map[string]bool
	chRec     map[string][]transport.Msg
}

func (snapshot *Snapshot) resetSnapshot() {
	snapshot.saved = nil
	snapshot.recording = nil
	snapshot.chRec = make(map[string][]transport.Msg)
}

func (snapshot *Snapshot) Snapshot() {}
