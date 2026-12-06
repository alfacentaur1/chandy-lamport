package node

import (
	"maps"
	"slices"

	"chandy-lamport-global-snapshot/internal/transport"
)

// Keeper replication.
//
// The keepers (leader and successor) both hold the last complete
// snapshot, so it survives the crash of one of them. When the pair
// changes (failure, leave, join, new leader), a node in the new pair may
// not have it. The leader then sends it a copy (KEEPER_SYNC), so even
// two failures in a row without a new snapshot still roll back to it
// instead of restarting the computation.

// syncKeepers runs on the leader after every event and after it was
// elected: every keeper that does not hold lastComplete gets a copy.
func (n *Node) syncKeepers() {
	if !n.isLeader() || n.killed || n.lastComplete.parts == nil {
		return
	}
	pair := n.keepers()
	for _, k := range pair {
		if k == n.ID || slices.Contains(n.holders, k) {
			continue
		}
		n.send(k, transport.Msg{
			Type:       transport.TypeKeeperSync,
			SnapshotID: n.lastComplete.id,
			Epoch:      n.lastComplete.epoch,
			Members:    pair,
			Parts:      maps.Clone(n.lastComplete.parts),
		})
		n.holders = append(n.holders, k)
		n.log.Info("KEEPER_SYNC_SENT", "lc", n.clock.Now(), "to", k, "snapshot", n.lastComplete.id,
			"epoch", n.lastComplete.epoch)
	}
}

// onKeeperSync stores the leader's copy of the last complete snapshot if
// it is newer than ours and we are a keeper now: in our own view, or in
// the leader's (Members), which may already know that a keeper died.
func (n *Node) onKeeperSync(m transport.Msg) {
	keeper := slices.Contains(n.keepers(), n.ID) || slices.Contains(m.Members, n.ID)
	if m.SnapshotID <= n.lastComplete.id || !keeper || len(m.Parts) == 0 {
		n.log.Info("KEEPER_SYNC ignored", "lc", n.clock.Now(), "from", m.From, "snapshot", m.SnapshotID,
			"own", n.lastComplete.id, "keeper", keeper)
		return
	}
	n.lastComplete = completeSnapshot{id: m.SnapshotID, epoch: m.Epoch, parts: m.Parts}
	n.holders = slices.Clone(m.Members)
	for id := range n.partials {
		if id <= m.SnapshotID {
			delete(n.partials, id)
		}
	}
	n.log.Info("KEEPER_SYNC_RECV", "lc", n.clock.Now(), "from", m.From, "snapshot", m.SnapshotID,
		"epoch", m.Epoch, "nodes", len(m.Parts))
}
