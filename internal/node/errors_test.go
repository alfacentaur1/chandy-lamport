package node

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"chandy-lamport-global-snapshot/internal/transport"
)

// startNode runs a node with the given neighbors on an in-memory network.
// The returned function stops it and waits until Run has returned.
func startNode(t *testing.T, neighbors ...string) (*Node, func()) {
	t.Helper()

	tr := transport.NewMemory(0)
	n := New("A", neighbors, tr, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		n.Run(ctx)
		close(done)
	}()

	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(func() {
		stop()
		tr.Close()
	})
	return n, stop
}

func TestStartComputeErrors(t *testing.T) {
	n, _ := startNode(t)

	if _, err := n.StartCompute(8); err != nil {
		t.Fatalf("first StartCompute: %v", err)
	}
	// One step every 500 ms, so the node still has work.
	if _, err := n.StartCompute(8); !errors.Is(err, ErrComputeRunning) {
		t.Errorf("second StartCompute: got %v, want ErrComputeRunning", err)
	}
}

func TestStartSnapshotRunning(t *testing.T) {
	n, _ := startNode(t, "B") // B is not running, so its MARK never comes

	if err := n.StartSnapshot(1); err != nil {
		t.Fatalf("StartSnapshot(1): %v", err)
	}
	if err := n.StartSnapshot(2); !errors.Is(err, ErrSnapshotRunning) {
		t.Errorf("StartSnapshot(2): got %v, want ErrSnapshotRunning", err)
	}
}

func TestStartSnapshotOld(t *testing.T) {
	n, _ := startNode(t) // no neighbors: a snapshot finishes at once

	if err := n.StartSnapshot(2); err != nil {
		t.Fatalf("StartSnapshot(2): %v", err)
	}
	for _, id := range []int{1, 2} {
		if err := n.StartSnapshot(id); !errors.Is(err, ErrSnapshotOld) {
			t.Errorf("StartSnapshot(%d): got %v, want ErrSnapshotOld", id, err)
		}
	}
}

func TestStoppedNode(t *testing.T) {
	n, stop := startNode(t)
	stop()

	if _, err := n.StartCompute(8); !errors.Is(err, ErrStopped) {
		t.Errorf("StartCompute: got %v, want ErrStopped", err)
	}
	if err := n.StartSnapshot(1); !errors.Is(err, ErrStopped) {
		t.Errorf("StartSnapshot: got %v, want ErrStopped", err)
	}
	if _, err := n.Status(); !errors.Is(err, ErrStopped) {
		t.Errorf("Status: got %v, want ErrStopped", err)
	}
}
