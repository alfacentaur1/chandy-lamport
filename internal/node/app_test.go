package node

import (
	"log/slog"
	"reflect"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/transport"
)

// newTestNode returns a node on an in-memory network that is not
// running. Tests call its methods directly, which is safe because
// no event loop goroutine exists.
func newTestNode(t *testing.T, id string, neighbors ...string) (*Node, *transport.Memory) {
	t.Helper()
	tr := transport.NewMemory(0)
	t.Cleanup(func() { tr.Close() })
	return New(id, neighbors, tr, slog.New(slog.DiscardHandler)), tr
}

// receive waits for one message on in.
func receive(t *testing.T, in <-chan transport.Msg) transport.Msg {
	t.Helper()
	select {
	case m := <-in:
		return m
	case <-time.After(2 * time.Second):
		t.Fatal("timeout waiting for message")
		return transport.Msg{}
	}
}

func TestProcessTaskCreatesChildren(t *testing.T) {
	n, _ := newTestNode(t, "A")
	n.beginCompute(4)

	n.processTask() // processes the empty board

	want := [][]int{{0}, {1}, {2}, {3}}
	if !reflect.DeepEqual(n.app.Pending, want) {
		t.Errorf("Pending = %v, want %v", n.app.Pending, want)
	}
	if n.app.Processed != 1 || n.app.Created != 4 {
		t.Errorf("Processed = %d, Created = %d, want 1 and 4", n.app.Processed, n.app.Created)
	}
}

func TestProcessTaskTakesLastBoard(t *testing.T) {
	n, _ := newTestNode(t, "A")
	n.app = AppState{N: 4, Pending: [][]int{{0}, {1}}}

	n.processTask() // must take {1}, whose only child is {1, 3}

	want := [][]int{{0}, {1, 3}}
	if !reflect.DeepEqual(n.app.Pending, want) {
		t.Errorf("Pending = %v, want %v", n.app.Pending, want)
	}
}

func TestProcessTaskSolution(t *testing.T) {
	n, _ := newTestNode(t, "A")
	n.app = AppState{N: 4, Pending: [][]int{{1, 3, 0, 2}}}

	n.processTask()

	if n.app.Solutions != 1 {
		t.Errorf("Solutions = %d, want 1", n.app.Solutions)
	}
	if len(n.app.Pending) != 0 || n.app.Created != 0 {
		t.Errorf("a solution must not create children: Pending = %v, Created = %d",
			n.app.Pending, n.app.Created)
	}
}

// Processing everything on one node must give the known number of
// solutions, and every created board must be processed.
func TestProcessTaskWholeTree(t *testing.T) {
	n, _ := newTestNode(t, "A")
	n.beginCompute(8)

	for len(n.app.Pending) > 0 {
		n.processTask()
	}

	if n.app.Solutions != 92 {
		t.Errorf("Solutions = %d, want 92", n.app.Solutions)
	}
	if n.app.Processed != n.app.Created+1 {
		t.Errorf("Processed = %d, Created = %d, want Processed = Created+1",
			n.app.Processed, n.app.Created)
	}
}

func TestOnWorkRequestGivesHalfFromBeginning(t *testing.T) {
	n, tr := newTestNode(t, "A", "B")
	in, _ := tr.Consume("B")
	n.app = AppState{N: 8, Pending: [][]int{{0}, {1}, {2}, {3}, {4}}}

	n.onWorkRequest(transport.Msg{From: "B", Type: transport.TypeWorkRequest})

	m := receive(t, in)
	if m.Type != transport.TypeTask || m.N != 8 || m.From != "A" {
		t.Errorf("got %+v, want TASK from A with N=8", m)
	}
	if want := [][]int{{0}, {1}}; !reflect.DeepEqual(m.Boards, want) {
		t.Errorf("sent boards = %v, want %v", m.Boards, want)
	}
	if want := [][]int{{2}, {3}, {4}}; !reflect.DeepEqual(n.app.Pending, want) {
		t.Errorf("kept boards = %v, want %v", n.app.Pending, want)
	}
}

func TestOnWorkRequestNotEnoughWork(t *testing.T) {
	n, tr := newTestNode(t, "A", "B")
	in, _ := tr.Consume("B")
	n.app = AppState{N: 8, Pending: [][]int{{0}}}

	n.onWorkRequest(transport.Msg{From: "B", Type: transport.TypeWorkRequest})

	m := receive(t, in)
	if m.Type != transport.TypeTask || len(m.Boards) != 0 {
		t.Errorf("got %+v, want empty TASK", m)
	}
	if len(n.app.Pending) != 1 {
		t.Errorf("node must keep its only board, Pending = %v", n.app.Pending)
	}
}

func TestOnTask(t *testing.T) {
	n, _ := newTestNode(t, "B", "A")
	n.waitingForWork = true

	n.onTask(transport.Msg{From: "A", Type: transport.TypeTask, N: 8, Boards: [][]int{{0}, {1}}})

	if n.waitingForWork {
		t.Error("waitingForWork must be false after a TASK")
	}
	if n.app.N != 8 {
		t.Errorf("N = %d, want 8", n.app.N)
	}
	if want := [][]int{{0}, {1}}; !reflect.DeepEqual(n.app.Pending, want) {
		t.Errorf("Pending = %v, want %v", n.app.Pending, want)
	}
}

func TestOnTaskEmpty(t *testing.T) {
	n, _ := newTestNode(t, "B", "A")
	n.waitingForWork = true

	n.onTask(transport.Msg{From: "A", Type: transport.TypeTask})

	if n.waitingForWork {
		t.Error("waitingForWork must be false after an empty TASK")
	}
	if len(n.app.Pending) != 0 {
		t.Errorf("Pending = %v, want empty", n.app.Pending)
	}
}
