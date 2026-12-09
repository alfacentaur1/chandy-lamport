package transport

import (
	"testing"
	"time"
)

// Messages from one sender must arrive in the order they were sent,
// even with random delays.
func TestMemoryFIFO(t *testing.T) {
	tr := NewMemory(time.Millisecond)
	defer tr.Close()

	in, err := tr.Consume("B")
	if err != nil {
		t.Fatal(err)
	}

	const count = 200
	for i := range count {
		if err := tr.Send("B", Msg{From: "A", Clock: i}); err != nil {
			t.Fatal(err)
		}
	}

	for want := range count {
		select {
		case m := <-in:
			if m.Clock != want {
				t.Fatalf("got message %d, want %d", m.Clock, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timeout waiting for message %d", want)
		}
	}
}

func TestMemoryClose(t *testing.T) {
	tr := NewMemory(0)
	in, err := tr.Consume("A")
	if err != nil {
		t.Fatal(err)
	}

	if err := tr.Close(); err != nil {
		t.Fatal(err)
	}
	if _, ok := <-in; ok {
		t.Error("inbox should be closed after Close")
	}
	if err := tr.Send("A", Msg{From: "B"}); err != ErrClosed {
		t.Errorf("Send after Close: got %v, want ErrClosed", err)
	}
}

// expectNone checks that nothing arrives on in for a while.
func expectNone(t *testing.T, in <-chan Msg) {
	t.Helper()
	select {
	case m := <-in:
		t.Fatalf("unexpected message %+v", m)
	case <-time.After(50 * time.Millisecond):
	}
}

// Purge drops the queued messages, also one a link goroutine already
// holds because nobody reads the channel; later messages arrive.
func TestMemoryPurge(t *testing.T) {
	tr := NewMemory(0)
	defer tr.Close()
	in, _ := tr.Consume("B")

	for i := range 5 {
		tr.Send("B", Msg{From: "A", Clock: i})
	}
	time.Sleep(20 * time.Millisecond) // the link goroutine waits with message 0
	if got := tr.Queued("B"); got != 4 {
		t.Fatalf("Queued = %d, want 4 (one is on the way)", got)
	}
	if err := tr.Purge("B"); err != nil {
		t.Fatal(err)
	}
	expectNone(t, in)
	tr.Send("B", Msg{From: "A", Clock: 10})
	if m := <-in; m.Clock != 10 {
		t.Errorf("got message %d, want 10", m.Clock)
	}
}

// Messages to and from a node cut off by Disconnect wait until
// Reconnect, in order.
func TestMemoryDisconnect(t *testing.T) {
	tr := NewMemory(0)
	defer tr.Close()
	in, _ := tr.Consume("B")

	tr.Disconnect("B")
	if tr.Connected("B") || !tr.Connected("A") {
		t.Fatal("Connected wrong after Disconnect(B)")
	}
	inA, _ := tr.Consume("A")
	if err := tr.Send("A", Msg{From: "B", Clock: 7}); err != nil {
		t.Errorf("Send from a cut-off node: %v, want it queued", err)
	}
	for i := range 3 {
		tr.Send("B", Msg{From: "A", Clock: i})
	}
	expectNone(t, in)
	expectNone(t, inA)

	tr.Reconnect("B")
	for want := range 3 {
		if m := <-in; m.Clock != want {
			t.Fatalf("got message %d, want %d", m.Clock, want)
		}
	}
	if m := <-inA; m.Clock != 7 {
		t.Errorf("got message %d from B, want 7", m.Clock)
	}
}
