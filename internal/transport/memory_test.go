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
