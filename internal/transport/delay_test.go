package transport

import (
	"log/slog"
	"testing"
	"time"
)

// newDelayed returns a DelayTransport over an in-memory network and
// the inbox of node "B" read through it.
func newDelayed(t *testing.T, send, recv, jitter time.Duration) (*DelayTransport, <-chan Msg) {
	t.Helper()
	d := NewDelay(NewMemory(0), slog.New(slog.DiscardHandler))
	d.SetDelays(send, recv, jitter)
	t.Cleanup(func() { d.Close() })

	in, err := d.Consume("B")
	if err != nil {
		t.Fatal(err)
	}
	return d, in
}

// expectInOrder reads count messages and checks their Clock is 0, 1, ...
func expectInOrder(t *testing.T, in <-chan Msg, count int) {
	t.Helper()
	for want := range count {
		select {
		case m := <-in:
			if m.Clock != want {
				t.Fatalf("got message %d, want %d", m.Clock, want)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for message %d", want)
		}
	}
}

func TestDelayFIFO(t *testing.T) {
	d, in := newDelayed(t, time.Millisecond, time.Millisecond, 2*time.Millisecond)

	const count = 100
	for i := range count {
		if err := d.Send("B", Msg{From: "A", Clock: i}); err != nil {
			t.Fatal(err)
		}
	}
	expectInOrder(t, in, count)
}

func TestDelaySendDoesNotBlock(t *testing.T) {
	d, _ := newDelayed(t, time.Second, 0, 0)

	start := time.Now()
	for i := range 10 {
		d.Send("B", Msg{From: "A", Clock: i})
	}
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("10 sends took %v, Send must not wait for the delay", took)
	}
}

func TestDelayIsApplied(t *testing.T) {
	d, in := newDelayed(t, 50*time.Millisecond, 50*time.Millisecond, 0)

	start := time.Now()
	d.Send("B", Msg{From: "A"})
	expectInOrder(t, in, 1)
	if took := time.Since(start); took < 100*time.Millisecond {
		t.Errorf("message arrived after %v, want at least 100ms (send + recv)", took)
	}
}

func TestDelayChangeAtRuntime(t *testing.T) {
	d, in := newDelayed(t, time.Hour, 0, 0)

	// With send = 1h the message would never arrive; a message sent
	// after the change must use the new delay.
	d.SetDelays(0, 0, 0)
	start := time.Now()
	d.Send("B", Msg{From: "A"})
	expectInOrder(t, in, 1)
	if took := time.Since(start); took > time.Second {
		t.Errorf("message took %v after the delay was set to 0", took)
	}

	send, recv, jitter := d.Delays()
	if send != 0 || recv != 0 || jitter != 0 {
		t.Errorf("Delays() = %v %v %v, want all 0", send, recv, jitter)
	}
}

func TestDelayCloseDoesNotHang(t *testing.T) {
	d := NewDelay(NewMemory(0), slog.New(slog.DiscardHandler))
	d.SetDelays(time.Hour, time.Hour, 0)
	in, _ := d.Consume("B")
	for i := range 5 {
		d.Send("B", Msg{From: "A", Clock: i})
	}

	closed := make(chan struct{})
	go func() {
		d.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("Close hangs")
	}

	if _, ok := <-in; ok {
		t.Error("consume channel should be closed after Close")
	}
	if err := d.Send("B", Msg{}); err != ErrClosed {
		t.Errorf("Send after Close: got %v, want ErrClosed", err)
	}
}

// Messages are delayed at the same time, not one after another: with
// send = recv = 200ms, 50 messages must all arrive after about 400ms,
// not after 50 × 400ms. Otherwise a node under load falls behind and
// its heartbeats come too late.
func TestDelayDoesNotLimitThroughput(t *testing.T) {
	d, in := newDelayed(t, 200*time.Millisecond, 200*time.Millisecond, 20*time.Millisecond)

	const count = 50
	start := time.Now()
	for i := range count {
		d.Send("B", Msg{From: "A", Clock: i})
	}
	expectInOrder(t, in, count)
	took := time.Since(start)
	if took < 400*time.Millisecond {
		t.Errorf("messages arrived after %v, want at least 400ms (send + recv)", took)
	}
	if took > 2*time.Second {
		t.Errorf("%d messages took %v, delays must not add up", count, took)
	}
}

// After StopConsuming nothing is taken from the inner queue; Purge drops
// it and the messages waiting for their receive delay; Consume resumes
// on the same channel.
func TestDelayStopPurgeResume(t *testing.T) {
	mem := NewMemory(0)
	d := NewDelay(mem, slog.New(slog.DiscardHandler))
	defer d.Close()
	d.SetDelays(0, 100*time.Millisecond, 0)
	in, _ := d.Consume("B")

	mem.Send("B", Msg{From: "A", Clock: 0}) // waits for the receive delay
	time.Sleep(20 * time.Millisecond)
	if err := d.StopConsuming("B"); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 3; i++ {
		mem.Send("B", Msg{From: "A", Clock: i})
	}
	time.Sleep(20 * time.Millisecond)
	if got := mem.Queued("B"); got < 2 {
		t.Fatalf("Queued = %d, want the messages left in the inner queue", got)
	}

	if err := d.Purge("B"); err != nil {
		t.Fatal(err)
	}
	again, err := d.Consume("B")
	if err != nil || again != in {
		t.Fatalf("Consume after StopConsuming: %v, same channel %v", err, again == in)
	}
	expectNone(t, in)
	mem.Send("B", Msg{From: "A", Clock: 10})
	select {
	case m := <-in:
		if m.Clock != 10 {
			t.Errorf("got message %d, want 10", m.Clock)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no message after Consume")
	}
}
