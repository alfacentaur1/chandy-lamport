package transport

import (
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"
)

// DelayTransport wraps another Transport and delays sending and
// receiving of messages, to create concurrent situations such as
// messages in channels during a snapshot. The delays can be changed
// at any time from any goroutine.
//
// Send never blocks: each receiver has its own queue and goroutine that
// waits and then sends, so messages to one receiver keep their order.
// Received messages are delayed one by one, also keeping their order.
type DelayTransport struct {
	inner Transport
	log   *slog.Logger

	send, recv, jitter atomic.Int64 // time.Duration values
	//send - delay on send, recv - delay on recv, jitter - random values added to it

	mu     sync.Mutex
	queues map[string]*delayQueue // receiver ID -> outgoing queue
	closed bool

	done chan struct{} // closed by Close, stops all goroutines
	wg   sync.WaitGroup
}

// delayQueue holds messages waiting to be sent to one receiver.
type delayQueue struct {
	mu   sync.Mutex
	msgs []Msg
	wake chan struct{} // signals the goroutine that msgs is not empty
}

// NewDelay returns a DelayTransport around inner with no delays.
// Errors that Send can no longer return are written to log.
func NewDelay(inner Transport, log *slog.Logger) *DelayTransport {
	return &DelayTransport{
		inner:  inner,
		log:    log,
		queues: make(map[string]*delayQueue),
		done:   make(chan struct{}),
	}
}

// SetDelays sets the send and receive delays and the random jitter
// added to each of them. Negative values are treated as zero.
func (t *DelayTransport) SetDelays(send, recv, jitter time.Duration) {
	t.send.Store(int64(max(send, 0)))
	t.recv.Store(int64(max(recv, 0)))
	t.jitter.Store(int64(max(jitter, 0)))
}

// Delays returns the current send delay, receive delay and jitter.
func (t *DelayTransport) Delays() (send, recv, jitter time.Duration) {
	return time.Duration(t.send.Load()), time.Duration(t.recv.Load()), time.Duration(t.jitter.Load())
}

// Send queues m for the node with the given ID and returns at once.
func (t *DelayTransport) Send(to string, m Msg) error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return ErrClosed
	}
	q, ok := t.queues[to]
	if !ok {
		q = &delayQueue{wake: make(chan struct{}, 1)}
		t.queues[to] = q
		t.wg.Add(1)
		go t.sendLoop(to, q)
	}
	t.mu.Unlock()

	q.mu.Lock()
	q.msgs = append(q.msgs, m)
	q.mu.Unlock()

	select {
	case q.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
	return nil
}

// sendLoop sends the messages of one queue in order, each after the
// send delay, until Close.
func (t *DelayTransport) sendLoop(to string, q *delayQueue) {
	defer t.wg.Done()
	for {
		select {
		case <-q.wake:
		case <-t.done:
			return
		}

		for {
			q.mu.Lock()
			empty := len(q.msgs) == 0
			q.mu.Unlock()
			if empty {
				break
			}

			// Wait first and take the message after, so a message
			// dropped by Close is still counted in the queue.
			if !t.wait(time.Duration(t.send.Load())) {
				return
			}
			q.mu.Lock()
			m := q.msgs[0]
			q.msgs = q.msgs[1:]
			q.mu.Unlock()

			if err := t.inner.Send(to, m); err != nil {
				t.log.Error("delayed send failed", "to", to, "type", m.Type, "err", err)
			}
		}
	}
}

// Consume returns the messages for id, each delayed by the receive
// delay. The channel is closed when the inner channel closes or on Close.
func (t *DelayTransport) Consume(id string) (<-chan Msg, error) {
	in, err := t.inner.Consume(id)
	if err != nil {
		return nil, err
	}

	out := make(chan Msg)
	t.wg.Add(1)
	go func() {
		defer t.wg.Done()
		defer close(out)
		for {
			var m Msg
			var ok bool
			select {
			case m, ok = <-in:
				if !ok {
					return
				}
			case <-t.done:
				return
			}

			if !t.wait(time.Duration(t.recv.Load())) {
				return
			}
			select {
			case out <- m:
			case <-t.done:
				return
			}
		}
	}()
	return out, nil
}

// wait sleeps for base plus a random part of the jitter. It returns
// false if Close was called meanwhile.
func (t *DelayTransport) wait(base time.Duration) bool {
	d := base
	if j := t.jitter.Load(); j > 0 {
		d += time.Duration(rand.Int64N(j))
	}
	if d <= 0 {
		return true
	}
	select {
	case <-time.After(d):
		return true
	case <-t.done:
		return false
	}
}

// Close stops all goroutines, drops the messages still waiting to be
// sent and closes the inner transport.
func (t *DelayTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()

	close(t.done)
	t.wg.Wait()

	dropped := 0
	for _, q := range t.queues {
		dropped += len(q.msgs)
	}
	if dropped > 0 {
		t.log.Warn("delay transport closed, dropped unsent messages", "count", dropped)
	}
	return t.inner.Close()
}
