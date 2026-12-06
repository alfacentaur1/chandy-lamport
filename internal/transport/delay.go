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
// Every message gets its own due time (now + delay + jitter) when it is
// sent or received, so messages are delayed at the same time, not one
// after another: a delay adds latency but does not limit how many
// messages per second get through. A due time is never earlier than
// the one of the message before, so the order (FIFO) is kept.
//
// Send never blocks: each receiver has its own queue and goroutine that
// passes the messages on at their due time.
type DelayTransport struct {
	inner Transport
	log   *slog.Logger
	now   func() int // node's Lamport time for log lines, nil = 0 (under mu)

	send, recv, jitter atomic.Int64 // time.Duration values
	//send - delay on send, recv - delay on recv, jitter - random values added to it

	mu     sync.Mutex
	queues map[string]*delayQueue // receiver ID -> outgoing queue
	closed bool

	done chan struct{} // closed by Close, stops all goroutines
	wg   sync.WaitGroup
}

// delayed is a message and the time it may be passed on.
type delayed struct {
	m   Msg
	due time.Time
}

// delayQueue holds messages waiting for their due time, in order.
type delayQueue struct {
	mu    sync.Mutex
	msgs  []delayed
	last  time.Time     // due time of the last added message
	ended bool          // no more messages will be added
	wake  chan struct{} // signals the goroutine that msgs changed
}

func newDelayQueue() *delayQueue {
	return &delayQueue{wake: make(chan struct{}, 1)}
}

// push adds m with a due time d from now, but not earlier than the
// message before it, so the order is kept.
func (q *delayQueue) push(m Msg, d time.Duration) {
	q.mu.Lock()
	due := time.Now().Add(d)
	if due.Before(q.last) {
		due = q.last
	}
	q.last = due
	q.msgs = append(q.msgs, delayed{m: m, due: due})
	q.mu.Unlock()
	q.signal()
}

// end tells the goroutine to stop once the queue is empty.
func (q *delayQueue) end() {
	q.mu.Lock()
	q.ended = true
	q.mu.Unlock()
	q.signal()
}

func (q *delayQueue) signal() {
	select {
	case q.wake <- struct{}{}:
	default: // a wake-up is already pending
	}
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

// SetClock sets the function that returns the node's Lamport time,
// logged as lc. Safe to call from any goroutine.
func (t *DelayTransport) SetClock(now func() int) {
	t.mu.Lock()
	t.now = now
	t.mu.Unlock()
}

// lc returns the node's Lamport time, 0 if no clock is set.
func (t *DelayTransport) lc() int {
	t.mu.Lock()
	now := t.now
	t.mu.Unlock()
	if now == nil {
		return 0
	}
	return now()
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

// delay returns base plus a random part of the jitter.
func (t *DelayTransport) delay(base time.Duration) time.Duration {
	if j := t.jitter.Load(); j > 0 {
		base += time.Duration(rand.Int64N(j))
	}
	return base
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
		q = newDelayQueue()
		t.queues[to] = q
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			t.run(q, func(m Msg) bool {
				if err := t.inner.Send(to, m); err != nil {
					t.log.Error("delayed send failed", "lc", t.lc(), "to", to, "type", m.Type, "err", err)
				}
				return true
			})
		}()
	}
	t.mu.Unlock()

	q.push(m, t.delay(time.Duration(t.send.Load())))
	return nil
}

// run passes the messages of q to deliver in order, each at its due
// time, until Close, until deliver returns false, or until the queue
// has ended and is empty.
func (t *DelayTransport) run(q *delayQueue, deliver func(Msg) bool) {
	for {
		q.mu.Lock()
		empty, ended := len(q.msgs) == 0, q.ended
		var head delayed
		if !empty {
			head = q.msgs[0]
		}
		q.mu.Unlock()

		if empty {
			if ended {
				return
			}
			select {
			case <-q.wake:
				continue
			case <-t.done:
				return
			}
		}

		// Only messages with later due times are added meanwhile, so
		// head stays the next one. It is taken out after the wait, so a
		// message dropped by Close is still counted in the queue.
		if wait := time.Until(head.due); wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-timer.C:
			case <-t.done:
				timer.Stop()
				return
			}
		}
		q.mu.Lock()
		q.msgs = q.msgs[1:]
		q.mu.Unlock()

		if !deliver(head.m) {
			return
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

	q := newDelayQueue()
	out := make(chan Msg)
	t.wg.Add(2)

	// Stamps each message with its due time as soon as it arrives.
	go func() {
		defer t.wg.Done()
		defer q.end()
		for {
			select {
			case m, ok := <-in:
				if !ok {
					return
				}
				q.push(m, t.delay(time.Duration(t.recv.Load())))
			case <-t.done:
				return
			}
		}
	}()

	// Passes them on at their due time.
	go func() {
		defer t.wg.Done()
		defer close(out)
		t.run(q, func(m Msg) bool {
			select {
			case out <- m:
				return true
			case <-t.done:
				return false
			}
		})
	}()
	return out, nil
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
		t.log.Warn("delay transport closed, dropped unsent messages", "lc", t.lc(), "count", dropped)
	}
	return t.inner.Close()
}
