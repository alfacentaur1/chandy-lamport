package transport

import (
	"errors"
	"math/rand/v2"
	"sync"
	"time"
)

// ErrClosed is returned by Send and Consume after Close.
var ErrClosed = errors.New("transport closed")

// Memory is an in-memory Transport for tests. One Memory value is the
// whole network: all nodes of a test share it.
//
// Every sender→receiver pair has its own link with an unbounded queue
// and one goroutine that delivers its messages one by one, so messages
// between two nodes stay in FIFO order even with a random delay.
// Messages from different senders may be interleaved in any order.
// Send never blocks, so two nodes sending to each other cannot deadlock.
type Memory struct {
	maxDelay time.Duration // each message waits a random time in [0, maxDelay)
	rngMu    sync.Mutex
	rng      *rand.Rand // source of the delays

	mu      sync.Mutex
	inboxes map[string]chan Msg // receiver ID -> its channel
	links   map[[2]string]*link // [from, to] -> link
	closed  bool

	done chan struct{} // closed by Close, stops all link goroutines
	wg   sync.WaitGroup
}

// link is the queue of messages from one sender to one receiver.
type link struct {
	mu    sync.Mutex
	queue []Msg
	wake  chan struct{} // signals the link goroutine that queue is not empty
}

// NewMemory returns an empty in-memory network. With maxDelay > 0
// every message is delayed by a random time up to maxDelay.
func NewMemory(maxDelay time.Duration) *Memory {
	return NewMemorySeeded(maxDelay, rand.Uint64())
}

// NewMemorySeeded is NewMemory with a fixed seed for the delays, so a
// failing test can be run again with the same delays.
func NewMemorySeeded(maxDelay time.Duration, seed uint64) *Memory {
	return &Memory{
		maxDelay: maxDelay,
		rng:      rand.New(rand.NewPCG(seed, seed)),
		inboxes:  make(map[string]chan Msg),
		links:    make(map[[2]string]*link),
		done:     make(chan struct{}),
	}
}

// Send queues m for the node with the given ID. The sender is taken
// from m.From. It never blocks.
func (t *Memory) Send(to string, m Msg) error {
	l, err := t.link(m.From, to)
	if err != nil {
		return err
	}

	l.mu.Lock()
	l.queue = append(l.queue, m)
	l.mu.Unlock()

	// Wake the link goroutine. If a signal is already waiting, the
	// goroutine will see the new message anyway.
	select {
	case l.wake <- struct{}{}:
	default:
	}
	return nil
}

// Consume returns the channel of messages addressed to id.
// The channel is closed by Close.
func (t *Memory) Consume(id string) (<-chan Msg, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil, ErrClosed
	}
	return t.inbox(id), nil
}

// Close stops delivering messages and closes all channels returned
// by Consume. Messages still in queues are dropped.
func (t *Memory) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()

	close(t.done)
	t.wg.Wait() // no link goroutine writes to an inbox after this

	t.mu.Lock()
	defer t.mu.Unlock()
	for _, ch := range t.inboxes {
		close(ch)
	}
	return nil
}

// inbox returns the channel of the given node, creating it if needed.
// t.mu must be held.
func (t *Memory) inbox(id string) chan Msg {
	ch, ok := t.inboxes[id]
	if !ok {
		ch = make(chan Msg)
		t.inboxes[id] = ch
	}
	return ch
}

// link returns the link from one node to another, creating it and
// starting its goroutine the first time.
func (t *Memory) link(from, to string) (*link, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.closed {
		return nil, ErrClosed
	}

	key := [2]string{from, to}
	l, ok := t.links[key]
	if !ok {
		l = &link{wake: make(chan struct{}, 1)}
		t.links[key] = l
		t.wg.Add(1)
		go t.deliver(l, t.inbox(to))
	}
	return l, nil
}

// deliver moves messages of one link to the receiver's inbox, in the
// order they were sent, until Close is called.
func (t *Memory) deliver(l *link, inbox chan Msg) {
	defer t.wg.Done()

	for {
		select {
		case <-l.wake:
		case <-t.done:
			return
		}

		for {
			l.mu.Lock()
			if len(l.queue) == 0 {
				l.mu.Unlock()
				break
			}
			m := l.queue[0]
			l.queue = l.queue[1:]
			l.mu.Unlock()

			if t.maxDelay > 0 {
				select {
				case <-time.After(t.delay()):
				case <-t.done:
					return
				}
			}

			select {
			case inbox <- m:
			case <-t.done:
				return
			}
		}
	}
}

// delay returns a random delay in [0, maxDelay).
func (t *Memory) delay() time.Duration {
	t.rngMu.Lock()
	defer t.rngMu.Unlock()
	return time.Duration(t.rng.Int64N(int64(t.maxDelay)))
}
