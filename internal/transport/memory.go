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
//
// The links are the queues of the receiver: a node that does not read
// its channel (stopped, or killed) leaves the messages there. Purge
// drops them, and Disconnect cuts a node off the network until
// Reconnect: nothing is delivered to it, and what it sends waits, like
// in the outgoing buffer of the RabbitMQ transport.
type Memory struct {
	maxDelay time.Duration // each message waits a random time in [0, maxDelay)
	rngMu    sync.Mutex
	rng      *rand.Rand // source of the delays

	mu      sync.Mutex
	inboxes map[string]*mailbox // receiver ID -> its mailbox
	links   map[[2]string]*link // [from, to] -> link
	closed  bool

	done chan struct{} // closed by Close, stops all link goroutines
	wg   sync.WaitGroup
}

// mailbox is the receiving end of one node. Its fields are guarded by
// Memory.mu.
type mailbox struct {
	ch     chan Msg
	purged chan struct{} // closed by Purge: messages taken out of a queue before are dropped
	gate   chan struct{} // closed while the node is connected; open (blocks) while it is cut off
	cut    bool          // Disconnect: its sends wait, nothing is delivered to it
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
		inboxes:  make(map[string]*mailbox),
		links:    make(map[[2]string]*link),
		done:     make(chan struct{}),
	}
}

// Send queues m for the node with the given ID. The sender is taken
// from m.From. It never blocks. Messages of a sender cut off by
// Disconnect wait until Reconnect.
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
	return t.inbox(id).ch, nil
}

// StopConsuming does nothing: the messages of a node that does not read
// its channel stay in the link queues anyway.
func (t *Memory) StopConsuming(string) error { return nil }

// Purge drops every message queued for id, also the ones a link
// goroutine already took out and waits to deliver.
func (t *Memory) Purge(id string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	ib := t.inbox(id)
	close(ib.purged)
	ib.purged = make(chan struct{})
	for key, l := range t.links {
		if key[1] == id {
			l.mu.Lock()
			l.queue = nil
			l.mu.Unlock()
		}
	}
	return nil
}

// Queued returns how many messages wait in the queues to id (not
// counting the ones a link goroutine is delivering). For tests.
func (t *Memory) Queued(id string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	count := 0
	for key, l := range t.links {
		if key[1] == id {
			l.mu.Lock()
			count += len(l.queue)
			l.mu.Unlock()
		}
	}
	return count
}

// Disconnect cuts node id off the network: messages from it and to it
// wait in the queues until Reconnect.
func (t *Memory) Disconnect(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ib := t.inbox(id)
	if !ib.cut {
		ib.cut = true
		ib.gate = make(chan struct{})
	}
}

// Reconnect undoes Disconnect; the waiting messages are delivered.
func (t *Memory) Reconnect(id string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ib := t.inbox(id)
	if ib.cut {
		ib.cut = false
		close(ib.gate)
	}
}

// Connected reports whether id is not cut off by Disconnect.
func (t *Memory) Connected(id string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return !t.inbox(id).cut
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
	for _, ib := range t.inboxes {
		close(ib.ch)
	}
	return nil
}

// inbox returns the mailbox of the given node, creating it if needed.
// t.mu must be held.
func (t *Memory) inbox(id string) *mailbox {
	ib, ok := t.inboxes[id]
	if !ok {
		gate := make(chan struct{})
		close(gate)
		ib = &mailbox{ch: make(chan Msg), purged: make(chan struct{}), gate: gate}
		t.inboxes[id] = ib
	}
	return ib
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
		go t.deliver(l, from, to)
	}
	return l, nil
}

// ends returns the channel of node to, the channels that close when
// the sender and the receiver are connected, and the one that closes
// when the receiver's messages are purged.
func (t *Memory) ends(from, to string) (ch chan Msg, fromGate, toGate, purged chan struct{}) {
	t.mu.Lock()
	defer t.mu.Unlock()
	ib := t.inbox(to)
	return ib.ch, t.inbox(from).gate, ib.gate, ib.purged
}

// deliver moves messages of one link to the receiver's inbox, in the
// order they were sent, until Close is called. Nothing is delivered
// while the sender or the receiver is cut off.
func (t *Memory) deliver(l *link, from, to string) {
	defer t.wg.Done()

	for {
		select {
		case <-l.wake:
		case <-t.done:
			return
		}

		for {
			inbox, fromGate, toGate, purged := t.ends(from, to)
			for _, gate := range []chan struct{}{fromGate, toGate} {
				select {
				case <-gate: // connected
				case <-t.done:
					return
				}
			}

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
				case <-purged:
					continue // dropped
				case <-t.done:
					return
				}
			}

			select {
			case inbox <- m:
			case <-purged: // dropped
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
