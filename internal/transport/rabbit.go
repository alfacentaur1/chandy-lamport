package transport

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// RabbitConfig configures the RabbitMQ transport.
type RabbitConfig struct {
	// URLs of the brokers of one RabbitMQ cluster. The transport
	// connects to the first one that answers and, when the connection
	// is lost, to the next one.
	URLs []string

	// QueueType is the x-queue-type of the node queues: "quorum"
	// (replicated on the cluster nodes with Raft, survives the failure
	// of a minority of brokers) or "classic" (one broker).
	QueueType string

	// MessageTTL drops messages that waited longer in a queue, e.g. for
	// a node that died and never came back. 0 = never.
	MessageTTL time.Duration

	// MaxLength is the most messages a queue keeps; the oldest are
	// dropped first. 0 = no limit.
	MaxLength int

	// Prefetch is how many unacknowledged messages the broker sends
	// ahead to the consumer.
	Prefetch int

	// Clock returns the Lamport time for the log lines (lc); SetClock
	// can set it later. Until it is set, lines have no lc.
	Clock func() int
}

// DefaultRabbitConfig returns the configuration used by the programs
// for the given URLs.
func DefaultRabbitConfig(urls []string) RabbitConfig {
	return RabbitConfig{
		URLs:       urls,
		QueueType:  "quorum",
		MessageTTL: 10 * time.Minute,
		MaxLength:  100_000,
		Prefetch:   16,
	}
}

// ParseURLs splits a comma-separated list of AMQP URLs, e.g. the value
// of AMQP_URL for a cluster: "amqp://u:p@h1:5672/,amqp://u:p@h2:5672/".
func ParseURLs(list string) []string {
	var urls []string
	for _, u := range strings.Split(list, ",") {
		if u = strings.TrimSpace(u); u != "" {
			urls = append(urls, u)
		}
	}
	return urls
}

// Timing of the connection to RabbitMQ.
const (
	rabbitHeartbeat   = time.Second     // AMQP heartbeat: a dead connection is noticed after a few seconds
	rabbitDialTimeout = 2 * time.Second // per broker
	rabbitPublishWait = 5 * time.Second // for the broker's publisher confirm
	rabbitBackoffMin  = 250 * time.Millisecond
	rabbitBackoffMax  = 5 * time.Second
	rabbitRetryEvery  = time.Second // retry of the outgoing buffer and the consumer while connected
)

// errUnconfirmed: the broker did not confirm a publish (a quorum queue
// without a ready leader, e.g. just after the brokers came back). The
// message is kept in the outgoing buffer and published again.
var errUnconfirmed = errors.New("not confirmed")

// Rabbit implements Transport using RabbitMQ.
//
// Every node has its own durable queue named "node.<id>" (a quorum
// queue by default, see RabbitConfig). Messages are published to the
// default exchange ("") with the queue name as the routing key, so they
// go straight to that queue. They are persistent and the broker
// confirms each one (publisher confirms), so a confirmed message is
// stored in the queue even if a broker fails afterwards.
//
// The consumer acknowledges a message only after it has handed it to
// the node, at most Prefetch messages ahead. When it stops (kill) or
// the connection breaks, unacknowledged messages go back to the queue;
// a message handed over just before the break comes again and the node
// drops it as a duplicate (Msg.Seq).
//
// When the connection is lost, the transport reconnects in the
// background to the brokers in turn, with a growing pause, and resumes
// consuming. Meanwhile Send keeps the messages in an outgoing buffer
// and publishes them in order after the reconnect, Purge fails with
// ErrDisconnected, Connected is false, and the channel returned by
// Consume stays open. A message the broker does not confirm stays in
// the buffer too; while connected, the buffer and a consumer that could
// not start are retried every second.
type Rabbit struct {
	cfg RabbitConfig
	log *slog.Logger
	now atomic.Pointer[func() int] // Lamport time for log lines; nil = none yet

	mu        sync.Mutex
	conn      *amqp.Connection
	pubCh     *amqp.Channel   // publishing (confirm mode) and queue management
	declared  map[string]bool // queues already declared on this connection
	connected atomic.Bool     // written under mu; read without it by Connected, which must not wait for a publish
	next      int             // index of the URL to try first

	pending []outgoing // outgoing buffer: sent while disconnected, published after the reconnect

	consumeID string    // queue to consume, "" = none
	consuming bool      // Consume called and not stopped
	out       chan Msg  // returned by Consume, closed by Close
	sub       *consumer // running consumer, nil if none

	closed bool
	done   chan struct{} // closed by Close
	wg     sync.WaitGroup
}

// consumer is one consumer on its own channel.
type consumer struct {
	ch     *amqp.Channel
	stop   chan struct{} // closed to stop it
	exited chan struct{} // closed when its goroutine has stopped
}

// QueueName returns the name of the queue of the node with the given ID.
func QueueName(id string) string {
	return "node." + id
}

// NewRabbit connects to one of the brokers. It fails if none answers;
// later losses of the connection are repaired in the background. log
// gets the connection events.
func NewRabbit(cfg RabbitConfig, log *slog.Logger) (*Rabbit, error) {
	if len(cfg.URLs) == 0 {
		return nil, errors.New("no RabbitMQ URL")
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = 1
	}
	r := &Rabbit{cfg: cfg, log: log, done: make(chan struct{})}
	if cfg.Clock != nil {
		r.now.Store(&cfg.Clock)
	}
	closed, err := r.connect()
	if err != nil {
		return nil, err
	}
	r.wg.Add(1)
	go r.supervise(closed)
	return r, nil
}

// SetClock sets the function that returns the node's Lamport time,
// logged as lc. Safe to call from any goroutine.
func (r *Rabbit) SetClock(now func() int) {
	r.now.Store(&now)
}

// logEvent writes a log line with the Lamport time lc first, once a
// clock is set (before, e.g. while the node is created, without lc).
// Safe to call from any goroutine.
func (r *Rabbit) logEvent(level slog.Level, msg string, args ...any) {
	if now := r.now.Load(); now != nil {
		args = append([]any{"lc", (*now)()}, args...)
	}
	r.log.Log(context.Background(), level, msg, args...)
}

// connect dials the brokers in turn, starting with r.next, and sets up
// the publishing channel and, if wanted, the consumer. It returns the
// channel that reports the loss of the new connection.
func (r *Rabbit) connect() (chan *amqp.Error, error) {
	var errs []error
	for i := range len(r.cfg.URLs) {
		idx := (r.next + i) % len(r.cfg.URLs)
		conn, err := amqp.DialConfig(r.cfg.URLs[idx], amqp.Config{
			Heartbeat: rabbitHeartbeat,
			Locale:    "en_US",
			Dial:      amqp.DefaultDial(rabbitDialTimeout),
		})
		if err != nil {
			// The URL is not in the error: it would show the password.
			errs = append(errs, fmt.Errorf("broker %d: %w", idx+1, err))
			continue
		}
		pubCh, err := conn.Channel()
		if err == nil {
			err = pubCh.Confirm(false)
		}
		if err != nil {
			conn.Close()
			errs = append(errs, fmt.Errorf("broker %d: open channel: %w", idx+1, err))
			continue
		}
		closed := conn.NotifyClose(make(chan *amqp.Error, 1))

		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			conn.Close()
			return nil, ErrClosed
		}
		r.conn, r.pubCh, r.next = conn, pubCh, idx
		r.declared = make(map[string]bool)
		// Connected only after the buffer and the consumer: the node
		// restarts its failure timeouts when it sees the transport up.
		r.flush()
		if r.consuming {
			if err := r.startConsumer(); err != nil {
				r.logEvent(slog.LevelWarn, "RabbitMQ consume failed", "err", err)
			}
		}
		r.connected.Store(true)
		r.logEvent(slog.LevelInfo, "RABBITMQ_CONNECTED", "broker", idx+1, "of", len(r.cfg.URLs))
		r.mu.Unlock()
		return closed, nil
	}
	return nil, fmt.Errorf("connect to RabbitMQ: %w", errors.Join(errs...))
}

// supervise waits for the loss of the connection and reconnects, until
// Close. While connected it retries the outgoing buffer and the consumer.
func (r *Rabbit) supervise(closed chan *amqp.Error) {
	defer r.wg.Done()
	tick := time.NewTicker(rabbitRetryEvery)
	defer tick.Stop()
	for {
	connected:
		for {
			select {
			case err := <-closed:
				r.disconnected(err)
				break connected
			case <-tick.C:
				r.retry()
			case <-r.done:
				return
			}
		}

		backoff := rabbitBackoffMin
		for {
			select {
			case <-time.After(backoff):
			case <-r.done:
				return
			}
			r.mu.Lock()
			r.next = (r.next + 1) % len(r.cfg.URLs) // try another broker first
			r.mu.Unlock()
			c, err := r.connect()
			if err == nil {
				closed = c
				break
			}
			r.mu.Lock()
			r.logEvent(slog.LevelWarn, "RabbitMQ reconnect failed", "err", err, "retryIn", backoff)
			r.mu.Unlock()
			backoff = min(2*backoff, rabbitBackoffMax)
		}
	}
}

// retry publishes the outgoing buffer and starts the consumer if an
// earlier attempt failed while the connection stayed up.
func (r *Rabbit) retry() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed || r.conn == nil || r.conn.IsClosed() {
		return
	}
	r.flush()
	if r.consuming && r.sub == nil {
		if err := r.startConsumer(); err != nil {
			r.logEvent(slog.LevelWarn, "RabbitMQ consume failed", "err", err)
		}
	}
}

// disconnected marks the connection as lost and stops the consumer.
func (r *Rabbit) disconnected(err *amqp.Error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return
	}
	r.connected.Store(false)
	r.stopConsumer()
	r.logEvent(slog.LevelWarn, "RABBITMQ_DISCONNECTED", "err", err)
}

// declare creates the queue of the given node if it does not exist.
// Declaring an existing queue with the same arguments does nothing;
// different arguments (e.g. an old classic queue) are an error.
func (r *Rabbit) declare(ch *amqp.Channel, id string) error {
	args := amqp.Table{}
	if r.cfg.QueueType != "" {
		args["x-queue-type"] = r.cfg.QueueType
	}
	if r.cfg.MessageTTL > 0 {
		args["x-message-ttl"] = r.cfg.MessageTTL.Milliseconds()
	}
	if r.cfg.MaxLength > 0 {
		args["x-max-length"] = int64(r.cfg.MaxLength)
		args["x-overflow"] = "drop-head"
	}
	_, err := ch.QueueDeclare(
		QueueName(id),
		true,  // durable: survives a broker restart (required for quorum queues)
		false, // autoDelete
		false, // exclusive
		false, // noWait
		args,
	)
	if err != nil {
		return fmt.Errorf("declare queue %s: %w", QueueName(id), err)
	}
	return nil
}

// ensureQueue declares the queue of node `to` the first time it is used
// on this connection. r.mu must be held.
func (r *Rabbit) ensureQueue(to string) error {
	if r.declared[to] {
		return nil
	}
	if err := r.declare(r.pubCh, to); err != nil {
		return err
	}
	r.declared[to] = true
	return nil
}

// outgoing is a message waiting in the outgoing buffer.
type outgoing struct {
	to   string
	typ  MsgType
	body []byte
}

// maxOutgoing is how many messages the outgoing buffer keeps while
// disconnected; the oldest are dropped first.
const maxOutgoing = 10_000

// Send publishes m to the queue of the node with the given ID and waits
// for the broker's confirm. The queue is declared first, so a message
// sent before the receiver starts is not lost.
//
// While the connection is down, when it breaks during the publish, or
// when the broker does not confirm the message, it goes to the outgoing
// buffer and Send returns nil: the buffer is published in order after
// the reconnect or by the retry. A message whose
// confirm was lost may so arrive twice; the receiver drops the
// duplicate (Msg.Seq).
func (r *Rabbit) Send(to string, m Msg) error {
	body, err := m.Encode() // -> json, rabbit transport bytes only
	if err != nil {
		return fmt.Errorf("encode message: %w", err)
	}

	r.mu.Lock() // one publisher at a time on the channel
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	msg := outgoing{to: to, typ: m.Type, body: body}
	if !r.connected.Load() || len(r.pending) > 0 {
		r.buffer(msg) // after the ones already waiting: keeps the order
		return nil
	}
	if err := r.publish(msg); err != nil {
		if r.conn.IsClosed() || errors.Is(err, errUnconfirmed) {
			r.buffer(msg) // the supervisor reconnects or retries
			return nil
		}
		return err
	}
	return nil
}

// buffer appends msg to the outgoing buffer. r.mu must be held.
func (r *Rabbit) buffer(msg outgoing) {
	if len(r.pending) >= maxOutgoing {
		r.pending = r.pending[1:]
		r.logEvent(slog.LevelWarn, "RabbitMQ outgoing buffer full, oldest message dropped")
	}
	r.pending = append(r.pending, msg)
}

// flush publishes the outgoing buffer in order, until it is empty or a
// publish fails. r.mu must be held.
func (r *Rabbit) flush() {
	sent := 0
	for len(r.pending) > 0 {
		if err := r.publish(r.pending[0]); err != nil {
			r.logEvent(slog.LevelWarn, "RabbitMQ outgoing buffer not flushed", "err", err, "left", len(r.pending))
			break
		}
		r.pending = r.pending[1:]
		sent++
	}
	if sent > 0 {
		r.logEvent(slog.LevelInfo, "RABBITMQ_BUFFER_FLUSHED", "messages", sent)
	}
}

// publish sends one message and waits for the confirm. r.mu must be held.
func (r *Rabbit) publish(msg outgoing) error {
	if err := r.ensureQueue(msg.to); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), rabbitPublishWait)
	defer cancel()
	conf, err := r.pubCh.PublishWithDeferredConfirmWithContext(ctx,
		"",                // default exchange
		QueueName(msg.to), // routing key = queue name
		false,             // mandatory
		false,             // immediate
		amqp.Publishing{
			ContentType:  "application/json",
			DeliveryMode: amqp.Persistent,
			Type:         string(msg.typ),
			Body:         msg.body,
		},
	)
	if err != nil {
		return fmt.Errorf("publish to %s: %w", msg.to, err)
	}
	ok, err := conf.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("publish to %s: %w: %w", msg.to, errUnconfirmed, err)
	}
	if !ok {
		return fmt.Errorf("publish to %s: rejected by the broker: %w", msg.to, errUnconfirmed)
	}
	return nil
}

// Consume starts receiving messages from the queue of the node with the
// given ID. While the transport is disconnected it starts after the
// reconnect. The returned channel is closed by Close.
func (r *Rabbit) Consume(id string) (<-chan Msg, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return nil, ErrClosed
	}
	if r.consuming && r.consumeID != id {
		return nil, fmt.Errorf("already consuming %s", QueueName(r.consumeID))
	}
	if r.out == nil {
		r.out = make(chan Msg)
	}
	r.consumeID, r.consuming = id, true
	if r.connected.Load() && r.sub == nil {
		if err := r.startConsumer(); err != nil {
			return nil, err
		}
	}
	return r.out, nil
}

// startConsumer opens a channel and consumes r.consumeID with manual
// acknowledgements. r.mu must be held.
func (r *Rabbit) startConsumer() error {
	ch, err := r.conn.Channel()
	if err != nil {
		return fmt.Errorf("open consume channel: %w", err)
	}
	if err := ch.Qos(r.cfg.Prefetch, 0, false); err != nil {
		ch.Close()
		return fmt.Errorf("set prefetch: %w", err)
	}
	if err := r.declare(ch, r.consumeID); err != nil {
		ch.Close()
		return err
	}
	deliveries, err := ch.Consume(
		QueueName(r.consumeID),
		"",    // consumer tag, generated by the server
		false, // autoAck: acknowledged after the hand-over to the node
		false, // exclusive
		false, // noLocal (not supported by RabbitMQ)
		false, // noWait
		nil,   // args
	)
	if err != nil {
		ch.Close()
		return fmt.Errorf("consume %s: %w", QueueName(r.consumeID), err)
	}

	sub := &consumer{ch: ch, stop: make(chan struct{}), exited: make(chan struct{})}
	r.sub = sub
	r.wg.Add(1)
	go r.pump(sub, deliveries)
	return nil
}

// pump hands the deliveries to the node one by one and acknowledges
// each after the hand-over. A message it could not hand over stays
// unacknowledged and goes back to the queue when the channel closes.
func (r *Rabbit) pump(sub *consumer, deliveries <-chan amqp.Delivery) {
	defer r.wg.Done()
	defer close(sub.exited)
	for {
		var d amqp.Delivery
		var ok bool
		select {
		case d, ok = <-deliveries:
			if !ok {
				return // channel or connection closed
			}
		case <-sub.stop:
			return
		case <-r.done:
			return
		}

		m, err := Decode(d.Body)
		if err != nil {
			r.logEvent(slog.LevelWarn, "dropping malformed message", "err", err, "body", string(d.Body))
			_ = d.Reject(false)
			continue
		}
		select {
		case r.out <- m:
			_ = d.Ack(false) // if it fails, the message comes again: a duplicate
		case <-sub.stop:
			return
		case <-r.done:
			return
		}
	}
}

// stopConsumer stops the running consumer and closes its channel, which
// returns its unacknowledged messages to the queue. r.mu must be held.
func (r *Rabbit) stopConsumer() {
	if r.sub == nil {
		return
	}
	close(r.sub.stop)
	_ = r.sub.ch.Close() // fails if the connection is already gone
	<-r.sub.exited
	r.sub = nil
}

// StopConsuming stops taking messages from the queue; they stay there.
func (r *Rabbit) StopConsuming(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.consumeID == id {
		r.consuming = false
		r.stopConsumer()
	}
	return nil
}

// Purge drops every message in the queue of id.
func (r *Rabbit) Purge(id string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrClosed
	}
	if !r.connected.Load() {
		return ErrDisconnected
	}
	if err := r.ensureQueue(id); err != nil {
		return err
	}
	if _, err := r.pubCh.QueuePurge(QueueName(id), false); err != nil {
		return fmt.Errorf("purge %s: %w", QueueName(id), err)
	}
	return nil
}

// Connected reports whether the connection to a broker is up.
func (r *Rabbit) Connected(string) bool {
	return r.connected.Load()
}

// Close stops the consumer and the reconnecting, closes the connection
// and the channel returned by Consume.
func (r *Rabbit) Close() error {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return nil
	}
	r.closed = true
	close(r.done)
	r.stopConsumer()
	var err error
	if r.connected.Load() {
		err = errors.Join(r.pubCh.Close(), r.conn.Close())
		r.connected.Store(false)
	}
	r.mu.Unlock()

	r.wg.Wait()
	if r.out != nil {
		close(r.out)
	}
	return err
}

// Decode parses a message from JSON
func Decode(data []byte) (Msg, error) {
	var m Msg
	err := json.Unmarshal(data, &m)
	return m, err
}

// Encode converts the message to JSON.
func (m Msg) Encode() ([]byte, error) {
	return json.Marshal(m)
}
