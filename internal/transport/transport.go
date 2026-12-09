package transport

import "errors"

// ErrDisconnected is returned by Purge while the transport has no
// connection to the network (e.g. RabbitMQ is unreachable).
var ErrDisconnected = errors.New("transport disconnected")

// Transport sends and receives messages between nodes.
// RabbitMQ is the production implementation; tests can use an
// in-memory implementation with the same interface.
//
// Every node has its own queue. Messages for it wait there until it
// takes them out, also while it is not running: a crashed or killed
// node leaves them in the queue, like a dead machine would.
type Transport interface {
	// Send delivers m to the node with the given ID.
	Send(to string, m Msg) error

	// Consume starts (or, after StopConsuming, resumes) receiving
	// messages addressed to the node with the given ID. Messages from
	// one sender arrive in the order they were sent (FIFO per channel).
	// Calling it again returns the same channel.
	Consume(id string) (<-chan Msg, error)

	// StopConsuming stops taking messages out of the queue of id. New
	// messages stay in the queue until Consume is called again or
	// Purge drops them.
	StopConsuming(id string) error

	// Purge drops every message waiting for id, in the queue and on
	// the way to the node. A restarted node calls it: the messages
	// were meant for its previous incarnation.
	Purge(id string) error

	// Connected reports whether the transport of node id can reach the
	// network now. While it cannot, nothing arrives, and what is sent
	// waits and goes out in order once it is connected again.
	Connected(id string) bool

	// Close releases all resources.
	Close() error
}
