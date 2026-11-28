package transport

// Transport sends and receives messages between nodes.
// RabbitMQ is the production implementation; tests can use an
// in-memory implementation with the same interface.
type Transport interface {
	// Send delivers m to the node with the given ID.
	Send(to string, m Msg) error

	// Consume starts receiving messages addressed to the node with
	// the given ID. Messages from one sender arrive in the order
	// they were sent (FIFO per channel).
	Consume(id string) (<-chan Msg, error)

	// Close releases all resources.
	Close() error
}
