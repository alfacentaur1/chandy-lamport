// Package logging provides the node's logger and its Lamport logical
// clock, used to timestamp every log line.
package logging

import "sync/atomic"

// Clock is a Lamport logical clock. Tick and Update are called only from
// the node's event loop; Now may be called from any goroutine (REST
// handlers, transport), so the value is atomic. The zero value starts at
// 0 and is ready to use. A Clock must not be copied.
type Clock struct {
	t atomic.Int64
}

// Tick advances the clock for a local event or a sent message
// and returns the new time.
func (c *Clock) Tick() int {
	return int(c.t.Add(1))
}

// Update advances the clock after receiving a message stamped with
// time received, and returns the new time.
func (c *Clock) Update(received int) int {
	t := max(c.t.Load(), int64(received)) + 1
	c.t.Store(t) // only the event loop writes
	return int(t)
}

// Now returns the current time without changing it.
func (c *Clock) Now() int {
	return int(c.t.Load())
}
