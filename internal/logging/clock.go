// Package logging provides the node's logger and its Lamport logical
// clock, used to timestamp every log line.
package logging

// Clock is a Lamport logical clock. It is used only from the node's
// event loop, so it needs no locking. The zero value starts at 0 and
// is ready to use.
type Clock struct {
	t int
}

// NewClock returns a clock starting at time t. Useful in tests;
// in normal use the zero value Clock{} is enough.
func NewClock(t int) *Clock {
	return &Clock{t: t}
}

// Tick advances the clock for a local event or a sent message
// and returns the new time.
func (c *Clock) Tick() int {
	c.t++
	return c.t
}

// Update advances the clock after receiving a message stamped with
// time received, and returns the new time.
func (c *Clock) Update(received int) int {
	c.t = max(c.t, received) + 1
	return c.t
}

// Now returns the current time without changing it.
func (c *Clock) Now() int {
	return c.t
}
