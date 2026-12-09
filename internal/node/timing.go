package node

import (
	"fmt"
	"time"
)

// Default timing of heartbeats and elections (cmd/node flags -heartbeat,
// -failure-timeout, -election-timeout). They allow message delays of
// up to 1.5 s (CheckDelays).
const (
	defaultHeartbeatInterval = time.Second
	defaultFailureTimeout    = 6 * time.Second
	defaultElectionTimeout   = 3 * time.Second // how long to wait for OK and for COORDINATOR
)

// Timing is how often a node sends heartbeats, how long a node may stay
// silent before it is considered dead, and how long an election waits
// for OK and for COORDINATOR.
//
// All nodes of a system must use the same values: the leader declares a
// node dead after its FailureTimeout, the node declares the leader dead
// after its own, and every node sizes its waits for answers by them.
// Different values cause false failure detections and elections.
type Timing struct {
	Heartbeat       time.Duration
	FailureTimeout  time.Duration
	ElectionTimeout time.Duration
}

// DefaultTiming is the timing of a node unless SetTiming changes it.
var DefaultTiming = Timing{defaultHeartbeatInterval, defaultFailureTimeout, defaultElectionTimeout}

// Validate checks that the values work together: a node is declared
// dead only after it missed at least two heartbeats, and an election
// ends before the failure timeout.
func (tm Timing) Validate() error {
	switch {
	case tm.Heartbeat <= 0:
		return fmt.Errorf("heartbeat %v must be positive", tm.Heartbeat)
	case tm.FailureTimeout < 2*tm.Heartbeat:
		return fmt.Errorf("failure timeout %v must be at least 2 × heartbeat %v", tm.FailureTimeout, tm.Heartbeat)
	case tm.ElectionTimeout <= 0 || tm.ElectionTimeout >= tm.FailureTimeout:
		return fmt.Errorf("election timeout %v must be positive and shorter than the failure timeout %v",
			tm.ElectionTimeout, tm.FailureTimeout)
	}
	return nil
}

// MaxDelay returns the bound that send + recv + jitter must stay under.
func (tm Timing) MaxDelay() time.Duration {
	return maxDelay(tm.Heartbeat, tm.FailureTimeout, tm.ElectionTimeout)
}

// CheckDelays returns an error if message delays this large could cause
// false failure detections or elections with this timing. With
// d = send + recv + jitter (the longest delay of one message), a round
// trip (2 × d) must be shorter than the election timeout, and a
// heartbeat interval plus a round trip shorter than the failure timeout.
// With the defaults d < 1.5 s; for d = 2 s use e.g. -failure-timeout 10s
// -election-timeout 6s (then d < 3 s).
func (tm Timing) CheckDelays(send, recv, jitter time.Duration) error {
	return checkDelays(send+recv+jitter, tm.Heartbeat, tm.FailureTimeout, tm.ElectionTimeout)
}

// CheckDelays is DefaultTiming.CheckDelays.
func CheckDelays(send, recv, jitter time.Duration) error {
	return DefaultTiming.CheckDelays(send, recv, jitter)
}

// checkDelays is CheckDelays for the given timing (tests use shorter ones).
func checkDelays(d, heartbeat, failureTimeout, electionTimeout time.Duration) error {
	if 2*d >= electionTimeout || heartbeat+2*d >= failureTimeout {
		return fmt.Errorf("delays too large: send + recv + jitter = %v must be under %v "+
			"(2 × it < electionTimeout %v and heartbeatInterval %v + 2 × it < failureTimeout %v), "+
			"otherwise they cause false failure detections",
			d, maxDelay(heartbeat, failureTimeout, electionTimeout), electionTimeout, heartbeat, failureTimeout)
	}
	return nil
}

// maxDelay returns the bound that send + recv + jitter must stay under.
func maxDelay(heartbeat, failureTimeout, electionTimeout time.Duration) time.Duration {
	return min(electionTimeout/2, (failureTimeout-heartbeat)/2)
}

// SetTiming sets the node's timing. Call it before Run (it is not safe
// while the node runs).
func (n *Node) SetTiming(tm Timing) error {
	if err := tm.Validate(); err != nil {
		return err
	}
	n.timing = tm
	n.mem.heartbeatInterval = tm.Heartbeat
	n.mem.failureTimeout = tm.FailureTimeout
	n.elect.timeout = tm.ElectionTimeout
	return nil
}

// Timing returns the node's timing. It does not change after Run has
// started, so it is safe to call from any goroutine then.
func (n *Node) Timing() Timing {
	return n.timing
}

// SetHeartbeat is SetTiming for tests, which need shorter times. Bad
// values are a bug in the test, so it panics.
func (n *Node) SetHeartbeat(interval, failureTimeout, electionTimeout time.Duration) {
	if err := n.SetTiming(Timing{interval, failureTimeout, electionTimeout}); err != nil {
		panic("SetHeartbeat: " + err.Error())
	}
}
