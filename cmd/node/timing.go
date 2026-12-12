package main

import (
	"fmt"
	"time"

	"chandy-lamport-global-snapshot/internal/node"
)

// Environment variables with the default timing; the flags -heartbeat,
// -failure-timeout and -election-timeout override them. All nodes of a
// system must use the same values (node.Timing).
const (
	envHeartbeat       = "HEARTBEAT_INTERVAL"
	envFailureTimeout  = "FAILURE_TIMEOUT"
	envElectionTimeout = "ELECTION_TIMEOUT"
	envStepInterval    = "STEP_INTERVAL"
)

// defaultStepInterval is how often a node processes one board, unless
// -step-interval or STEP_INTERVAL say otherwise.
const defaultStepInterval = 500 * time.Millisecond

// stepFromEnv returns STEP_INTERVAL, or defaultStepInterval if it is not
// set. getenv is os.Getenv; tests pass their own.
func stepFromEnv(getenv func(string) string) (time.Duration, error) {
	s := getenv(envStepInterval)
	if s == "" {
		return defaultStepInterval, nil
	}
	d, err := time.ParseDuration(s)
	if err != nil || d <= 0 {
		return 0, fmt.Errorf("%s=%q: want a positive duration such as 50ms", envStepInterval, s)
	}
	return d, nil
}

// timingFromEnv returns node.DefaultTiming with the values of the
// environment variables above that are set (Go durations, e.g. 10s).
// getenv is os.Getenv; tests pass their own.
func timingFromEnv(getenv func(string) string) (node.Timing, error) {
	tm := node.DefaultTiming
	for _, v := range []struct {
		name string
		dst  *time.Duration
	}{
		{envHeartbeat, &tm.Heartbeat},
		{envFailureTimeout, &tm.FailureTimeout},
		{envElectionTimeout, &tm.ElectionTimeout},
	} {
		s := getenv(v.name)
		if s == "" {
			continue
		}
		d, err := time.ParseDuration(s)
		if err != nil {
			return node.Timing{}, fmt.Errorf("%s=%q: want a duration such as 10s", v.name, s)
		}
		*v.dst = d
	}
	return tm, nil
}
