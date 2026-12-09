package main

import (
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/node"
)

func TestTimingFromEnv(t *testing.T) {
	env := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}
	tm, err := timingFromEnv(env(nil))
	if err != nil || tm != node.DefaultTiming {
		t.Errorf("no variables: %+v %v, want the defaults", tm, err)
	}
	tm, err = timingFromEnv(env(map[string]string{envFailureTimeout: "10s", envElectionTimeout: "6s"}))
	want := node.Timing{Heartbeat: time.Second, FailureTimeout: 10 * time.Second, ElectionTimeout: 6 * time.Second}
	if err != nil || tm != want {
		t.Errorf("got %+v %v, want %+v", tm, err, want)
	}
	if _, err := timingFromEnv(env(map[string]string{envHeartbeat: "1"})); err == nil {
		t.Error("HEARTBEAT_INTERVAL=1 (no unit) accepted")
	}
}
