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

func TestStepFromEnv(t *testing.T) {
	env := func(v string) func(string) string {
		return func(k string) string {
			if k == envStepInterval {
				return v
			}
			return ""
		}
	}
	if d, err := stepFromEnv(env("")); err != nil || d != defaultStepInterval {
		t.Errorf("unset: %v %v, want %v", d, err, defaultStepInterval)
	}
	if d, err := stepFromEnv(env("50ms")); err != nil || d != 50*time.Millisecond {
		t.Errorf("50ms: %v %v", d, err)
	}
	for _, bad := range []string{"0", "-1s", "fast"} {
		if _, err := stepFromEnv(env(bad)); err == nil {
			t.Errorf("STEP_INTERVAL=%q accepted", bad)
		}
	}
}
