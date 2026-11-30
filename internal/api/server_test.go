package api

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"chandy-lamport-global-snapshot/internal/node"
	"chandy-lamport-global-snapshot/internal/transport"
)

// newTestServer starts node A (neighbor B, which is not running) on an
// in-memory network and an HTTP server for it. The returned channel is
// closed when the server calls stop.
func newTestServer(t *testing.T) (*httptest.Server, <-chan struct{}) {
	t.Helper()

	tr := transport.NewMemory(0)
	n := node.New("A", []string{"B"}, tr, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		n.Run(ctx)
		close(runDone)
	}()

	stopped := make(chan struct{})
	stop := func() { close(stopped) }

	srv := httptest.NewServer(New(n, stop).Handler())
	t.Cleanup(func() {
		srv.Close()
		cancel()
		<-runDone
		tr.Close()
	})
	return srv, stopped
}

// do sends a request and returns the status code.
func do(t *testing.T, srv *httptest.Server, method, path string) int {
	t.Helper()
	req, err := http.NewRequest(method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestStatus(t *testing.T) {
	srv, _ := newTestServer(t)

	resp, err := srv.Client().Get(srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code = %d, want 200", resp.StatusCode)
	}
	var st node.Status
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.ID != "A" {
		t.Errorf("ID = %q, want A", st.ID)
	}
}

func TestCompute(t *testing.T) {
	srv, _ := newTestServer(t)

	if code := do(t, srv, "POST", "/compute?n=8"); code != http.StatusOK {
		t.Errorf("first compute: %d, want 200", code)
	}
	// The node steps every 500 ms, so it still has work.
	if code := do(t, srv, "POST", "/compute?n=8"); code != http.StatusConflict {
		t.Errorf("second compute: %d, want 409", code)
	}
	for _, q := range []string{"", "?n=abc", "?n=0", "?n=-3"} {
		if code := do(t, srv, "POST", "/compute"+q); code != http.StatusBadRequest {
			t.Errorf("compute%s: %d, want 400", q, code)
		}
	}
}

func TestSnapshot(t *testing.T) {
	srv, _ := newTestServer(t)

	if code := do(t, srv, "POST", "/snapshot?id=1"); code != http.StatusAccepted {
		t.Errorf("first snapshot: %d, want 202", code)
	}
	if code := do(t, srv, "POST", "/snapshot?id=1"); code != http.StatusConflict {
		t.Errorf("same id again: %d, want 409", code)
	}
	if code := do(t, srv, "POST", "/snapshot?id=x"); code != http.StatusBadRequest {
		t.Errorf("bad id: %d, want 400", code)
	}
}

func TestNotImplemented(t *testing.T) {
	srv, _ := newTestServer(t)

	for _, r := range []struct{ method, path string }{
		{"GET", "/snapshot/last"},
		{"POST", "/delay"},
		{"POST", "/join"},
		{"POST", "/leave"},
	} {
		if code := do(t, srv, r.method, r.path); code != http.StatusNotImplemented {
			t.Errorf("%s %s: %d, want 501", r.method, r.path, code)
		}
	}
}

func TestKill(t *testing.T) {
	srv, stopped := newTestServer(t)

	if code := do(t, srv, "POST", "/kill"); code != http.StatusOK {
		t.Errorf("kill: %d, want 200", code)
	}
	select {
	case <-stopped:
	case <-time.After(2 * time.Second):
		t.Error("kill did not call stop")
	}
}
