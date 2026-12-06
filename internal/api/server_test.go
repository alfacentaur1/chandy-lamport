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

// testEnv is node A (neighbor B, which is not running) on an in-memory
// network, with an HTTP server for its API.
type testEnv struct {
	srv      *httptest.Server
	api      *Server
	killed   chan struct{} // closed when the API calls stop (POST /kill)
	stopNode func()        // stops the node's event loop and waits for it
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()

	tr := transport.NewDelay(transport.NewMemory(0), slog.New(slog.DiscardHandler))
	n := node.New("A", []string{"B"}, tr, slog.New(slog.DiscardHandler))

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan struct{})
	go func() {
		n.Run(ctx)
		close(runDone)
	}()
	stopNode := func() {
		cancel()
		<-runDone
	}

	killed := make(chan struct{})
	s := New(n, func() { close(killed) }, slog.New(slog.DiscardHandler), tr)
	srv := httptest.NewServer(s.Handler())

	t.Cleanup(func() {
		srv.Close()
		stopNode()
		tr.Close()
	})
	return &testEnv{srv: srv, api: s, killed: killed, stopNode: stopNode}
}

// call sends a request and returns the status code and, for error
// responses, the error code from the JSON body.
func call(t *testing.T, srv *httptest.Server, method, path string) (int, string) {
	t.Helper()

	req, err := http.NewRequest(method, srv.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 400 {
		return resp.StatusCode, ""
	}
	var body errorBody
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("%s %s: error body is not JSON: %v", method, path, err)
	}
	if body.Error.Message == "" {
		t.Errorf("%s %s: error message is empty", method, path)
	}
	return resp.StatusCode, body.Error.Code
}

// request is one step of a test: a request and the expected answer.
type request struct {
	method, path string
	status       int
	code         string // "" for success
}

// run sends the requests in order and checks each answer.
func run(t *testing.T, srv *httptest.Server, reqs []request) {
	t.Helper()
	for _, r := range reqs {
		status, code := call(t, srv, r.method, r.path)
		if status != r.status || code != r.code {
			t.Errorf("%s %s = %d %q, want %d %q", r.method, r.path, status, code, r.status, r.code)
		}
	}
}

func TestStatus(t *testing.T) {
	env := newTestEnv(t)

	resp, err := env.srv.Client().Get(env.srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code = %d, want 200", resp.StatusCode)
	}
	var st map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st["id"] != "A" {
		t.Errorf("id = %v, want A", st["id"])
	}
	// No computation has ended yet.
	if st["terminated"] != false || st["totalSolutions"] != float64(0) {
		t.Errorf("terminated = %v, totalSolutions = %v, want false and 0", st["terminated"], st["totalSolutions"])
	}
}

func TestCompute(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/compute", 400, "BAD_REQUEST"},
		{"POST", "/compute?n=abc", 400, "BAD_REQUEST"},
		{"POST", "/compute?n=0", 400, "BAD_REQUEST"},
		{"POST", "/compute?n=8", 200, ""},
		// The node steps every 500 ms, so it still has work.
		{"POST", "/compute?n=8", 409, "COMPUTE_RUNNING"},
	})
}

func TestSnapshot(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/snapshot?id=x", 400, "BAD_REQUEST"},
		{"POST", "/snapshot?id=1", 202, ""},
		// B never answers with MARK, so snapshot 1 keeps running.
		{"POST", "/snapshot?id=2", 409, "SNAPSHOT_RUNNING"},
		{"POST", "/snapshot", 409, "SNAPSHOT_RUNNING"},
	})
}

func TestSnapshotOld(t *testing.T) {
	// A node without neighbors finishes a snapshot at once.
	tr := transport.NewMemory(0)
	defer tr.Close()
	n := node.New("A", nil, tr, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.Run(ctx)

	delays := transport.NewDelay(tr, slog.New(slog.DiscardHandler))
	srv := httptest.NewServer(New(n, func() {}, slog.New(slog.DiscardHandler), delays).Handler())
	defer srv.Close()

	run(t, srv, []request{
		{"POST", "/snapshot?id=1", 202, ""},
		{"POST", "/snapshot?id=1", 409, "SNAPSHOT_OLD"},
	})

	// Without id the node takes the next free ID.
	for _, want := range []int{2, 3} {
		resp, err := srv.Client().Post(srv.URL+"/snapshot", "", nil)
		if err != nil {
			t.Fatal(err)
		}
		var body struct {
			Started  bool `json:"started"`
			Snapshot int  `json:"snapshot"`
		}
		err = json.NewDecoder(resp.Body).Decode(&body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusAccepted || !body.Started || body.Snapshot != want {
			t.Errorf("POST /snapshot = %d %+v (%v), want 202 snapshot %d", resp.StatusCode, body, err, want)
		}
	}
	run(t, srv, []request{
		{"POST", "/snapshot?id=3", 409, "SNAPSHOT_OLD"},
		{"POST", "/snapshot?id=", 400, "BAD_REQUEST"},
	})
}

func TestNotImplemented(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"GET", "/snapshot/last", 501, "NOT_IMPLEMENTED"},
	})
}

func TestJoin(t *testing.T) {
	env := newTestEnv(t) // A knows B, so it is already part of a system
	run(t, env.srv, []request{
		{"POST", "/join", 400, "BAD_REQUEST"},
		{"POST", "/join?via=C", 409, "ALREADY_MEMBER"},
	})
}

func TestJoinTimeout(t *testing.T) {
	// A lone node joins through a node that does not exist.
	tr := transport.NewMemory(0)
	defer tr.Close()
	n := node.New("A", nil, tr, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.Run(ctx)

	s := New(n, func() {}, slog.New(slog.DiscardHandler), transport.NewDelay(tr, slog.New(slog.DiscardHandler)))
	s.joinTimeout = 50 * time.Millisecond
	srv := httptest.NewServer(s.Handler())
	defer srv.Close()

	run(t, srv, []request{{"POST", "/join?via=Z", 504, "JOIN_TIMEOUT"}})
}

func TestLeave(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/leave", 202, ""},
		{"POST", "/leave", 409, "LEAVING"},
	})
}

func TestNotFound(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"GET", "/nothing", 404, "NOT_FOUND"},
		{"GET", "/", 404, "NOT_FOUND"},
	})
}

func TestNodeStopped(t *testing.T) {
	env := newTestEnv(t)
	env.stopNode()

	run(t, env.srv, []request{
		{"GET", "/status", 503, "NODE_STOPPED"},
		{"POST", "/compute?n=8", 503, "NODE_STOPPED"},
		{"POST", "/snapshot?id=1", 503, "NODE_STOPPED"},
		{"POST", "/snapshot", 503, "NODE_STOPPED"},
	})
}

func TestKill(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{{"POST", "/kill", 200, ""}})

	select {
	case <-env.killed:
	case <-time.After(2 * time.Second):
		t.Error("kill did not call stop")
	}
}

// A panic in a handler must give 500 and must not stop the server.
func TestPanicRecovered(t *testing.T) {
	env := newTestEnv(t)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /panic", func(w http.ResponseWriter, r *http.Request) {
		panic("boom")
	})
	mux.HandleFunc("GET /status", env.api.status)
	srv := httptest.NewServer(env.api.middleware(mux))
	defer srv.Close()

	run(t, srv, []request{
		{"GET", "/panic", 500, "INTERNAL"},
		{"GET", "/status", 200, ""},
	})
}

func TestSetDelay(t *testing.T) {
	env := newTestEnv(t)

	resp, err := env.srv.Client().Post(env.srv.URL+"/setDelay?send=200ms&recv=100ms&jitter=50ms", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code = %d, want 200", resp.StatusCode)
	}
	var got delaysJSON
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	if want := (delaysJSON{Send: "200ms", Recv: "100ms", Jitter: "50ms"}); got != want {
		t.Errorf("response = %+v, want %+v", got, want)
	}

	// A missing parameter keeps its value.
	resp2, err := env.srv.Client().Post(env.srv.URL+"/setDelay?send=300ms", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp2.Body.Close()
	json.NewDecoder(resp2.Body).Decode(&got)
	if want := (delaysJSON{Send: "300ms", Recv: "100ms", Jitter: "50ms"}); got != want {
		t.Errorf("after partial update = %+v, want %+v", got, want)
	}
}

func TestSetDelayBadInput(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/setDelay?send=abc", 400, "BAD_REQUEST"},
		{"POST", "/setDelay?recv=-5ms", 400, "BAD_REQUEST"},
		{"POST", "/setDelay?jitter=10", 400, "BAD_REQUEST"}, // no unit
		{"POST", "/delay", 404, "NOT_FOUND"},                // old endpoint is gone
		// 2 × 800ms > failureTimeout / 2: false failure detections.
		{"POST", "/setDelay?send=800ms", 400, "BAD_REQUEST"},
		{"POST", "/setDelay?send=300ms&recv=300ms&jitter=200ms", 400, "BAD_REQUEST"},
	})

	// A rejected request must not change anything.
	send, recv, jitter := env.api.delays.Delays()
	if send != 0 || recv != 0 || jitter != 0 {
		t.Errorf("delays changed to %v %v %v by a bad request", send, recv, jitter)
	}
}

func TestStatusHasDelays(t *testing.T) {
	env := newTestEnv(t)
	env.api.delays.SetDelays(300*time.Millisecond, 0, 20*time.Millisecond)

	resp, err := env.srv.Client().Get(env.srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	var st statusResponse
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	if st.ID != "A" {
		t.Errorf("ID = %q, want A", st.ID)
	}
	if want := (delaysJSON{Send: "300ms", Recv: "0s", Jitter: "20ms"}); st.Delays != want {
		t.Errorf("delays = %+v, want %+v", st.Delays, want)
	}
}
