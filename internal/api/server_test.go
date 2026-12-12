package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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
	stopNode func() // stops the node's event loop and waits for it
}

func newTestEnv(t *testing.T) *testEnv {
	t.Helper()
	return newTestEnvTiming(t, node.DefaultTiming)
}

// newTestEnvTiming is newTestEnv with a node of the given timing.
func newTestEnvTiming(t *testing.T, tm node.Timing) *testEnv {
	t.Helper()

	tr := transport.NewDelay(transport.NewMemory(0), slog.New(slog.DiscardHandler))
	n := node.New("A", []string{"B"}, tr, slog.New(slog.DiscardHandler))
	if err := n.SetTiming(tm); err != nil {
		t.Fatal(err)
	}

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

	s := New(n, slog.New(slog.DiscardHandler), tr)
	srv := httptest.NewServer(s.Handler())

	t.Cleanup(func() {
		srv.Close()
		stopNode()
		tr.Close()
	})
	return &testEnv{srv: srv, api: s, stopNode: stopNode}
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

// POST /startWork is an alias of /compute: the same answers.
func TestStartWorkAlias(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/startWork", 400, "BAD_REQUEST"},
		{"POST", "/startWork?n=8", 200, ""},
		{"POST", "/startWork?n=8", 409, "COMPUTE_RUNNING"},
		{"POST", "/compute?n=8", 409, "COMPUTE_RUNNING"},
		{"GET", "/startWork?n=8", 404, "NOT_FOUND"},
	})
}

// postErr sends POST path and returns the status and the error body.
func postErr(t *testing.T, srv *httptest.Server, path string) (int, errorDetail) {
	t.Helper()
	resp, err := srv.Client().Post(srv.URL+path, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body errorBody
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, body.Error
}

// Any node starts a computation, not only the leader: POST /compute on
// n1, which joined n0's system, is accepted with n1's timestamp, the
// computation spreads to n0, which then refuses a second one, and it
// ends with 92 on both.
func TestComputeOnAnyNode(t *testing.T) {
	tr := transport.NewMemory(time.Millisecond)
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	start := func(id string) *node.Node {
		n := node.New(id, nil, tr, slog.New(slog.DiscardHandler))
		n.SetHeartbeat(10*time.Millisecond, 60*time.Millisecond, 40*time.Millisecond)
		n.SetStepInterval(time.Millisecond)
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Run(ctx)
		}()
		return n
	}
	n0 := start("n0")
	n1 := start("n1")
	srv := httptest.NewServer(New(n1, slog.New(slog.DiscardHandler),
		transport.NewDelay(tr, slog.New(slog.DiscardHandler))).Handler())
	defer srv.Close()

	run(t, srv, []request{{"POST", "/join?via=n0", 200, ""}})
	resp, err := srv.Client().Post(srv.URL+"/compute?n=8", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	var body struct {
		Started bool              `json:"started"`
		N       int               `json:"n"`
		Compute transport.Compute `json:"compute"`
	}
	err = json.NewDecoder(resp.Body).Decode(&body)
	resp.Body.Close()
	if err != nil || resp.StatusCode != 200 || !body.Started || body.N != 8 ||
		body.Compute.Node != "n1" || body.Compute.N != 8 || body.Compute.Clock == 0 {
		t.Fatalf("POST /compute on n1 = %d %+v %v, want 200 with compute {clock>0, n1, 8}", resp.StatusCode, body, err)
	}

	deadline := time.Now().Add(30 * time.Second)
	for {
		s0, err0 := n0.Status()
		s1, err1 := n1.Status()
		if err0 == nil && err1 == nil && s0.Terminated && s1.Terminated {
			if s0.Compute != body.Compute || s1.Compute != body.Compute {
				t.Errorf("computations %v, %v, want %v on both", s0.Compute, s1.Compute, body.Compute)
			}
			if s0.TotalSolutions != 92 || s1.TotalSolutions != 92 || s0.Solutions+s1.Solutions != 92 {
				t.Errorf("totals %d, %d, solutions %d + %d, want 92",
					s0.TotalSolutions, s1.TotalSolutions, s0.Solutions, s1.Solutions)
			}
			return
		}
		if err0 == nil && s0.Compute == body.Compute && !s0.Terminated {
			if _, err := n0.StartCompute(8); err != nil && !errors.Is(err, node.ErrComputeRunning) {
				t.Errorf("second StartCompute on n0: got %v, want ErrComputeRunning", err)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("no termination: n0 %+v, n1 %+v", s0, s1)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// No leader is needed: during the election at start POST /compute is
// accepted. A joining node refuses it with JOINING: it does not know the
// system yet.
func TestComputeWithoutLeader(t *testing.T) {
	tr := transport.NewMemory(0)
	defer tr.Close()
	runNode := func(n *node.Node) *httptest.Server {
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			n.Run(ctx)
		}()
		t.Cleanup(func() {
			cancel()
			<-done
		})
		srv := httptest.NewServer(New(n, slog.New(slog.DiscardHandler),
			transport.NewDelay(tr, slog.New(slog.DiscardHandler))).Handler())
		t.Cleanup(srv.Close)
		return srv
	}

	// n1 asks n0, which never runs, and waits the election timeout for OK.
	n1 := node.New("n1", []string{"n0"}, tr, slog.New(slog.DiscardHandler))
	n1.SetGraph(map[string][]string{"n0": {"n1"}, "n1": {"n0"}})
	srv := runNode(n1)
	if st, err := n1.Status(); err != nil || st.Leader != "" || !st.Electing {
		t.Fatalf("bad test: n1 is not in an election: %+v %v", st, err)
	}
	run(t, srv, []request{{"POST", "/compute?n=8", 200, ""}})

	// n2 joins through n3, which never runs: it keeps waiting for JOIN_ACK.
	n2 := node.New("n2", nil, tr, slog.New(slog.DiscardHandler))
	n2.SetJoin("n3")
	run(t, runNode(n2), []request{{"POST", "/compute?n=8", 409, "JOINING"}})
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
	srv := httptest.NewServer(New(n, slog.New(slog.DiscardHandler), delays).Handler())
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

// A keeper without a complete snapshot answers NO_SNAPSHOT.
func TestLastSnapshotNone(t *testing.T) {
	env := newTestEnv(t) // A is the leader of {A, B}: a keeper
	run(t, env.srv, []request{
		{"GET", "/snapshot/last", 404, "NO_SNAPSHOT"},
	})
}

// lastSnapshotBody is the answer of GET /snapshot/last.
func lastSnapshotBody(t *testing.T, srv *httptest.Server) (int, node.LastSnapshot, string) {
	t.Helper()
	resp, err := srv.Client().Get(srv.URL + "/snapshot/last")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		var body errorBody
		json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, node.LastSnapshot{}, body.Error.Code + ": " + body.Error.Message
	}
	var ls node.LastSnapshot
	if err := json.NewDecoder(resp.Body).Decode(&ls); err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, ls, ""
}

// On Line(n0, n1, n2) the keepers n0 and n1 return the last complete
// snapshot; n2 answers NOT_KEEPER naming the leader. A new computation
// forgets the snapshot: NO_SNAPSHOT.
func TestLastSnapshot(t *testing.T) {
	tr := transport.NewMemory(time.Millisecond)
	defer tr.Close()
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	g := map[string][]string{"n0": {"n1"}, "n1": {"n0", "n2"}, "n2": {"n1"}}
	nodes := make(map[string]*node.Node)
	srvs := make(map[string]*httptest.Server)
	for id, nbs := range g {
		n := node.New(id, nbs, tr, slog.New(slog.DiscardHandler))
		n.SetGraph(g)
		n.SetHeartbeat(10*time.Millisecond, 60*time.Millisecond, 40*time.Millisecond)
		n.SetStepInterval(time.Millisecond)
		nodes[id] = n
		srvs[id] = httptest.NewServer(New(n, slog.New(slog.DiscardHandler), transport.NewDelay(tr, slog.New(slog.DiscardHandler))).Handler())
		defer srvs[id].Close()
		wg.Add(1)
		go func() {
			defer wg.Done()
			n.Run(ctx)
		}()
	}
	waitUntil := func(what string, cond func() bool) {
		t.Helper()
		deadline := time.Now().Add(30 * time.Second)
		for !cond() {
			if time.Now().After(deadline) {
				t.Fatalf("timeout waiting for %s", what)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
	waitUntil("leader n0 everywhere", func() bool {
		for _, n := range nodes {
			if st, err := n.Status(); err != nil || st.Leader != "n0" {
				return false
			}
		}
		return true
	})

	run(t, srvs["n0"], []request{{"GET", "/snapshot/last", 404, "NO_SNAPSHOT"}})
	if code, _, msg := lastSnapshotBody(t, srvs["n2"]); code != 404 || !strings.HasPrefix(msg, "NOT_KEEPER") || !strings.Contains(msg, "n0") {
		t.Errorf("n2: %d %q, want 404 NOT_KEEPER naming n0", code, msg)
	}

	if _, err := nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	id, err := nodes["n0"].StartNextSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"n0", "n1"} {
		var ls node.LastSnapshot
		waitUntil("snapshot on "+k, func() bool {
			code, got, _ := lastSnapshotBody(t, srvs[k])
			ls = got
			return code == 200 && got.ID >= id
		})
		if ls.Report.Total != 92 || ls.Epoch != 0 || len(ls.Nodes) != 3 {
			t.Errorf("%s: %+v, want total 92, epoch 0, 3 nodes", k, ls)
		}
		pending, solutions, inChannels := 0, 0, 0
		for _, p := range ls.Nodes {
			pending += p.Pending
			solutions += p.Solutions
			inChannels += p.InChannels
		}
		if pending+inChannels != ls.Report.Remaining || solutions > ls.Report.Solutions ||
			inChannels != ls.Report.InChannels || ls.Report.Terminated != (ls.Report.Remaining == 0) {
			t.Errorf("%s: nodes %+v do not add up to report %+v", k, ls.Nodes, ls.Report)
		}
	}

	waitUntil("termination", func() bool {
		st, err := nodes["n0"].Status()
		return err == nil && st.Terminated
	})
	if _, err := nodes["n0"].StartCompute(8); err != nil {
		t.Fatal(err)
	}
	run(t, srvs["n0"], []request{{"GET", "/snapshot/last", 404, "NO_SNAPSHOT"}})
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

	s := New(n, slog.New(slog.DiscardHandler), transport.NewDelay(tr, slog.New(slog.DiscardHandler)))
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

// POST /kill cuts the node off, but the API keeps answering; the node
// refuses work until POST /revive.
func TestKillRevive(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/revive", 409, "NOT_KILLED"},
		{"POST", "/kill", 200, ""},
		{"POST", "/kill", 409, "KILLED"},
		{"GET", "/status", 200, ""},
		{"POST", "/compute?n=8", 409, "KILLED"},
		{"POST", "/snapshot", 409, "KILLED"},
		{"POST", "/snapshot?id=5", 409, "KILLED"},
		{"POST", "/join?via=C", 409, "KILLED"},
		{"POST", "/leave", 409, "KILLED"},
	})
	if st := getStatus(t, env.srv); !st.Killed {
		t.Error("status: killed = false after POST /kill")
	}

	// Without via: A was its own leader, so its first former neighbor.
	if got := postRevive(t, env.srv, "/revive"); got != "B" {
		t.Errorf("revive via %q, want B", got)
	}
	st := getStatus(t, env.srv)
	if st.Killed || !st.Joining || len(st.Members) != 1 || len(st.Neighbors) != 0 {
		t.Errorf("after revive: killed %v, joining %v, members %v, neighbors %v, want joining alone",
			st.Killed, st.Joining, st.Members, st.Neighbors)
	}
	run(t, env.srv, []request{
		{"POST", "/revive", 409, "NOT_KILLED"},
		{"POST", "/kill", 200, ""},
	})
	if got := postRevive(t, env.srv, "/revive?via=C"); got != "C" {
		t.Errorf("revive via %q, want C", got)
	}
}

// A killed node that knows no other node needs via.
func TestReviveNoVia(t *testing.T) {
	tr := transport.NewMemory(0)
	defer tr.Close()
	n := node.New("A", nil, tr, slog.New(slog.DiscardHandler))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go n.Run(ctx)
	srv := httptest.NewServer(New(n, slog.New(slog.DiscardHandler), transport.NewDelay(tr, slog.New(slog.DiscardHandler))).Handler())
	defer srv.Close()

	run(t, srv, []request{
		{"POST", "/kill", 200, ""},
		{"POST", "/revive", 400, "BAD_REQUEST"},
		{"POST", "/revive?via=A", 400, "BAD_REQUEST"}, // itself
		{"GET", "/status", 200, ""},
	})
	if st := getStatus(t, srv); !st.Killed {
		t.Error("a failed revive must leave the node killed")
	}
}

// getStatus returns GET /status.
func getStatus(t *testing.T, srv *httptest.Server) statusResponse {
	t.Helper()
	resp, err := srv.Client().Get(srv.URL + "/status")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var st statusResponse
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatal(err)
	}
	return st
}

// postRevive sends POST path, expects 202 {"revived": true} and returns via.
func postRevive(t *testing.T, srv *httptest.Server, path string) string {
	t.Helper()
	resp, err := srv.Client().Post(srv.URL+path, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body struct {
		Revived bool   `json:"revived"`
		Via     string `json:"via"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil || resp.StatusCode != http.StatusAccepted || !body.Revived {
		t.Fatalf("POST %s = %d %+v (%v), want 202 revived", path, resp.StatusCode, body, err)
	}
	return body.Via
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
		// send + recv + jitter must be under 1.5 s.
		{"POST", "/setDelay?send=1500ms", 400, "BAD_REQUEST"},
		{"POST", "/setDelay?send=600ms&recv=600ms&jitter=300ms", 400, "BAD_REQUEST"},
	})

	// A rejected request must not change anything.
	send, recv, jitter := env.api.delays.Delays()
	if send != 0 || recv != 0 || jitter != 0 {
		t.Errorf("delays changed to %v %v %v by a bad request", send, recv, jitter)
	}
}

// Delays just under the CheckDelays limit (1.5 s in total) are taken.
func TestSetDelayLimit(t *testing.T) {
	env := newTestEnv(t)
	run(t, env.srv, []request{
		{"POST", "/setDelay?send=1s", 200, ""},
		{"POST", "/setDelay?send=600ms&recv=400ms&jitter=200ms", 200, ""},
		{"POST", "/setDelay?send=1499ms&recv=0s&jitter=0s", 200, ""},
		{"POST", "/setDelay?send=1500ms", 400, "BAD_REQUEST"},
		{"POST", "/setDelay?send=1s&recv=400ms&jitter=100ms", 400, "BAD_REQUEST"},
	})
	if send, recv, jitter := env.api.delays.Delays(); send != 1499*time.Millisecond || recv != 0 || jitter != 0 {
		t.Errorf("delays = %v %v %v, want 1.499s 0s 0s", send, recv, jitter)
	}
}

// The limit follows the node's timing: with -failure-timeout 10s
// -election-timeout 6s it is 3 s, so delays of 2 s are taken.
func TestSetDelayLimitOtherTiming(t *testing.T) {
	env := newTestEnvTiming(t, node.Timing{Heartbeat: time.Second, FailureTimeout: 10 * time.Second,
		ElectionTimeout: 6 * time.Second})
	run(t, env.srv, []request{
		{"POST", "/setDelay?send=2s&recv=0s&jitter=500ms", 200, ""},
		{"POST", "/setDelay?send=2999ms&jitter=0s", 200, ""},
		{"POST", "/setDelay?send=3s", 400, "BAD_REQUEST"},
	})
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
