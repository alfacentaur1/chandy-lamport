// Package api exposes a REST interface to control one node.
package api

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"time"

	"chandy-lamport-global-snapshot/internal/node"
)

// Delayer reads and changes the message delays of the node's transport.
// transport.DelayTransport implements it; both methods are safe to call
// from any goroutine.
type Delayer interface {
	Delays() (send, recv, jitter time.Duration)
	SetDelays(send, recv, jitter time.Duration)
}

// Server serves the REST API of one node.
type Server struct {
	node   *node.Node   // node on which are operations called
	log    *slog.Logger // request log and internal errors
	delays Delayer      // message delays, used by /setDelay and /status

	joinTimeout time.Duration // how long POST /join waits; tests make it shorter
}

// New returns a Server for n.
func New(n *node.Node, log *slog.Logger, delays Delayer) *Server {
	return &Server{node: n, log: log, delays: delays, joinTimeout: node.JoinTimeout}
}

// route is one endpoint: "METHOD /path" and its handler.
type route struct {
	pattern string
	handler http.HandlerFunc
}

// routes returns every endpoint of the API. docs/openapi.yaml describes
// the same ones (TestOpenAPIRoutes).
func (s *Server) routes() []route {
	return []route{
		// Node state.
		{"GET /status", s.status},

		// Computation. /startWork is the name the assignment's FAQ uses.
		{"POST /compute", s.compute},
		{"POST /startWork", s.compute},

		// Snapshot.
		{"POST /snapshot", s.snapshot},
		{"GET /snapshot/last", s.lastSnapshot},

		// Testing concurrent situations.
		{"POST /setDelay", s.setDelay},

		// Topology.
		{"POST /join", s.join},
		{"POST /leave", s.leave},

		// Simulated crash and return.
		{"POST /kill", s.kill},
		{"POST /revive", s.revive},
	}
}

// Handler returns the HTTP handler with all routes, wrapped in the
// logging and panic-recovery middleware.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	for _, r := range s.routes() {
		mux.HandleFunc(r.pattern, r.handler)
	}
	// Everything else, registered last.
	mux.HandleFunc("/", s.notFound)

	return s.middleware(mux)
}

// delaysJSON is the JSON form of the delays, e.g. {"send": "200ms", ...}.
type delaysJSON struct {
	Send   string `json:"send"`
	Recv   string `json:"recv"`
	Jitter string `json:"jitter"`
}

// currentDelays returns the delays in their JSON form.
func (s *Server) currentDelays() delaysJSON {
	send, recv, jitter := s.delays.Delays()
	return delaysJSON{Send: send.String(), Recv: recv.String(), Jitter: jitter.String()}
}

// statusResponse is the node status plus the transport delays.
type statusResponse struct {
	node.Status
	Delays delaysJSON `json:"delays"`
}

// status returns the current state of the node.
//
//	GET /status
func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	st, err := s.node.Status()
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{Status: st, Delays: s.currentDelays()})
}

// compute starts the n-queens computation on this node. Any node can
// start one; it spreads to the others by itself (COMPUTE_START). The
// answer carries the computation's ID, the Lamport timestamp of its start.
//
//	POST /compute?n=8
//	POST /startWork?n=8 (the same)
func (s *Server) compute(w http.ResponseWriter, r *http.Request) {
	size, err := intParam(r, "n")
	if err != nil {
		s.writeErr(w, err)
		return
	}
	c, err := s.node.StartCompute(size)
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"started": true, "n": size, "compute": c})
}

// snapshot starts a Chandy-Lamport snapshot with this node as the
// initiator. Without id the node picks the next free ID.
//
//	POST /snapshot
//	POST /snapshot?id=3
func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	var id int
	var err error
	if r.URL.Query().Has("id") {
		if id, err = intParam(r, "id"); err == nil {
			err = s.node.StartSnapshot(id)
		}
	} else {
		id, err = s.node.StartNextSnapshot()
	}
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"started": true, "snapshot": id})
}

// lastSnapshot returns the last complete snapshot, with its evaluation
// and every node's part. Only the keepers (leader and successor) have
// it; another node answers NOT_KEEPER with the leader's ID.
//
//	GET /snapshot/last
func (s *Server) lastSnapshot(w http.ResponseWriter, r *http.Request) {
	ls, err := s.node.LastSnapshot()
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, ls)
}

// setDelay changes the delays of sending and receiving messages, to
// create concurrent situations (messages in channels during a snapshot).
// A missing parameter keeps its current value. send + recv + jitter must
// stay under the limit of the node's timing (Timing.CheckDelays: 1.5 s
// with the default timeouts).
//
//	POST /setDelay?send=200ms&recv=100ms&jitter=50ms
func (s *Server) setDelay(w http.ResponseWriter, r *http.Request) {
	oldSend, oldRecv, oldJitter := s.delays.Delays()

	send, err := durationParam(r, "send", oldSend)
	if err != nil {
		s.writeErr(w, err)
		return
	}
	recv, err := durationParam(r, "recv", oldRecv)
	if err != nil {
		s.writeErr(w, err)
		return
	}
	jitter, err := durationParam(r, "jitter", oldJitter)
	if err != nil {
		s.writeErr(w, err)
		return
	}

	if err := s.node.Timing().CheckDelays(send, recv, jitter); err != nil {
		s.writeErr(w, errBadRequest{err.Error()})
		return
	}

	s.delays.SetDelays(send, recv, jitter)
	s.log.Info("DELAY_SET", "lc", s.node.Clock(),
		"oldSend", oldSend, "oldRecv", oldRecv, "oldJitter", oldJitter,
		"send", send, "recv", recv, "jitter", jitter)
	writeJSON(w, http.StatusOK, s.currentDelays())
}

// join connects this lone node to a running system through the node
// via. It answers when the leader has accepted the node (JOIN_ACK).
//
//	POST /join?via=10.0.0.5:8081
func (s *Server) join(w http.ResponseWriter, r *http.Request) {
	via := r.URL.Query().Get("via")
	if via == "" {
		s.writeErr(w, errBadRequest{"query parameter via is required"})
		return
	}
	if err := s.node.Join(via, s.joinTimeout); err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"joined": true, "via": via})
}

// leave starts leaving the system gracefully: the node hands its work
// to a neighbor, tells the leader and then stops by itself.
//
//	POST /leave
func (s *Server) leave(w http.ResponseWriter, r *http.Request) {
	if err := s.node.Leave(); err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"leaving": true})
}

// kill cuts the node off from the other nodes, without telling anyone
// (simulated crash). The process and this API keep running, so
// /revive can bring it back.
//
//	POST /kill
func (s *Server) kill(w http.ResponseWriter, r *http.Request) {
	if err := s.node.Kill(); err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"killed": true})
}

// revive brings a killed node back like a restarted process: it purges
// its queue (the messages there were for the old incarnation), consumes
// again, starts a new incarnation (new Msg.Inc, numbers from 1), clears
// its state and joins the system again through via, or without via
// through the last leader it knew, else its first former neighbor. It
// does not wait for the join.
//
//	POST /revive
//	POST /revive?via=10.0.0.5:8081
func (s *Server) revive(w http.ResponseWriter, r *http.Request) {
	via, err := s.node.Revive(r.URL.Query().Get("via"))
	if err != nil {
		s.writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"revived": true, "via": via})
}

// notFound answers requests to unknown paths.
func (s *Server) notFound(w http.ResponseWriter, r *http.Request) {
	s.writeErr(w, errNotFound)
}

// writeJSON writes v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
