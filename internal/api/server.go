// Package api exposes a REST interface to control one node.
package api

import (
	"encoding/json"
	"net/http"
	"strconv"

	"chandy-lamport-global-snapshot/internal/node"
)

// Server serves the REST API of one node.
type Server struct {
	node *node.Node // node on which are operations called
	stop func()     // stops the node, used by POST /kill
}

// New returns a Server for n. stop is called by POST /kill.
func New(n *node.Node, stop func()) *Server {
	return &Server{node: n, stop: stop}
}

// Handler returns the HTTP handler with all routes.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	// Node state.
	mux.HandleFunc("GET /status", s.status)

	// Computation.
	mux.HandleFunc("POST /compute", s.compute)

	// Snapshot.
	mux.HandleFunc("POST /snapshot", s.snapshot)
	mux.HandleFunc("GET /snapshot/last", s.lastSnapshot) // TODO

	// Testing concurrent situations.
	mux.HandleFunc("POST /delay", s.delay) // TODO

	// Topology.
	mux.HandleFunc("POST /join", s.join)   // TODO
	mux.HandleFunc("POST /leave", s.leave) // TODO
	mux.HandleFunc("POST /kill", s.kill)

	return mux
}

// status returns the current state of the node.
//
//	GET /status
func (s *Server) status(w http.ResponseWriter, r *http.Request) {
	st, ok := s.node.Status()
	if !ok {
		writeError(w, http.StatusServiceUnavailable, "node stopped")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

// compute starts the n-queens computation on this node.
//
//	POST /compute?n=8
func (s *Server) compute(w http.ResponseWriter, r *http.Request) {
	size, err := strconv.Atoi(r.URL.Query().Get("n"))
	if err != nil || size < 1 {
		writeError(w, http.StatusBadRequest, "query parameter n must be a positive integer")
		return
	}
	if !s.node.StartCompute(size) {
		writeError(w, http.StatusConflict, "computation not started")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"started": true, "n": size})
}

// snapshot starts a Chandy-Lamport snapshot with this node as the initiator.
//
//	POST /snapshot?id=3
//
// The id parameter is temporary; later the ID will come from the
// node's Lamport clock.
func (s *Server) snapshot(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.Atoi(r.URL.Query().Get("id"))
	if err != nil || id < 1 {
		writeError(w, http.StatusBadRequest, "query parameter id must be a positive integer")
		return
	}
	if !s.node.StartSnapshot(id) {
		writeError(w, http.StatusConflict, "snapshot not started (one is running, or id is not new)")
		return
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"started": true, "snapshot": id})
}

// lastSnapshot returns this node's part of the last finished snapshot.
//
//	GET /snapshot/last
//
// TODO: keep the last SnapshotResult in the node (set in checkDone)
// and return it here.
func (s *Server) lastSnapshot(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotImplemented, "not implemented yet")
}

// delay sets an artificial delay for sending and receiving messages,
// to create concurrent situations (messages in channels during a snapshot).
//
//	POST /delay?send=200ms&recv=100ms
//
// TODO: parse with time.ParseDuration, store in the node through Do,
// sleep before send / before handle.
func (s *Server) delay(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotImplemented, "not implemented yet")
}

// join connects this node to the system through an existing node.
//
//	POST /join?via=10.0.0.5:8081
//
// TODO: send CONNECT to the given node, add it as a neighbor,
// connect to one more of its neighbors.
func (s *Server) join(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotImplemented, "not implemented yet")
}

// leave disconnects this node gracefully: hands its pending boards to
// a neighbor and tells the neighbors to reconnect among themselves.
//
//	POST /leave
//
// TODO: wait for a running snapshot, send TASK with Pending to a
// neighbor, send LEAVE with the neighbor list, then stop.
func (s *Server) leave(w http.ResponseWriter, r *http.Request) {
	writeError(w, http.StatusNotImplemented, "not implemented yet")
}

// kill stops the node at once, without telling anyone (simulated crash).
//
//	POST /kill
func (s *Server) kill(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"killed": true})
	go s.stop() // after the response is sent
}

// writeJSON writes v as a JSON response with the given status code.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError writes {"error": msg} with the given status code.
func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
