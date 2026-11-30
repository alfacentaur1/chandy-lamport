package api

import (
	"chandy-lamport-global-snapshot/internal/node"
	"net/http"
)

// Server serves the REST API of one node.
type Server struct {
	node *node.Node
	stop func() // stops the node, used by POST /kill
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
