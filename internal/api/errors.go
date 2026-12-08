package api

import (
	"errors"
	"net/http"
	"strconv"
	"time"

	"chandy-lamport-global-snapshot/internal/node"
)

// errBadRequest is an error in the request parameters.
type errBadRequest struct {
	msg string
}

func (e errBadRequest) Error() string { return e.msg }

// errNotFound is the error of an unknown endpoint.
var errNotFound = errors.New("no such endpoint")

// errorBody is the JSON shape of every error response:
//
//	{"error": {"code": "SNAPSHOT_RUNNING", "message": "..."}}
//
// NOT_LEADER also carries "leader", the ID of the leader.
type errorBody struct {
	Error errorDetail `json:"error"`
}

type errorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
	Leader  string `json:"leader,omitempty"` // NOT_LEADER: where to send the request
}

// writeErr writes err as a JSON error response. It is the only place
// where errors are mapped to HTTP status codes. Unknown errors become
// 500 with a generic message; the details go only to the log.
func (s *Server) writeErr(w http.ResponseWriter, err error) {
	status, code, msg := http.StatusInternalServerError, "INTERNAL", "internal error"
	leader := ""

	var bad errBadRequest
	var notLeader *node.NotLeaderError
	switch {
	case errors.As(err, &bad):
		status, code, msg = http.StatusBadRequest, "BAD_REQUEST", bad.msg
	case errors.Is(err, node.ErrStopped):
		status, code, msg = http.StatusServiceUnavailable, "NODE_STOPPED", err.Error()
	case errors.Is(err, node.ErrComputeRunning):
		status, code, msg = http.StatusConflict, "COMPUTE_RUNNING", err.Error()
	case errors.Is(err, node.ErrSnapshotRunning):
		status, code, msg = http.StatusConflict, "SNAPSHOT_RUNNING", err.Error()
	case errors.Is(err, node.ErrSnapshotOld):
		status, code, msg = http.StatusConflict, "SNAPSHOT_OLD", err.Error()
	case errors.Is(err, node.ErrAlreadyMember):
		status, code, msg = http.StatusConflict, "ALREADY_MEMBER", err.Error()
	case errors.Is(err, node.ErrLeaving):
		status, code, msg = http.StatusConflict, "LEAVING", err.Error()
	case errors.Is(err, node.ErrKilled):
		status, code, msg = http.StatusConflict, "KILLED", err.Error()
	case errors.Is(err, node.ErrNotKilled):
		status, code, msg = http.StatusConflict, "NOT_KILLED", err.Error()
	case errors.Is(err, node.ErrNoVia):
		status, code, msg = http.StatusBadRequest, "BAD_REQUEST", err.Error()
	case errors.Is(err, node.ErrJoinTimeout):
		status, code, msg = http.StatusGatewayTimeout, "JOIN_TIMEOUT", err.Error()
	case errors.Is(err, node.ErrNoSnapshot):
		status, code, msg = http.StatusNotFound, "NO_SNAPSHOT", err.Error()
	case errors.As(err, &notLeader):
		status, code, msg, leader = http.StatusConflict, "NOT_LEADER", err.Error(), notLeader.Leader
	case errors.Is(err, node.ErrNoLeader):
		status, code, msg = http.StatusConflict, "NO_LEADER", err.Error()
	case errors.Is(err, node.ErrNotKeeper):
		status, code, msg = http.StatusNotFound, "NOT_KEEPER", err.Error() // names the leader
	case errors.Is(err, errNotFound):
		status, code, msg = http.StatusNotFound, "NOT_FOUND", err.Error()
	default:
		s.log.Error("API internal error", "lc", s.node.Clock(), "err", err)
	}

	writeJSON(w, status, errorBody{Error: errorDetail{Code: code, Message: msg, Leader: leader}})
}

// intParam returns the query parameter name as a positive integer.
func intParam(r *http.Request, name string) (int, error) {
	v, err := strconv.Atoi(r.URL.Query().Get(name))
	if err != nil || v < 1 {
		return 0, errBadRequest{"query parameter " + name + " must be a positive integer"}
	}
	return v, nil
}

// durationParam returns the query parameter name as a non-negative
// duration such as "200ms". If the parameter is missing, it returns def.
func durationParam(r *http.Request, name string, def time.Duration) (time.Duration, error) {
	v := r.URL.Query().Get(name)
	if v == "" {
		return def, nil
	}
	d, err := time.ParseDuration(v)
	if err != nil || d < 0 {
		return 0, errBadRequest{"query parameter " + name + " must be a non-negative duration, e.g. 200ms"}
	}
	return d, nil
}
