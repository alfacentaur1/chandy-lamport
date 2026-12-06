package api

import (
	"fmt"
	"net/http"
	"time"
)

// statusRecorder remembers the status code written by a handler.
type statusRecorder struct {
	http.ResponseWriter
	status int
	wrote  bool
}

// WriteHeader records the status code and passes it on.
func (r *statusRecorder) WriteHeader(code int) {
	if !r.wrote {
		r.status = code
		r.wrote = true
	}
	r.ResponseWriter.WriteHeader(code)
}

// Write marks the response as started (with 200 if no status was set).
func (r *statusRecorder) Write(b []byte) (int, error) {
	r.wrote = true
	return r.ResponseWriter.Write(b)
}

// middleware logs every request and turns a panic in a handler into
// a 500 response, so one bad request does not stop the server.
func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}

		defer func() {
			if p := recover(); p != nil {
				s.log.Error("API panic", "lc", s.node.Clock(), "method", r.Method, "path", r.URL.Path, "panic", p)
				if !rec.wrote { // otherwise the response is already half sent
					s.writeErr(rec, fmt.Errorf("panic: %v", p))
				}
			}
			s.log.Info("API request", "lc", s.node.Clock(), "method", r.Method, "path", r.URL.RequestURI(),
				"status", rec.status, "duration", time.Since(start))
		}()

		next.ServeHTTP(rec, r)
	})
}
