package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// DefaultDir is the directory for the log files unless LOG_DIR or the
// programs' -log-dir flag says otherwise.
const DefaultDir = "logs"

// DirFromEnv returns LOG_DIR, or DefaultDir if it is not set. The
// programs use it as the default of -log-dir.
func DirFromEnv() string {
	if d := os.Getenv("LOG_DIR"); d != "" {
		return d
	}
	return DefaultDir
}

// New returns a logger for the node with the given ID. Every line is
// written both to stdout and to <dir>/<id>.log and carries the node ID.
// With verbose set, debug lines are included as well.
//
// Every node writes its own file, so dir can be a folder shared by
// several machines (e.g. a UTM shared directory): the scripts then see
// the logs of all nodes in one place.
//
// The returned io.Closer closes the log file; call it when the node
// stops.
func New(dir, id string, verbose bool) (*slog.Logger, io.Closer, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create log dir: %w", err)
	}

	// IDs look like "10.0.0.5:8081"; ':' is not allowed in file
	// names on Windows.
	name := strings.ReplaceAll(id, ":", "_") + ".log"
	path := filepath.Join(dir, name)

	f, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("open log file: %w", err)
	}

	level := slog.LevelInfo
	if verbose {
		level = slog.LevelDebug
	}

	h := slog.NewTextHandler(io.MultiWriter(os.Stdout, f), &slog.HandlerOptions{
		Level: level,
	})

	return slog.New(h).With("node", id), f, nil
}
