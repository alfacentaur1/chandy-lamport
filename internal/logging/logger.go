package logging

import (
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
)

// LogDir is the directory where per-node log files are written.
const LogDir = "logs"

// New returns a logger for the node with the given ID. Every line is
// written both to stdout and to logs/<id>.log and carries the node ID.
// With verbose set, debug lines are included as well.
//
// The returned io.Closer closes the log file; call it when the node
// stops.
func New(id string, verbose bool) (*slog.Logger, io.Closer, error) {
	if err := os.MkdirAll(LogDir, 0o755); err != nil {
		return nil, nil, fmt.Errorf("create log dir: %w", err)
	}

	// IDs look like "10.0.0.5:8081"; ':' is not allowed in file
	// names on Windows.
	name := strings.ReplaceAll(id, ":", "_") + ".log"
	path := filepath.Join(LogDir, name)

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
