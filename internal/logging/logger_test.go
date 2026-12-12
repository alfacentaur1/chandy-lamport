package logging

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The log file goes to the given directory, named after the ID with ':'
// replaced, and it is created if missing.
func TestNewWritesToDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shared", "logs")
	log, f, err := New(dir, "192.168.64.2:8082", false)
	if err != nil {
		t.Fatal(err)
	}
	log.Info("START", "lc", 1)
	f.Close()
	data, err := os.ReadFile(filepath.Join(dir, "192.168.64.2_8082.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "msg=START node=192.168.64.2:8082 lc=1") {
		t.Errorf("log file holds %q", data)
	}
}

func TestDirFromEnv(t *testing.T) {
	t.Setenv("LOG_DIR", "")
	if got := DirFromEnv(); got != DefaultDir {
		t.Errorf("without LOG_DIR: %q, want %q", got, DefaultDir)
	}
	t.Setenv("LOG_DIR", "/mnt/chandy-logs")
	if got := DirFromEnv(); got != "/mnt/chandy-logs" {
		t.Errorf("with LOG_DIR: %q", got)
	}
}
