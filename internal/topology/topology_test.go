package topology

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// ids returns n IDs: n0, n1, ...
func ids(n int) []string {
	list := make([]string, n)
	for i := range list {
		list[i] = "n" + strconv.Itoa(i)
	}
	return list
}

func TestGenerators(t *testing.T) {
	tests := []struct {
		name  string
		g     Graph
		nodes int
		edges int
	}{
		{"single", Single("a"), 1, 0},
		{"pair", Pair("a", "b"), 2, 1},
		{"line 1", Line(ids(1)), 1, 0},
		{"line 5", Line(ids(5)), 5, 4},
		{"ring 1", Ring(ids(1)), 1, 0},
		{"ring 2", Ring(ids(2)), 2, 1},
		{"ring 3", Ring(ids(3)), 3, 3},
		{"ring 5", Ring(ids(5)), 5, 5},
		{"mesh 1", FullMesh(ids(1)), 1, 0},
		{"mesh 5", FullMesh(ids(5)), 5, 10},
		{"tree 7 binary", Tree(ids(7), 2), 7, 6},
		{"tree 10 ternary", Tree(ids(10), 3), 10, 9},
		{"tree 4 unary", Tree(ids(4), 1), 4, 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := Validate(tt.g); err != nil {
				t.Fatalf("Validate: %v", err)
			}
			if len(tt.g) != tt.nodes {
				t.Errorf("nodes = %d, want %d", len(tt.g), tt.nodes)
			}
			if got := Edges(tt.g); got != tt.edges {
				t.Errorf("Edges = %d, want %d", got, tt.edges)
			}
		})
	}
}

func TestTreeShape(t *testing.T) {
	g := Tree(ids(7), 2)
	// n0 is the root with children n1, n2; n1 has n3, n4; n2 has n5, n6.
	want := map[string]int{"n0": 2, "n1": 3, "n2": 3, "n3": 1, "n4": 1, "n5": 1, "n6": 1}
	for id, deg := range want {
		if len(g[id]) != deg {
			t.Errorf("degree of %s = %d, want %d (neighbors %v)", id, len(g[id]), deg, g[id])
		}
	}
}

func TestValidateErrors(t *testing.T) {
	tests := []struct {
		name string
		g    Graph
		want string // part of the error message
	}{
		{"empty", Graph{}, "no nodes"},
		{"not symmetric", Graph{"a": {"b"}, "b": {}}, "not symmetric"},
		{"self loop", Graph{"a": {"a"}}, "itself"},
		{"unknown neighbor", Graph{"a": {"x"}}, "not a node"},
		{"duplicate", Graph{"a": {"b", "b"}, "b": {"a"}}, "twice"},
		{"not connected", Graph{"a": {"b"}, "b": {"a"}, "c": {}}, "not connected"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := Validate(tt.g)
			if err == nil {
				t.Fatal("Validate returned nil")
			}
			if !strings.Contains(err.Error(), tt.want) {
				t.Errorf("error %q does not contain %q", err, tt.want)
			}
		})
	}
}

func TestLoad(t *testing.T) {
	dir := t.TempDir()

	good := filepath.Join(dir, "good.json")
	os.WriteFile(good, []byte(`{"a": ["b"], "b": ["a"]}`), 0o644)
	g, err := Load(good)
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if Edges(g) != 1 {
		t.Errorf("Edges = %d, want 1", Edges(g))
	}

	bad := filepath.Join(dir, "bad.json")
	os.WriteFile(bad, []byte(`{"a": ["b"], "b": []}`), 0o644)
	if _, err := Load(bad); err == nil {
		t.Error("Load of a non-symmetric graph returned nil error")
	}

	if _, err := Load(filepath.Join(dir, "missing.json")); err == nil {
		t.Error("Load of a missing file returned nil error")
	}
}
