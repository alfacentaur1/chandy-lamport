// Command gentopo writes a topology as JSON, so topology files do not
// have to be written by hand.
//
// Usage:
//
//	gentopo -type ring -n 5 [-k 2] [-host 127.0.0.1] [-base-port 8081] [-o ring5.json]
//
// Types: single, pair, line, ring, mesh, tree (k-ary, -k children per node).
// Node IDs are host:port with ports base-port, base-port+1, ...
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"

	"chandy-lamport-global-snapshot/internal/topology"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run parses the flags, builds the graph and writes it.
func run() error {
	typ := flag.String("type", "ring", "single, pair, line, ring, mesh or tree")
	n := flag.Int("n", 5, "number of nodes (ignored for single and pair)")
	k := flag.Int("k", 2, "children per node for -type tree")
	host := flag.String("host", "127.0.0.1", "host part of the node IDs")
	basePort := flag.Int("base-port", 8081, "port of the first node")
	out := flag.String("o", "", "output file (default: stdout)")
	flag.Parse()

	switch *typ {
	case "single":
		*n = 1
	case "pair":
		*n = 2
	}
	if *n < 1 {
		return fmt.Errorf("-n must be at least 1")
	}

	ids := make([]string, *n)
	for i := range ids {
		ids[i] = net.JoinHostPort(*host, strconv.Itoa(*basePort+i))
	}

	var g topology.Graph
	switch *typ {
	case "single":
		g = topology.Single(ids[0])
	case "pair":
		g = topology.Pair(ids[0], ids[1])
	case "line":
		g = topology.Line(ids)
	case "ring":
		g = topology.Ring(ids)
	case "mesh":
		g = topology.FullMesh(ids)
	case "tree":
		g = topology.Tree(ids, *k)
	default:
		return fmt.Errorf("unknown -type %q", *typ)
	}
	if err := topology.Validate(g); err != nil {
		return fmt.Errorf("generated graph is invalid: %w", err)
	}

	data, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	data = append(data, '\n')

	if *out == "" {
		_, err = os.Stdout.Write(data)
		return err
	}
	if err := os.WriteFile(*out, data, 0o644); err != nil {
		return fmt.Errorf("write %s: %w", *out, err)
	}
	return nil
}
