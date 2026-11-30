// Command node starts one node of the distributed system.
//
// Usage:
//
//	AMQP_URL=amqp://user:pass@localhost:5672/ node -id A -neighbors B,C [-v] [-compute 8]
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"chandy-lamport-global-snapshot/internal/logging"
	"chandy-lamport-global-snapshot/internal/node"
	"chandy-lamport-global-snapshot/internal/transport"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

// run does the real work of main. It returns an error instead of
// exiting, so that all deferred Close calls run.
func run() error {
	id := flag.String("id", "", "node ID (required)")
	neighborsFlag := flag.String("neighbors", "", "comma-separated neighbor IDs, e.g. B,C")
	verbose := flag.Bool("v", false, "verbose: also log every sent and received message")
	compute := flag.Int("compute", 0, "start computing n-queens for this board size (temporary, until the REST API exists)")
	flag.Parse()

	if *id == "" {
		return errors.New("-id is required")
	}
	neighbors := splitList(*neighborsFlag)

	log, logFile, err := logging.New(*id, *verbose)
	if err != nil {
		return fmt.Errorf("create logger: %w", err)
	}
	defer logFile.Close()

	amqpURL := os.Getenv("AMQP_URL")
	if amqpURL == "" {
		return errors.New("AMQP_URL is not set")
	}
	u, err := url.Parse(amqpURL)
	if err != nil {
		// Do not wrap err: its text contains the URL with the password.
		return errors.New("AMQP_URL is not a valid URL")
	}
	log.Info("connecting to RabbitMQ", "url", u.Redacted())

	tr, err := transport.NewRabbit(amqpURL)
	if err != nil {
		return fmt.Errorf("connect to RabbitMQ: %w", err)
	}
	defer tr.Close()

	// ctx is cancelled on Ctrl+C (SIGINT) or SIGTERM (docker stop).
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	n := node.New(*id, neighbors, tr, log)

	if *compute > 0 {
		// StartCompute waits until the event loop runs it, so it has
		// to be called from its own goroutine, before Run blocks.
		go n.StartCompute(*compute)
	}

	if err := n.Run(ctx); err != nil {
		return fmt.Errorf("run node: %w", err)
	}
	return nil
}

// splitList splits a comma-separated list and drops empty items.
// strings.Split("", ",") returns [""], which would be a neighbor with
// an empty ID; this returns an empty list instead.
func splitList(s string) []string {
	var list []string
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			list = append(list, item)
		}
	}
	return list
}
