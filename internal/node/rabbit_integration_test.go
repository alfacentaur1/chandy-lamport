package node

// Integration test with RabbitMQ: runs only when AMQP_URL is set
// (scripts/test_rabbit.sh), otherwise it is skipped.

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"

	"chandy-lamport-global-snapshot/internal/transport"
)

// A message that RabbitMQ delivers twice (its acknowledgement was lost)
// carries the same Inc and Seq both times; the node handles it once.
func TestRabbitDuplicateHandledOnce(t *testing.T) {
	if os.Getenv("AMQP_URL") == "" {
		t.Skip("AMQP_URL not set: no RabbitMQ to test against (scripts/test_rabbit.sh)")
	}
	cfg, _, err := transport.RabbitConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	base := fmt.Sprintf("itest-%d", time.Now().UnixNano())
	sender, receiver := base+"-a", base+"-b"
	t.Cleanup(func() {
		conn, err := amqp.Dial(cfg.URLs[0])
		if err != nil {
			return
		}
		defer conn.Close()
		if ch, err := conn.Channel(); err == nil {
			ch.QueueDelete(transport.QueueName(receiver), false, false, false)
			ch.QueueDelete(transport.QueueName(sender), false, false, false)
		}
	})

	rx, err := transport.NewRabbit(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer rx.Close()
	n := New(receiver, []string{sender}, rx, slog.New(slog.DiscardHandler))
	n.SetStepInterval(time.Hour) // never processes a board: Pending counts what arrived
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		n.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	tx, err := transport.NewRabbit(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Close()
	m := transport.Msg{From: sender, Type: transport.TypeTask, Inc: 42, Seq: 1, N: 8, Boards: [][]int{{0}, {1}}}
	for range 2 { // the same message twice, as after a lost ack
		if err := tx.Send(receiver, m); err != nil {
			t.Fatal(err)
		}
	}
	m.Seq, m.Boards = 2, [][]int{{2}}
	if err := tx.Send(receiver, m); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(10 * time.Second)
	for {
		st, err := n.Status()
		if err != nil {
			t.Fatal(err)
		}
		if st.Pending == 3 {
			break
		}
		if st.Pending > 3 || time.Now().After(deadline) {
			t.Fatalf("Pending = %d, want 3 (2 boards once, then 1)", st.Pending)
		}
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(300 * time.Millisecond)
	if st, _ := n.Status(); st.Pending != 3 {
		t.Errorf("Pending = %d later, want 3", st.Pending)
	}
}
