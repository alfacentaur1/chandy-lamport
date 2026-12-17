package transport

// Integration tests of the RabbitMQ transport. They need a broker and
// run only when AMQP_URL is set (one URL or the brokers of a cluster,
// separated by commas; AMQP_QUEUE_TYPE as for the programs), otherwise
// they are skipped. scripts/test_rabbit.sh runs them with .env. Every
// test uses its own queues and deletes them at the end.

import (
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// rabbitConfig returns the configuration from the environment, or skips
// the test without AMQP_URL.
func rabbitConfig(t *testing.T) RabbitConfig {
	t.Helper()
	if os.Getenv("AMQP_URL") == "" {
		t.Skip("AMQP_URL not set: no RabbitMQ to test against (scripts/test_rabbit.sh)")
	}
	cfg, _, err := RabbitConfigFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

var queueSeq atomic.Int64

// testIDs returns n node IDs unique to this test run; their queues are
// deleted when the test ends.
func testIDs(t *testing.T, cfg RabbitConfig, n int) []string {
	t.Helper()
	base := fmt.Sprintf("itest-%d-%d", time.Now().UnixNano(), queueSeq.Add(1))
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s-%c", base, 'a'+i)
	}
	t.Cleanup(func() { deleteQueues(t, cfg.URLs, ids) })
	return ids
}

// deleteQueues deletes the queues of ids through the first broker that answers.
func deleteQueues(t *testing.T, urls []string, ids []string) {
	for _, u := range urls {
		conn, err := amqp.Dial(u)
		if err != nil {
			continue
		}
		defer conn.Close()
		ch, err := conn.Channel()
		if err != nil {
			continue
		}
		for _, id := range ids {
			if _, err := ch.QueueDelete(QueueName(id), false, false, false); err != nil {
				t.Logf("delete queue %s: %v", QueueName(id), err)
				if ch, err = conn.Channel(); err != nil { // an error closes the channel
					return
				}
			}
		}
		return
	}
}

// newTestRabbit connects with cfg and closes the transport at the end.
func newTestRabbit(t *testing.T, cfg RabbitConfig) *Rabbit {
	t.Helper()
	r, err := NewRabbit(cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

// queued returns how many messages wait in the queue of id (ready, not
// delivered to a consumer), asked on a connection of its own.
func queued(t *testing.T, cfg RabbitConfig, id string) int {
	t.Helper()
	conn, err := amqp.Dial(cfg.URLs[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclarePassive(QueueName(id), true, false, false, false, nil)
	if err != nil {
		t.Fatalf("queue %s: %v", QueueName(id), err)
	}
	return q.Messages
}

// waitQueued waits until the queue of id holds want messages.
func waitQueued(t *testing.T, cfg RabbitConfig, id string, want int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		got := queued(t, cfg, id)
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue %s holds %d messages, want %d", QueueName(id), got, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// expectClocks reads len(want) messages from in and checks their Clock
// values in this order.
func expectClocks(t *testing.T, in <-chan Msg, want []int) {
	t.Helper()
	for _, w := range want {
		select {
		case m := <-in:
			if m.Clock != w {
				t.Fatalf("got message %d, want %d", m.Clock, w)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for message %d", w)
		}
	}
}

// expectClocksAfterBreak is expectClocks after a broken connection: a
// message handed over just before the break may come again (its ack was
// lost), so copies of messages up to lastSeen are skipped. The node
// drops such copies by Seq (TestRabbitDuplicateHandledOnce).
func expectClocksAfterBreak(t *testing.T, in <-chan Msg, lastSeen int, want []int) {
	t.Helper()
	for _, w := range want {
		for {
			select {
			case m := <-in:
				if m.Clock <= lastSeen {
					continue // a copy of a message received before the break
				}
				if m.Clock != w {
					t.Fatalf("got message %d, want %d", m.Clock, w)
				}
			case <-time.After(10 * time.Second):
				t.Fatalf("timeout waiting for message %d", w)
			}
			break
		}
	}
}

// expectNothing checks that no message arrives for a while.
func expectNothing(t *testing.T, in <-chan Msg) {
	t.Helper()
	select {
	case m := <-in:
		t.Fatalf("unexpected message %+v", m)
	case <-time.After(300 * time.Millisecond):
	}
}

// Messages arrive in the order they were sent, with every field.
func TestRabbitSendReceive(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	r := newTestRabbit(t, cfg)
	in, err := r.Consume(ids[1])
	if err != nil {
		t.Fatal(err)
	}

	const count = 200
	for i := range count {
		m := Msg{From: ids[0], Type: TypeTask, Clock: i, Inc: 7, Seq: uint64(i + 1),
			Compute: Compute{Clock: 3, Node: ids[0], N: 8}, Boards: [][]int{{i % 8}}}
		if err := r.Send(ids[1], m); err != nil {
			t.Fatal(err)
		}
	}
	for i := range count {
		select {
		case m := <-in:
			if m.Clock != i || m.Seq != uint64(i+1) || m.Inc != 7 || m.Compute.N != 8 || m.Boards[0][0] != i%8 {
				t.Fatalf("message %d: got %+v", i, m)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("timeout waiting for message %d", i)
		}
	}
}

// Publisher confirms: when Send returns, the broker has the message. The
// queue of a node that does not consume holds every message at once.
func TestRabbitPublisherConfirms(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	r := newTestRabbit(t, cfg)

	for i := range 25 {
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i}); err != nil {
			t.Fatal(err)
		}
	}
	if got := queued(t, cfg, ids[1]); got != 25 {
		t.Errorf("queue holds %d messages right after 25 confirmed sends, want 25", got)
	}
}

// StopConsuming leaves new messages in the queue, and the ones handed
// out but not acknowledged go back to it. Purge empties the queue;
// Consume again receives only what comes after.
func TestRabbitStopConsumingPurge(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	r := newTestRabbit(t, cfg)
	in, err := r.Consume(ids[1])
	if err != nil {
		t.Fatal(err)
	}

	// Nobody reads in: the broker sends some ahead (prefetch), unacked.
	for i := range 5 {
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i}); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if err := r.StopConsuming(ids[1]); err != nil {
		t.Fatal(err)
	}
	waitQueued(t, cfg, ids[1], 5) // all back in the queue
	for i := 5; i < 8; i++ {
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i}); err != nil {
			t.Fatal(err)
		}
	}
	waitQueued(t, cfg, ids[1], 8) // nothing taken while stopped
	expectNothing(t, in)

	if err := r.Purge(ids[1]); err != nil {
		t.Fatal(err)
	}
	waitQueued(t, cfg, ids[1], 0)
	again, err := r.Consume(ids[1])
	if err != nil || again != in {
		t.Fatalf("Consume again: %v, same channel %v", err, again == in)
	}
	if err := r.Send(ids[1], Msg{From: ids[0], Clock: 99}); err != nil {
		t.Fatal(err)
	}
	expectClocks(t, in, []int{99})
}

// A broker in the list that does not answer is skipped.
func TestRabbitSkipsDeadBroker(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	cfg.URLs = append([]string{"amqp://guest:guest@127.0.0.1:1/"}, cfg.URLs...) // nothing listens on port 1
	r := newTestRabbit(t, cfg)
	r.mu.Lock()
	next := r.next
	r.mu.Unlock()
	if next == 0 {
		t.Errorf("connected to broker %d, the dead one", next+1)
	}
	in, err := r.Consume(ids[1])
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Send(ids[1], Msg{From: ids[0], Clock: 1}); err != nil {
		t.Fatal(err)
	}
	expectClocks(t, in, []int{1})
}

// breakConnection closes the transport's connection from outside, as a
// failed broker or network would.
func breakConnection(r *Rabbit) {
	r.mu.Lock()
	conn := r.conn
	r.mu.Unlock()
	conn.Close()
}

// When the connection breaks, the transport reconnects to the next
// broker of the list, resumes consuming, and the messages sent
// meanwhile wait in the outgoing buffer and arrive in order, none lost.
func TestRabbitReconnectBufferFlush(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	if len(cfg.URLs) == 1 {
		cfg.URLs = append(cfg.URLs, cfg.URLs[0]) // one broker: "the next" is the same one
	}
	r := newTestRabbit(t, cfg)
	in, err := r.Consume(ids[1])
	if err != nil {
		t.Fatal(err)
	}
	r.mu.Lock()
	before := r.next
	r.mu.Unlock()

	for i := range 5 {
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i}); err != nil {
			t.Fatal(err)
		}
	}
	expectClocks(t, in, []int{0, 1, 2, 3, 4})

	breakConnection(r)
	deadline := time.Now().Add(5 * time.Second)
	for r.Connected(ids[1]) {
		if time.Now().After(deadline) {
			t.Fatal("still connected after the connection was closed")
		}
		time.Sleep(time.Millisecond)
	}
	for i := 5; i < 30; i++ { // while disconnected: buffered
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i}); err != nil {
			t.Fatalf("Send while disconnected: %v, want it buffered", err)
		}
	}
	r.mu.Lock()
	buffered := len(r.pending)
	r.mu.Unlock()
	if buffered == 0 && !r.Connected(ids[1]) {
		t.Error("nothing in the outgoing buffer while disconnected")
	}

	want := make([]int, 0, 25)
	for i := 5; i < 30; i++ {
		want = append(want, i)
	}
	expectClocksAfterBreak(t, in, 4, want) // flushed after the reconnect, in order
	r.mu.Lock()
	after, pending := r.next, len(r.pending)
	r.mu.Unlock()
	if after == before {
		t.Errorf("reconnected to broker %d again, want the next one", after+1)
	}
	if pending != 0 {
		t.Errorf("%d messages left in the outgoing buffer", pending)
	}
}

// Messages delivered to the consumer but not acknowledged when the
// connection breaks come again after the reconnect, none lost, in
// order, with the same Inc and Seq. (A message handed over just as the
// connection broke comes twice; the node drops the copy:
// TestRabbitDuplicateHandledOnce in internal/node.)
func TestRabbitRedeliveryAfterBreak(t *testing.T) {
	cfg := rabbitConfig(t)
	ids := testIDs(t, cfg, 2)
	r := newTestRabbit(t, cfg)
	in, err := r.Consume(ids[1])
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if err := r.Send(ids[1], Msg{From: ids[0], Clock: i, Inc: 1, Seq: uint64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	// Nobody reads: the broker has delivered them to the consumer
	// (prefetch), unacknowledged. Breaking the connection returns them.
	time.Sleep(300 * time.Millisecond)
	breakConnection(r)

	// In order and none lost: every Seq is at most one more than the
	// highest so far (a smaller one is a copy).
	var seqs []uint64
	var top uint64
	for top < 3 {
		select {
		case m := <-in:
			if m.Inc != 1 {
				t.Fatalf("message %+v lost its Inc", m)
			}
			seqs = append(seqs, m.Seq)
			if m.Seq > top+1 {
				t.Fatalf("after the reconnect got Seq %v: one skipped", seqs)
			}
			top = max(top, m.Seq)
		case <-time.After(10 * time.Second):
			t.Fatalf("got Seq %v, want 1, 2, 3", seqs)
		}
	}
	expectNothing(t, in)
}

// ParseURLs splits the list and drops empty parts.
func TestParseURLs(t *testing.T) {
	got := ParseURLs(" amqp://a/ ,, amqp://b/,")
	if strings.Join(got, "|") != "amqp://a/|amqp://b/" {
		t.Errorf("ParseURLs = %q", got)
	}
}
