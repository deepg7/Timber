package harness

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"testing"
	"time"

	"p3/client"
	"p3/timber"
)

// publisher returns a client pointed at the cluster's brokers.
func publisher(h *Harness) *client.Client {
	h.t.Helper()
	c, err := client.New(h.peers, client.Options{
		RequestTimeout: 2 * time.Second,
		PollTimeout:    pollTimeout,
		Deadline:       5 * time.Second,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close() })
	return c
}

func publish(t *testing.T, c *client.Client, topic, data string) timber.PublishAck {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ack, err := c.Publish(ctx, topic, []byte(data))
	if err != nil {
		t.Fatalf("publish %q: %v", data, err)
	}
	return ack
}

// TestKillRestart crashes a follower and brings it back: the dead broker
// refuses connections, publishes keep being acked by the remaining
// majority, the restarted broker serves again, and all three logs
// converge to identical copies. This is the -short smoke test.
func TestKillRestart(t *testing.T) {
	h := Start(t, 3, 1)
	c := publisher(h)

	publish(t, c, "orders", "before")
	h.Kill(1)
	if conn, err := net.Dial("tcp", h.peers[1]); err == nil {
		conn.Close()
		t.Fatal("killed broker 1 still accepts connections")
	}
	publish(t, c, "orders", "during") // leader + follower 2 still commit
	h.Restart(1)
	publish(t, c, "orders", "after")

	logs := h.FinalLogs(5 * time.Second)
	for i := range logs[1:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after restart", 1+i)
		}
	}
	if len(logs[0]) != 3 {
		t.Fatalf("leader log has %d records, want 3", len(logs[0]))
	}
}

// TestFreezeThaw freezes the leader: a publish inside the freeze gets no
// reply within a second, and after the thaw publishes work again.
func TestFreezeThaw(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, 2)
	c := publisher(h)

	h.Freeze(0)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, err := c.Publish(ctx, "orders", []byte("frozen"))
	cancel()
	if err == nil {
		t.Fatal("publish to a frozen leader got a reply within 1 s")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish to frozen leader: got %v, want a deadline timeout", err)
	}

	h.Thaw(0)
	ack := publish(t, c, "orders", "thawed")
	if ack.TopicNum != 1 {
		t.Fatalf("post-thaw publish acked orders#%d, want #1: the frozen publish consumed a number", ack.TopicNum)
	}
}

// TestTearTail crashes a follower, tears its log tail, and restarts it:
// recovery drops the torn record, the broker comes back with the same
// number of records as before the tear, and the cluster converges.
func TestTearTail(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, 3)
	c := publisher(h)
	for k := range 5 {
		publish(t, c, "orders", fmt.Sprintf("rec-%d", k))
	}

	h.Kill(2)
	h.TearTail(2)
	h.Restart(2)

	logs := h.FinalLogs(5 * time.Second)
	if len(logs[2]) != 5 {
		t.Fatalf("torn broker recovered with %d records, want the 5 complete ones", len(logs[2]))
	}
	for i := range logs[2:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after a torn tail", 1+i)
		}
	}
}
