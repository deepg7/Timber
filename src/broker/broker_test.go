package broker

import (
	"bytes"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"p3/timber"
)

// startLeader runs a one-broker cluster (the leader alone) in the test and
// returns its address. Its epoch-start record is at position 0, so the
// first publish lands at 1.
func startLeader(t *testing.T, pollTimeout time.Duration) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(0, []string{ln.Addr().String()}, t.TempDir(), pollTimeout, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	go b.Serve(ln)
	t.Cleanup(func() { b.Close() })
	heartbeat(t, ln.Addr().String(), 1, 0)
	return ln.Addr().String()
}

// heartbeat sends the broker at addr the heartbeat the controller would:
// epoch, led by broker leader.
func heartbeat(t *testing.T, addr string, epoch uint64, leader int) *timber.Status {
	t.Helper()
	st, ok := call(t, addr, &timber.Heartbeat{Epoch: epoch, Leader: leader}).(*timber.Status)
	if !ok {
		t.Fatal("heartbeat got no Status")
	}
	return st
}

// call sends one message to addr and returns the reply.
func call(t *testing.T, addr string, msg timber.Message) timber.Message {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := timber.WriteMessage(conn, msg); err != nil {
		t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	return reply
}

func publish(t *testing.T, addr, topic, data string) *timber.PublishAck {
	t.Helper()
	reply := call(t, addr, &timber.Publish{Topic: topic, Data: []byte(data), PublisherID: "pub-1"})
	ack, ok := reply.(*timber.PublishAck)
	if !ok {
		t.Fatalf("publish on %s: got %T, want PublishAck", topic, reply)
	}
	return ack
}

func read(t *testing.T, addr string, positions map[string]uint64, limit int) []timber.Record {
	t.Helper()
	reply := call(t, addr, &timber.Read{Positions: positions, MaxRecords: limit})
	batch, ok := reply.(*timber.ReadBatch)
	if !ok {
		t.Fatalf("read: got %T, want ReadBatch", reply)
	}
	return batch.Records
}

// TestTwoTopics publishes to two topics and reads them back: numbers are
// independent per topic, and one read returns both, merged in global
// order.
func TestTwoTopics(t *testing.T) {
	addr := startLeader(t, time.Second)

	if ack := publish(t, addr, "orders", "a"); ack.TopicNum != 0 || ack.GlobalPos != 1 {
		t.Fatalf("first orders publish acked %s#%d@%d, want orders#0@1", ack.Topic, ack.TopicNum, ack.GlobalPos)
	}
	if ack := publish(t, addr, "payments", "p"); ack.TopicNum != 0 || ack.GlobalPos != 2 {
		t.Fatalf("first payments publish acked %s#%d@%d, want payments#0@2", ack.Topic, ack.TopicNum, ack.GlobalPos)
	}
	if ack := publish(t, addr, "orders", "b"); ack.TopicNum != 1 || ack.GlobalPos != 3 {
		t.Fatalf("second orders publish acked %s#%d@%d, want orders#1@3", ack.Topic, ack.TopicNum, ack.GlobalPos)
	}

	recs := read(t, addr, map[string]uint64{"orders": 0, "payments": 0}, 0)
	want := []struct {
		topic string
		num   uint64
		data  string
	}{{"orders", 0, "a"}, {"payments", 0, "p"}, {"orders", 1, "b"}}
	if len(recs) != len(want) {
		t.Fatalf("read returned %d records, want %d", len(recs), len(want))
	}
	for i, w := range want {
		r := recs[i]
		if r.Topic != w.topic || r.TopicNum != w.num || string(r.Data) != w.data {
			t.Errorf("record %d is %s#%d %q, want %s#%d %q", i, r.Topic, r.TopicNum, r.Data, w.topic, w.num, w.data)
		}
		if got := r.GlobalPos; got != uint64(i)+1 {
			t.Errorf("record %d has global position %d, records are out of order", i, got)
		}
	}
}

// TestMaxRecords caps the batch, and the next read continues where it
// stopped.
func TestMaxRecords(t *testing.T) {
	addr := startLeader(t, time.Second)
	for _, s := range []string{"a", "b", "c"} {
		publish(t, addr, "orders", s)
	}

	recs := read(t, addr, map[string]uint64{"orders": 0}, 2)
	if len(recs) != 2 || string(recs[1].Data) != "b" {
		t.Fatalf("capped read returned %d records, want the first 2", len(recs))
	}

	recs = read(t, addr, map[string]uint64{"orders": 2}, 0)
	if len(recs) != 1 || string(recs[0].Data) != "c" {
		t.Fatalf("read from #2 returned %d records, want just #2", len(recs))
	}
}

// TestLongPollWake parks a read on an empty topic, publishes, and checks
// the read returns within 100 ms of the publish.
func TestLongPollWake(t *testing.T) {
	addr := startLeader(t, 5*time.Second)

	type result struct {
		recs []timber.Record
		err  error
	}
	done := make(chan result, 1)
	go func() {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			done <- result{err: err}
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		if err := timber.WriteMessage(conn, &timber.Read{Positions: map[string]uint64{"orders": 0}}); err != nil {
			done <- result{err: err}
			return
		}
		reply, err := timber.ReadMessage(conn)
		if err != nil {
			done <- result{err: err}
			return
		}
		done <- result{recs: reply.(*timber.ReadBatch).Records}
	}()

	time.Sleep(100 * time.Millisecond) // let the read park on the commit channel
	start := time.Now()
	publish(t, addr, "orders", "wake")
	res := <-done
	if res.err != nil {
		t.Fatalf("long-poll read: %v", res.err)
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("read woke %v after the publish, want within 100 ms", elapsed)
	}
	if len(res.recs) != 1 || string(res.recs[0].Data) != "wake" {
		t.Fatalf("read returned %d records, want the published one", len(res.recs))
	}
}

// TestReadTimeout checks that a read with nothing to return gives up after
// the poll timeout with an empty batch.
func TestReadTimeout(t *testing.T) {
	addr := startLeader(t, 200*time.Millisecond)

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	start := time.Now()
	if err := timber.WriteMessage(conn, &timber.Read{Positions: map[string]uint64{"orders": 0}}); err != nil {
		t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	batch, ok := reply.(*timber.ReadBatch)
	if !ok {
		t.Fatalf("read: got %T, want ReadBatch", reply)
	}
	if len(batch.Records) != 0 {
		t.Fatalf("timed-out read returned %d records, want none", len(batch.Records))
	}
	if elapsed := time.Since(start); elapsed < 150*time.Millisecond {
		t.Fatalf("read returned after %v, want it to wait for the poll timeout", elapsed)
	}
}

// TestNotLeader checks that a follower answers publishes and reads with
// NotLeader: with no address before any heartbeat, and with the leader's
// address once a heartbeat has named it.
func TestNotLeader(t *testing.T) {
	leaderAddr := "127.0.0.1:1" // the leader need not be running for this test
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	follower, err := New(1, []string{leaderAddr, ln.Addr().String()}, t.TempDir(), time.Second, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	go follower.Serve(ln)
	t.Cleanup(func() { follower.Close() })

	for _, want := range []string{"", leaderAddr} {
		if want != "" {
			heartbeat(t, ln.Addr().String(), 1, 0)
		}
		for _, msg := range []timber.Message{
			&timber.Publish{Topic: "orders", Data: []byte("a")},
			&timber.Read{Positions: map[string]uint64{"orders": 0}},
		} {
			reply := call(t, ln.Addr().String(), msg)
			nl, ok := reply.(*timber.NotLeader)
			if !ok {
				t.Fatalf("%T: got %T, want NotLeader", msg, reply)
			}
			if nl.LeaderAddr != want {
				t.Fatalf("NotLeader points at %q, want %q", nl.LeaderAddr, want)
			}
		}
	}
}

// TestRejectsBadPublish checks that an empty topic and an oversized record
// close the connection instead of getting an ack, and that neither consumed
// a position: a good publish right after still acks at @0.
func TestRejectsBadPublish(t *testing.T) {
	addr := startLeader(t, time.Second)

	reject := func(name string, msg *timber.Publish) {
		t.Helper()
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := timber.WriteMessage(conn, msg); err != nil {
			t.Fatal(err)
		}
		if _, err := timber.ReadMessage(conn); err == nil {
			t.Fatalf("%s: broker acked instead of closing the connection", name)
		}
	}
	reject("empty topic", &timber.Publish{Data: []byte("a")})
	reject("oversized record", &timber.Publish{Topic: "orders", Data: bytes.Repeat([]byte("x"), timber.MaxRecordSize+1)})

	if ack := publish(t, addr, "orders", "a"); ack.GlobalPos != 1 {
		t.Fatalf("good publish acked @%d, want @1: a rejected publish consumed a position", ack.GlobalPos)
	}
}

// TestLargeRecordsSpanBatches publishes more full-size records than one
// message can carry. Reads must split them across batches instead of
// building a reply too large to send.
func TestLargeRecordsSpanBatches(t *testing.T) {
	addr := startLeader(t, time.Second)
	const n = 12 // 12 MiB of data is over the 16 MiB message limit as base64
	big := string(bytes.Repeat([]byte("x"), timber.MaxRecordSize))
	for range n {
		publish(t, addr, "big", big)
	}

	var next uint64
	for next < n {
		recs := read(t, addr, map[string]uint64{"big": next}, 0)
		if len(recs) == 0 || len(recs) > maxBatchBytes/timber.MaxRecordSize {
			t.Fatalf("read from big#%d returned %d records, want 1 to %d", next, len(recs), maxBatchBytes/timber.MaxRecordSize)
		}
		for _, r := range recs {
			if r.TopicNum != next {
				t.Fatalf("got big#%d, want big#%d", r.TopicNum, next)
			}
			next++
		}
	}
}

// frame sends msg with header h on conn and returns the reply's header and
// message.
func frame(t *testing.T, conn net.Conn, h timber.Header, msg timber.Message) (timber.Header, timber.Message) {
	t.Helper()
	if err := timber.WriteFrame(conn, h, msg); err != nil {
		t.Fatal(err)
	}
	rh, reply, err := timber.ReadFrame(conn)
	if err != nil {
		t.Fatal(err)
	}
	return rh, reply
}

// TestSkipsRepeatedRequest sends a publish, a copy of it with the same ID,
// and a second publish. The copy must not be stored or answered, and each
// reply must carry its request's ID.
func TestSkipsRepeatedRequest(t *testing.T) {
	addr := startLeader(t, time.Second)
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	first := &timber.Publish{Topic: "orders", Data: []byte("a"), PublisherID: "pub-1", Seq: 0}
	if h, _ := frame(t, conn, timber.Header{ID: 1}, first); h.ID != 1 {
		t.Fatalf("reply to request 1 carries ID %d", h.ID)
	}
	if err := timber.WriteFrame(conn, timber.Header{ID: 1}, first); err != nil {
		t.Fatal(err)
	}
	h, reply := frame(t, conn, timber.Header{ID: 2}, &timber.Publish{Topic: "orders", Data: []byte("b"), PublisherID: "pub-1", Seq: 1})
	if ack, ok := reply.(*timber.PublishAck); !ok || h.ID != 2 || ack.GlobalPos != 2 {
		t.Fatalf("second publish: got ID %d, %+v; want ID 2 and global position 2", h.ID, reply)
	}
	if recs := read(t, addr, map[string]uint64{"orders": 0}, 0); len(recs) != 2 {
		t.Fatalf("log holds %d records, want 2: the copy was stored", len(recs))
	}
}

// TestRepliesFollowFaultRules blocks the link from the broker to one
// sender: that sender gets no reply, and another sender still does.
func TestRepliesFollowFaultRules(t *testing.T) {
	rules := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(rules, []byte(`{"b0->cut":{"block":true}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := New(0, []string{ln.Addr().String()}, t.TempDir(), time.Second, rules, 1)
	if err != nil {
		t.Fatal(err)
	}
	go b.Serve(ln)
	t.Cleanup(func() { b.Close() })
	heartbeat(t, ln.Addr().String(), 1, 0)

	pub := &timber.Publish{Topic: "orders", Data: []byte("a"), PublisherID: "pub-1"}
	for _, from := range []string{"cut", "open"} {
		conn, err := net.Dial("tcp", ln.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		if err := timber.WriteFrame(conn, timber.Header{ID: 1, From: from}, pub); err != nil {
			t.Fatal(err)
		}
		conn.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		_, _, err = timber.ReadFrame(conn)
		if from == "cut" && err == nil {
			t.Error("a reply crossed the blocked link b0->cut")
		}
		if from == "open" && err != nil {
			t.Errorf("no reply on the open link b0->open: %v", err)
		}
	}
}
