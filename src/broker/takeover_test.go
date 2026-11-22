package broker

import (
	"net"
	"testing"
	"time"

	"p3/timber"
)

// Take-over tests: hand-made heartbeats stand in for the controller, so
// each test picks who leads which epoch.

// callAsync sends msg to addr and delivers the reply, or nil if the
// connection fails, on the returned channel.
func callAsync(addr string, msg timber.Message) <-chan timber.Message {
	ch := make(chan timber.Message, 1)
	go func() {
		conn, err := net.Dial("tcp", addr)
		if err != nil {
			ch <- nil
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		if err := timber.WriteMessage(conn, msg); err != nil {
			ch <- nil
			return
		}
		reply, err := timber.ReadMessage(conn)
		if err != nil {
			ch <- nil
			return
		}
		ch <- reply
	}()
	return ch
}

func pub(data string) *timber.Publish {
	return &timber.Publish{Topic: "orders", Data: []byte(data), PublisherID: "pub-1"}
}

// TestCommitWaitsForEpochStart checks the commit rule: records of an older
// epoch on a majority do not commit until the new leader's epoch-start
// record is on a majority too.
func TestCommitWaitsForEpochStart(t *testing.T) {
	c := newCluster(t, 3)
	c.seed(0, rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"))
	c.start(0)                     // leads epoch 1: its epoch-start record is at 2
	heartbeat(t, c.peers[0], 2, 0) // and then epoch 2: its epoch-start record is at 3
	b := c.b[0]

	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lead == nil || b.lead.epoch != 2 || b.lead.start != 3 {
		t.Fatalf("leadership %+v, want epoch 2 starting at 3", b.lead)
	}
	b.stored = []uint64{4, 3, 0} // a majority holds everything up to epoch 1's records
	b.setCommit()
	if b.commit != 0 {
		t.Fatalf("commit moved to %d on records of an older epoch", b.commit)
	}
	b.stored = []uint64{4, 4, 0} // a majority holds epoch 2's epoch-start record
	b.setCommit()
	if b.commit != 4 {
		t.Fatalf("commit at %d, want 4 once the epoch-start record is on a majority", b.commit)
	}
}

// TestStepDownFailsWaitingPublish: a publish waiting for a majority fails
// with NotLeader when a heartbeat names a newer epoch and another leader,
// and later publishes are sent to that leader.
func TestStepDownFailsWaitingPublish(t *testing.T) {
	c := newCluster(t, 3)
	c.start(0) // no follower runs, so nothing commits
	reply := callAsync(c.peers[0], pub("waits"))
	time.Sleep(100 * time.Millisecond) // let the publish be stored and wait

	heartbeat(t, c.peers[0], 2, 1)
	select {
	case r := <-reply:
		if nl, ok := r.(*timber.NotLeader); !ok || nl.LeaderAddr != c.peers[1] {
			t.Fatalf("waiting publish got %T %+v, want NotLeader naming b1", r, r)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("waiting publish got no reply after the leader stepped down")
	}
	if nl, ok := call(t, c.peers[0], pub("later")).(*timber.NotLeader); !ok || nl.LeaderAddr != c.peers[1] {
		t.Fatal("a publish after stepping down was not sent to b1")
	}
}

// TestStepDownOnNewerFollower: a leader whose follower refuses it with a
// newer epoch steps down, but does not take that epoch from the follower:
// only the controller's heartbeat raises the epoch.
func TestStepDownOnNewerFollower(t *testing.T) {
	c := newCluster(t, 3)
	c.start(0)
	c.start(1)
	heartbeat(t, c.peers[1], 2, 2) // b1 moves on; b0 has not heard

	deadline := time.Now().Add(2 * time.Second)
	for {
		b := c.b[0]
		b.mu.Lock()
		lead, epoch := b.lead, b.epoch
		b.mu.Unlock()
		if lead == nil {
			if epoch != 1 {
				t.Fatalf("b0 took epoch %d from a follower", epoch)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("b0 still leads after b1 refused it with a newer epoch")
		}
		time.Sleep(20 * time.Millisecond)
	}
	if _, ok := call(t, c.peers[0], pub("x")).(*timber.NotLeader); !ok {
		t.Fatal("a broker that stepped down accepted a publish")
	}
}

// TestLeadSameEpochAgain: a leader that restarts and is named again for
// the same epoch takes over again, with a second epoch-start record, and
// keeps every record it had.
func TestLeadSameEpochAgain(t *testing.T) {
	c := newCluster(t, 1)
	c.start(0)
	c.publish(t, "orders", "before")
	c.stop(0)
	c.start(0)
	if ack := c.publish(t, "orders", "after"); ack.GlobalPos != 3 || ack.TopicNum != 1 {
		t.Fatalf("ack orders#%d@%d, want orders#1@3", ack.TopicNum, ack.GlobalPos)
	}
	var starts []uint64
	for _, r := range c.readAll(t, 0) {
		if r.Topic == timber.EpochTopic {
			starts = append(starts, r.Epoch)
		}
	}
	if len(starts) != 2 || starts[0] != 1 || starts[1] != 1 {
		t.Fatalf("epoch-start records %v, want two for epoch 1", starts)
	}
}

// TestReservedTopicRefused: the broker closes the connection on a publish
// or a read that names the reserved topic.
func TestReservedTopicRefused(t *testing.T) {
	addr := startLeader(t, time.Second)
	for _, msg := range []timber.Message{
		&timber.Publish{Topic: timber.EpochTopic, Data: []byte("x"), PublisherID: "pub-1"},
		&timber.Read{Positions: map[string]uint64{timber.EpochTopic: 0}},
	} {
		if r := <-callAsync(addr, msg); r != nil {
			t.Errorf("%T naming the reserved topic got %T, want the connection closed", msg, r)
		}
	}
}

// TestReadsWaitForEpochStart: a new leader serves no read, not even of
// records committed before it took over, until its epoch-start record is
// on a majority.
func TestReadsWaitForEpochStart(t *testing.T) {
	c := newCluster(t, 3)
	c.start(0)
	c.start(1)
	c.publish(t, "orders", "r0") // committed in epoch 1
	c.stop(0)
	heartbeat(t, c.peers[1], 2, 1) // b1 leads epoch 2, alone, so nothing commits

	read := &timber.Read{Positions: map[string]uint64{"orders": 0}}
	if got := call(t, c.peers[1], read).(*timber.ReadBatch).Records; len(got) != 0 {
		t.Fatalf("new leader served %d records before its epoch-start record committed", len(got))
	}
	c.start(2)
	heartbeat(t, c.peers[2], 2, 1)
	if got := call(t, c.peers[1], read).(*timber.ReadBatch).Records; len(got) != 1 || string(got[0].Data) != "r0" {
		t.Fatalf("read returned %d records, want r0 once a majority holds the epoch-start record", len(got))
	}
}
