package broker

import (
	"net"
	"reflect"
	"testing"
	"time"

	"p3/storage"
	"p3/timber"
)

// Follower-side tests: a hand-made Heartbeat raises the epoch and is
// saved to disk before the Status reply, a hand-made Append is checked
// against the log before any of it is stored, and a wrong tail is
// truncated so the log ends identical to the leader's. All messages go to
// a lone follower (broker 1 of a 2-broker cluster whose leader never
// starts), so nothing here depends on the leader side.
//
// Epochs 1 and 2 in these tests stand for what the controller would name:
// records of epoch 1 are the fixed leader's, and epoch-2 records are the
// next leader's, checked against a tail an old leader left behind.

// rec builds a record numbered by its position.
func rec(pos, epoch uint64, topic string, num uint64, data string) timber.Record {
	return timber.Record{
		GlobalPos:   pos,
		Epoch:       epoch,
		Topic:       topic,
		TopicNum:    num,
		Data:        []byte(data),
		PublisherID: "p1",
		Seq:         pos,
	}
}

// callFollower sends one message to broker i and returns the reply.
func (c *cluster) callFollower(i int, msg timber.Message) timber.Message {
	c.t.Helper()
	conn, err := net.Dial("tcp", c.peers[i])
	if err != nil {
		c.t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := timber.WriteMessage(conn, msg); err != nil {
		c.t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		c.t.Fatal(err)
	}
	return reply
}

// sendOnly sends msg to broker i without waiting for a reply (for Commit,
// which has none).
func (c *cluster) sendOnly(i int, msg timber.Message) {
	c.t.Helper()
	conn, err := net.Dial("tcp", c.peers[i])
	if err != nil {
		c.t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := timber.WriteMessage(conn, msg); err != nil {
		c.t.Fatal(err)
	}
}

// commitAt returns broker i's commit index.
func (c *cluster) commitAt(i int) uint64 {
	c.b[i].mu.Lock()
	defer c.b[i].mu.Unlock()
	return c.b[i].commit
}

// seed writes recs into broker i's log before it starts, as storage
// tests do, so a test can arrange any log shape it needs.
func (c *cluster) seed(i int, recs ...timber.Record) {
	c.t.Helper()
	l, err := storage.Open(c.dirs[i])
	if err != nil {
		c.t.Fatal(err)
	}
	if err := l.Append(recs); err != nil {
		l.Close()
		c.t.Fatal(err)
	}
	if err := l.Close(); err != nil {
		c.t.Fatal(err)
	}
}

// ackOf type-asserts an AppendAck reply.
func ackOf(msg timber.Message) *timber.AppendAck {
	return msg.(*timber.AppendAck)
}

// TestAppendMatchingBatch: a batch that lines up with our log is stored
// and acked to its end; a resend overlapping stored records checks each
// position, stores only what we lack, and the disk ends holding exactly
// the leader's records.
func TestAppendMatchingBatch(t *testing.T) {
	c := newCluster(t, 2)
	c.start(1)

	appendBatch := func(prev uint64, recs ...timber.Record) *timber.AppendAck {
		return ackOf(c.callFollower(1, &timber.Append{Epoch: 1, PrevEpoch: prev, Records: recs}))
	}

	// A batch from the log's start is stored and acked to its end.
	if ack := appendBatch(0, rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b")); !ack.Match || ack.UpTo != 2 {
		t.Fatalf("first batch acked %+v, want match up to 2", ack)
	}
	// The next batch's PrevEpoch is the epoch of the record just before it.
	if ack := appendBatch(1, rec(2, 1, "payments", 0, "p")); !ack.Match || ack.UpTo != 3 {
		t.Fatalf("second batch acked %+v, want match up to 3", ack)
	}

	// A resend that overlaps stored records checks each one and stores
	// only what we lack.
	if ack := appendBatch(0, rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"),
		rec(2, 1, "payments", 0, "p"), rec(3, 1, "orders", 2, "c")); !ack.Match || ack.UpTo != 4 {
		t.Fatalf("overlap resend acked %+v, want match up to 4", ack)
	}
	want := []timber.Record{
		rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"),
		rec(2, 1, "payments", 0, "p"), rec(3, 1, "orders", 2, "c"),
	}
	if got := c.readAll(t, 1); !reflect.DeepEqual(got, want) {
		t.Fatalf("disk:\n got %+v\nwant %+v", got, want)
	}
}

// TestAppendRefusesGap: a batch starting past our end would leave a
// gap, so it is refused with UpTo: our end and nothing is stored.
func TestAppendRefusesGap(t *testing.T) {
	c := newCluster(t, 2)
	c.start(1)

	ack := ackOf(c.callFollower(1, &timber.Append{Epoch: 1, PrevEpoch: 0,
		Records: []timber.Record{rec(2, 1, "orders", 2, "x"), rec(3, 1, "orders", 3, "y")}}))
	if ack.Match || ack.UpTo != 0 || ack.Epoch != 1 {
		t.Fatalf("gap batch acked %+v, want no match, up to 0", ack)
	}
	if got := c.readAll(t, 1); len(got) != 0 {
		t.Fatalf("gap batch stored %d records, want none", len(got))
	}
}

// TestAppendRefusesWrongPrevEpoch: when the record before the batch has
// another epoch, the batch is refused with the commit hint, nothing
// changes; a resend from the hint repairs the log and ends identical to
// the leader's.
func TestAppendRefusesWrongPrevEpoch(t *testing.T) {
	c := newCluster(t, 2)
	c.seed(1, rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"), rec(2, 1, "orders", 2, "c"))
	c.start(1)
	c.sendOnly(1, &timber.Commit{Epoch: 1, UpTo: 2}) // our commit point: 2
	c.callFollower(1, &timber.Heartbeat{Epoch: 2, Leader: 0})

	// The leader's record before the batch has epoch 2, ours has 1.
	ack := ackOf(c.callFollower(1, &timber.Append{Epoch: 2, PrevEpoch: 2,
		Records: []timber.Record{rec(3, 2, "orders", 3, "d")}}))
	if ack.Match || ack.UpTo != 2 || ack.Epoch != 2 {
		t.Fatalf("PrevEpoch mismatch acked %+v, want no match, up to commit 2", ack)
	}
	if got := c.readAll(t, 1); len(got) != 3 {
		t.Fatalf("refused batch changed the log: %d records, want 3", len(got))
	}

	// A resend from the hint repairs: our record at 2 is a deposed
	// leader's, so it is truncated and the batch stored.
	ack = ackOf(c.callFollower(1, &timber.Append{Epoch: 2, PrevEpoch: 1,
		Records: []timber.Record{rec(2, 2, "orders", 2, "C"), rec(3, 2, "orders", 3, "d")}}))
	if !ack.Match || ack.UpTo != 4 {
		t.Fatalf("repair resend acked %+v, want match up to 4", ack)
	}
	want := []timber.Record{
		rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"),
		rec(2, 2, "orders", 2, "C"), rec(3, 2, "orders", 3, "d"),
	}
	if got := c.readAll(t, 1); !reflect.DeepEqual(got, want) {
		t.Fatalf("after repair:\n got %+v\nwant %+v", got, want)
	}
}

// TestAppendTruncatesLongWrongTail: a follower whose wrong tail is longer
// than the leader's whole log is truncated and ends identical to it.
func TestAppendTruncatesLongWrongTail(t *testing.T) {
	c := newCluster(t, 2)
	c.seed(1, rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"), rec(2, 1, "orders", 2, "c"),
		rec(3, 1, "orders", 3, "x"), rec(4, 1, "orders", 4, "y"), rec(5, 1, "orders", 5, "z"))
	c.start(1)
	c.callFollower(1, &timber.Heartbeat{Epoch: 2, Leader: 0})

	// The leader's log is the four records 0..3, its record at 3 has
	// epoch 2 where ours has 1.
	ack := ackOf(c.callFollower(1, &timber.Append{Epoch: 2, PrevEpoch: 1,
		Records: []timber.Record{rec(3, 2, "orders", 3, "D")}}))
	if !ack.Match || ack.UpTo != 4 || ack.Epoch != 2 {
		t.Fatalf("wrong tail acked %+v, want match up to 4", ack)
	}
	want := []timber.Record{
		rec(0, 1, "orders", 0, "a"), rec(1, 1, "orders", 1, "b"), rec(2, 1, "orders", 2, "c"),
		rec(3, 2, "orders", 3, "D"),
	}
	if got := c.readAll(t, 1); !reflect.DeepEqual(got, want) {
		t.Fatalf("after truncate:\n got %+v\nwant %+v", got, want)
	}
}

// TestAppendRejectsOtherEpochs: an Append from an older epoch is refused
// with our newer epoch, so a replaced leader learns at once it is deposed;
// one from a newer epoch is refused with our older epoch, since only the
// controller's heartbeat may raise the epoch.
func TestAppendRejectsOtherEpochs(t *testing.T) {
	c := newCluster(t, 2)
	c.start(1)

	if _, ok := c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: 0}).(*timber.Status); !ok {
		t.Fatal("heartbeat reply is not a Status")
	}
	ack := ackOf(c.callFollower(1, &timber.Append{Epoch: 2, PrevEpoch: 0,
		Records: []timber.Record{rec(0, 2, "orders", 0, "a")}}))
	if ack.Match || ack.UpTo != 0 || ack.Epoch != 3 {
		t.Fatalf("old-epoch append acked %+v, want no match, epoch 3", ack)
	}
	ack = ackOf(c.callFollower(1, &timber.Append{Epoch: 4, PrevEpoch: 0,
		Records: []timber.Record{rec(0, 4, "orders", 0, "a")}}))
	if ack.Match || ack.Epoch != 3 {
		t.Fatalf("new-epoch append acked %+v, want no match, epoch 3", ack)
	}
	if got := c.readAll(t, 1); len(got) != 0 {
		t.Fatalf("refused appends stored %d records, want none", len(got))
	}
}

// TestCommitRefusesOtherEpochs: a Commit from another epoch is refused
// with our epoch riding an AppendAck; one from our epoch applies. The
// applied Commit has no reply, so a probe Append on the same connection
// acks only after the Commit has been handled.
func TestCommitRefusesOtherEpochs(t *testing.T) {
	c := newCluster(t, 2)
	c.start(1)
	c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: 0})

	ack := ackOf(c.callFollower(1, &timber.Commit{Epoch: 2, UpTo: 5}))
	if ack.Match || ack.Epoch != 3 {
		t.Fatalf("old commit acked %+v, want no match, epoch 3", ack)
	}
	if c.commitAt(1) != 0 {
		t.Fatalf("refused commit moved the index to %d, want 0", c.commitAt(1))
	}
	conn, err := net.Dial("tcp", c.peers[1])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := timber.WriteMessage(conn, &timber.Commit{Epoch: 3, UpTo: 5}); err != nil {
		t.Fatal(err)
	}
	probe := &timber.Append{Epoch: 3, PrevEpoch: 0,
		Records: []timber.Record{rec(0, 3, "orders", 0, "a")}}
	if err := timber.WriteMessage(conn, probe); err != nil {
		t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	if ack := ackOf(reply); !ack.Match || ack.UpTo != 1 {
		t.Fatalf("probe append acked %+v, want match up to 1", ack)
	}
	if c.commitAt(1) != 5 {
		t.Fatalf("commit index %d, want 5", c.commitAt(1))
	}
}

// TestHeartbeatAdoptsAndSaves: the broker saves a newer epoch to disk
// before replying, records the named leader (or NoLeader mid-fencing),
// reports its state for selection, keeps the epoch across a restart, and
// refuses a lower one.
func TestHeartbeatAdoptsAndSaves(t *testing.T) {
	c := newCluster(t, 2)
	c.start(1)

	reply := c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: 2})
	st, ok := reply.(*timber.Status)
	if !ok {
		t.Fatalf("heartbeat reply %T, want Status", reply)
	}
	if st.Epoch != 3 || st.Leader != 2 || st.Len != 0 || st.LastEpoch != 0 {
		t.Fatalf("status = %+v, want epoch 3, leader 2, empty log", st)
	}
	// The current leader's batches are accepted right after the raise.
	if ack := ackOf(c.callFollower(1, &timber.Append{Epoch: 3, PrevEpoch: 0,
		Records: []timber.Record{rec(0, 3, "orders", 0, "a")}})); !ack.Match || ack.UpTo != 1 {
		t.Fatalf("epoch-3 batch acked %+v, want match up to 1", ack)
	}
	// A fencing heartbeat (no leader yet) is recorded, then an appointment.
	if st := c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: timber.NoLeader}).(*timber.Status); st.Leader != timber.NoLeader {
		t.Fatalf("no-leader heartbeat recorded leader %d", st.Leader)
	}
	if st := c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: 2}).(*timber.Status); st.Leader != 2 {
		t.Fatalf("heartbeat recorded leader %d, want 2", st.Leader)
	}
	if st := c.callFollower(1, &timber.Heartbeat{Epoch: 3, Leader: 2}).(*timber.Status); st.Len != 1 || st.LastEpoch != 3 {
		t.Fatalf("status with one record = %+v, want len 1, last epoch 3", st)
	}

	// The epoch is on disk, and survives a restart; a lower one is refused.
	c.stop(1)
	if l, err := storage.Open(c.dirs[1]); err != nil {
		t.Fatal(err)
	} else if e := l.Epoch(); e != 3 {
		t.Fatalf("saved epoch %d, want 3", e)
	} else {
		l.Close()
	}
	c.start(1)
	if st := c.callFollower(1, &timber.Heartbeat{Epoch: 2, Leader: 1}).(*timber.Status); st.Epoch != 3 {
		t.Fatalf("lower epoch moved the broker to %d, want 3", st.Epoch)
	}
}
