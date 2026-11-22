package broker

import (
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"testing"
	"time"

	"p3/storage"
	"p3/timber"
)

// cluster is an in-process cluster of n brokers on 127.0.0.1:0 with one
// data dir each. Brokers start serving only when started; their listeners
// exist from the start, so a late starter keeps its address.
type cluster struct {
	t     *testing.T
	peers []string
	dirs  []string
	l     []net.Listener
	b     []*Broker
	stops []*sync.Once // closes b[i] once, whether from stop(i) or cleanup
}

func newCluster(t *testing.T, n int) *cluster {
	t.Helper()
	c := &cluster{t: t}
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.l = append(c.l, ln)
		c.peers = append(c.peers, ln.Addr().String())
		c.dirs = append(c.dirs, t.TempDir())
		t.Cleanup(func() { ln.Close() })
	}
	c.b = make([]*Broker, n)
	c.stops = make([]*sync.Once, n)
	return c
}

// start runs broker i and sends it the heartbeat the controller would:
// epoch 1, led by broker 0. Broker 0's epoch-start record is at position 0.
func (c *cluster) start(i int) {
	c.t.Helper()
	if c.b[i] != nil {
		return
	}
	b, err := New(i, c.peers, c.dirs[i], time.Second, "", 0)
	if err != nil {
		c.t.Fatal(err)
	}
	c.b[i] = b
	stop := &sync.Once{}
	c.stops[i] = stop
	go b.Serve(c.l[i])
	c.t.Cleanup(func() { stop.Do(func() { b.Close() }) })
	heartbeat(c.t, c.peers[i], 1, 0)
}

// stop stops broker i and frees its port, so a later start(i) brings a
// fresh broker up on the same address and data dir, the way a crashed
// broker returns.
func (c *cluster) stop(i int) {
	c.t.Helper()
	c.stops[i].Do(func() { c.b[i].Close() })
	c.l[i].Close()
	ln, err := net.Listen("tcp", c.peers[i]) // rebind the same address
	if err != nil {
		c.t.Fatal(err)
	}
	c.l[i] = ln
	c.b[i] = nil
}

// publish sends one publish to the leader and returns its ack.
func (c *cluster) publish(t *testing.T, topic, data string) *timber.PublishAck {
	t.Helper()
	conn, err := net.Dial("tcp", c.peers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := timber.WriteMessage(conn, &timber.Publish{Topic: topic, Data: []byte(data), PublisherID: "pub-1"}); err != nil {
		t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	return reply.(*timber.PublishAck)
}

// readAll returns broker i's log as it is on disk.
func (c *cluster) readAll(t *testing.T, i int) []timber.Record {
	t.Helper()
	recs, err := storage.ReadAll(c.dirs[i])
	if err != nil {
		t.Fatal(err)
	}
	return recs
}

// waitSame polls until every running broker's log matches the leader's.
// On failure it names each broker and its first differing record, so a
// regression points at the bug instead of just timing out.
func (c *cluster) waitSame(t *testing.T, within time.Duration) {
	t.Helper()
	want := c.readAll(t, 0)
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		same := true
		for i := range c.b {
			if c.b[i] == nil {
				continue
			}
			got := c.readAll(t, i)
			if reflect.DeepEqual(want, got) {
				continue
			}
			same = false
			for k := range got {
				if k >= len(want) || !reflect.DeepEqual(want[k], got[k]) {
					t.Logf("b%d is at %d records; first difference at #%d: want %+v, got %+v",
						i, len(got), k, want[k], got[k])
					break
				}
			}
		}
		if same {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("broker logs did not converge within %v", within)
}

// TestReplicationNeedsMajority: with every follower down, a publish gets
// no ack; once one follower is up (a majority of 3), it does. The publish
// that timed out still commits retroactively once the follower acks.
func TestReplicationNeedsMajority(t *testing.T) {
	c := newCluster(t, 3)
	c.start(0)

	conn, err := net.Dial("tcp", c.peers[0])
	if err != nil {
		t.Fatal(err)
	}
	conn.SetDeadline(time.Now().Add(time.Second))
	if err := timber.WriteMessage(conn, &timber.Publish{Topic: "orders", Data: []byte("r0"), PublisherID: "pub-1"}); err != nil {
		t.Fatal(err)
	}
	_, err = timber.ReadMessage(conn)
	var netErr net.Error
	if !errors.As(err, &netErr) || !netErr.Timeout() {
		t.Fatalf("publish with no majority: got %v, want a deadline timeout", err)
	}
	conn.Close()

	c.start(1) // majority: leader + one follower
	if ack := c.publish(t, "orders", "r1"); ack.GlobalPos != 2 || ack.TopicNum != 1 {
		t.Fatalf("ack %s#%d@%d, want orders#1@2", ack.Topic, ack.TopicNum, ack.GlobalPos)
	}
	conn, err = net.Dial("tcp", c.peers[0])
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(2 * time.Second))
	if err := timber.WriteMessage(conn, &timber.Read{Positions: map[string]uint64{"orders": 0}}); err != nil {
		t.Fatal(err)
	}
	reply, err := timber.ReadMessage(conn)
	if err != nil {
		t.Fatal(err)
	}
	if got := reply.(*timber.ReadBatch).Records; len(got) != 2 || string(got[0].Data) != "r0" {
		t.Fatalf("read returned %d records, want r0 (committed retroactively) and r1", len(got))
	}
}

// TestLogsIdenticalAfterLoad replicates a mixed-topic load and checks all
// three brokers end with identical logs.
func TestLogsIdenticalAfterLoad(t *testing.T) {
	c := newCluster(t, 3)
	for i := range 3 {
		c.start(i)
	}
	for k := range 25 {
		topic := []string{"orders", "payments", "events"}[k%3]
		if ack := c.publish(t, topic, fmt.Sprintf("rec-%d", k)); ack.GlobalPos != uint64(k)+1 {
			t.Fatalf("publish %d acked @%d", k, ack.GlobalPos)
		}
	}
	c.waitSame(t, 5*time.Second)
	if got := c.readAll(t, 0); len(got) != 26 {
		t.Fatalf("leader log has %d records, want 26: 25 publishes and the epoch-start record", len(got))
	}
}

// TestEmptyDirFollowerCatchesUp starts a follower with an empty data dir
// after a load has already been replicated elsewhere and checks it catches
// up to an identical copy.
func TestEmptyDirFollowerCatchesUp(t *testing.T) {
	c := newCluster(t, 3)
	c.start(0)
	c.start(1)
	for k := range 15 {
		c.publish(t, "orders", fmt.Sprintf("rec-%d", k))
	}
	c.waitSame(t, 5*time.Second)

	c.dirs[2] = c.t.TempDir() // brand-new, empty: a wiped data dir
	c.start(2)
	c.waitSame(t, 5*time.Second)
}

// TestSingleBrokerStillWorks: with one broker, the majority is the leader
// alone, so publishes commit immediately.
func TestSingleBrokerStillWorks(t *testing.T) {
	c := newCluster(t, 1)
	c.start(0)
	if ack := c.publish(t, "orders", "only"); ack.GlobalPos != 1 || ack.TopicNum != 0 {
		t.Fatalf("ack %s#%d@%d, want orders#0@1", ack.Topic, ack.TopicNum, ack.GlobalPos)
	}
	c.waitSame(t, time.Second)
}
