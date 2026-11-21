package controller

import (
	"net"
	"sync"
	"testing"
	"time"

	"p3/timber"
)

const (
	detect   = 100 * time.Millisecond
	interval = 10 * time.Millisecond
)

// fakeBroker answers heartbeats the way a broker does: it takes any newer
// epoch, records the leader named for its epoch, and replies with a
// Status describing a log of the given length and last-record epoch.
type fakeBroker struct {
	addr string

	mu     sync.Mutex
	status timber.Status
	silent bool          // reads heartbeats but never answers, like a frozen broker
	header timber.Header // of the last heartbeat
}

func newFake(t *testing.T, length, lastEpoch uint64) *fakeBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	f := &fakeBroker{
		addr:   ln.Addr().String(),
		status: timber.Status{Leader: timber.NoLeader, Len: length, LastEpoch: lastEpoch},
	}
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go f.serve(conn)
		}
	}()
	return f
}

func (f *fakeBroker) serve(conn net.Conn) {
	defer conn.Close()
	for {
		h, msg, err := timber.ReadFrame(conn)
		if err != nil {
			return
		}
		hb, ok := msg.(*timber.Heartbeat)
		if !ok {
			return
		}
		f.mu.Lock()
		if hb.Epoch > f.status.Epoch {
			f.status.Epoch, f.status.Leader = hb.Epoch, timber.NoLeader
		}
		if hb.Epoch == f.status.Epoch {
			f.status.Leader = hb.Leader
		}
		f.header = h
		reply, silent := f.status, f.silent
		f.mu.Unlock()
		if !silent {
			if err := timber.WriteMessage(conn, &reply); err != nil {
				return
			}
		}
	}
}

func (f *fakeBroker) setSilent(silent bool) {
	f.mu.Lock()
	f.silent = silent
	f.mu.Unlock()
}

// view returns the epoch and leader the broker has heard.
func (f *fakeBroker) view() (uint64, int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.status.Epoch, f.status.Leader
}

func addrs(fakes ...*fakeBroker) []string {
	var out []string
	for _, f := range fakes {
		out = append(out, f.addr)
	}
	return out
}

// start runs a controller over peers with its state in dir, and returns it
// with a function that stops it and waits for Run to return.
func start(t *testing.T, peers []string, dir string) (*Controller, func()) {
	t.Helper()
	c, err := New(peers, dir, detect, interval, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- c.Run() }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			c.Close()
			if err := <-done; err != nil {
				t.Errorf("Run: %v", err)
			}
		})
	}
	t.Cleanup(stop)
	return c, stop
}

// waitFor polls cond until it holds, failing the test after a few seconds.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(interval)
	}
}

func waitLeader(t *testing.T, c *Controller, epoch uint64, leader int) {
	t.Helper()
	waitFor(t, "the controller to name a leader", func() bool {
		e, l := c.State()
		return e == epoch && l == leader
	})
}

func TestChoose(t *testing.T) {
	st := func(epoch, length, lastEpoch uint64) *timber.Status {
		return &timber.Status{Epoch: epoch, Leader: timber.NoLeader, Len: length, LastEpoch: lastEpoch}
	}
	cases := []struct {
		name   string
		latest []*timber.Status
		best   int
		votes  int
	}{
		{"one vote", []*timber.Status{st(2, 5, 1), nil, st(1, 9, 1)}, 0, 1},
		{"newest last record beats longer log", []*timber.Status{st(2, 9, 1), st(2, 3, 2), nil}, 1, 2},
		{"same last record: longer log wins", []*timber.Status{st(2, 3, 1), st(2, 4, 1), st(2, 2, 1)}, 1, 3},
		{"full tie: lowest ID wins", []*timber.Status{nil, st(2, 4, 1), st(2, 4, 1)}, 1, 2},
		{"a broker on another epoch is not a candidate", []*timber.Status{st(1, 9, 1), st(2, 1, 1), st(2, 1, 1)}, 1, 2},
		{"nobody on the epoch", []*timber.Status{st(1, 1, 1), nil, nil}, timber.NoLeader, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if best, votes := choose(tc.latest, 2); best != tc.best || votes != tc.votes {
				t.Fatalf("choose = %d, %d votes; want %d, %d votes", best, votes, tc.best, tc.votes)
			}
		})
	}
}

func TestNewClusterGetsLeader(t *testing.T) {
	fakes := []*fakeBroker{newFake(t, 0, 0), newFake(t, 0, 0), newFake(t, 0, 0)}
	c, _ := start(t, addrs(fakes...), t.TempDir())

	waitLeader(t, c, 1, 0)
	waitFor(t, "every broker to hear the leader", func() bool {
		for _, f := range fakes {
			if e, l := f.view(); e != 1 || l != 0 {
				return false
			}
		}
		return true
	})
	fakes[1].mu.Lock()
	h := fakes[1].header
	fakes[1].mu.Unlock()
	if h.From != "c" || h.ID == 0 {
		t.Errorf("heartbeat header = %+v, want From c and a request ID", h)
	}
}

func TestPicksMostUpToDate(t *testing.T) {
	// b0 has the longest log, but b2's last record is from a newer epoch.
	fakes := []*fakeBroker{newFake(t, 9, 1), newFake(t, 3, 2), newFake(t, 4, 2)}
	c, _ := start(t, addrs(fakes...), t.TempDir())
	waitLeader(t, c, 1, 2)
}

func TestNoLeaderWithoutMajority(t *testing.T) {
	fakes := []*fakeBroker{newFake(t, 0, 0), newFake(t, 0, 0), newFake(t, 0, 0)}
	fakes[1].setSilent(true)
	fakes[2].setSilent(true)
	c, _ := start(t, addrs(fakes...), t.TempDir())

	time.Sleep(3 * detect)
	if e, l := c.State(); e != 1 || l != timber.NoLeader {
		t.Fatalf("with one broker answering: epoch %d, leader %d; want 1, none", e, l)
	}
	fakes[2].setSilent(false)
	waitLeader(t, c, 1, 0)
}

func TestQuietLeaderReplaced(t *testing.T) {
	fakes := []*fakeBroker{newFake(t, 0, 0), newFake(t, 0, 0), newFake(t, 0, 0)}
	c, _ := start(t, addrs(fakes...), t.TempDir())
	waitLeader(t, c, 1, 0)

	quiet := time.Now()
	fakes[0].setSilent(true)
	waitLeader(t, c, 2, 1)
	// The last Status from b0 came at most one interval before it went
	// quiet, so it cannot be replaced sooner than detect minus that.
	if took := time.Since(quiet); took < detect-interval || took > detect+20*interval {
		t.Errorf("leader replaced after %v, want about %v", took, detect)
	}
	waitFor(t, "b0 to hear the new epoch", func() bool {
		e, l := fakes[0].view()
		return e == 2 && l == 1
	})
}

func TestRestartKeepsSavedLeader(t *testing.T) {
	fakes := []*fakeBroker{newFake(t, 0, 0), newFake(t, 0, 0), newFake(t, 0, 0)}
	peers, dir := addrs(fakes...), t.TempDir()
	c, stop := start(t, peers, dir)
	waitLeader(t, c, 1, 0)
	stop()

	c, stop = start(t, peers, dir)
	if e, l := c.State(); e != 1 || l != 0 {
		t.Fatalf("after restart: epoch %d, leader %d; want 1, b0", e, l)
	}
	time.Sleep(3 * detect)
	if e, l := c.State(); e != 1 || l != 0 {
		t.Fatalf("a healthy leader was replaced: epoch %d, leader %d", e, l)
	}

	// The next failure moves on to epoch 2, and so does a restart after it.
	fakes[0].setSilent(true)
	waitLeader(t, c, 2, 1)
	stop()
	c, _ = start(t, peers, dir)
	if e, l := c.State(); e != 2 || l != 1 {
		t.Fatalf("after second restart: epoch %d, leader %d; want 2, b1", e, l)
	}
}

func TestRestartBeforeChoosingStartsNewEpoch(t *testing.T) {
	// A controller that saved epoch 3 and stopped before choosing its
	// leader. No broker can have heard a leader for epoch 3, so the next
	// controller uses epoch 4.
	dir := t.TempDir()
	if err := (&Controller{dir: dir}).save(state{3, timber.NoLeader}); err != nil {
		t.Fatal(err)
	}
	fakes := []*fakeBroker{newFake(t, 0, 0), newFake(t, 0, 0), newFake(t, 0, 0)}
	c, _ := start(t, addrs(fakes...), dir)
	if e, l := c.State(); e != 4 || l != timber.NoLeader {
		t.Fatalf("after restart: epoch %d, leader %d; want 4, none", e, l)
	}
	waitLeader(t, c, 4, 0)
}
