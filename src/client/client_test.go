package client

import (
	"context"
	"errors"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"p3/faultnet"
	"p3/timber"
)

// fakeBroker answers each request with whatever handle returns. A nil
// reply hangs up without answering, like a broker that crashed mid-request.
// It returns the broker's address.
func fakeBroker(t *testing.T, handle func(timber.Message) timber.Message) string {
	t.Helper()
	return fakeBrokerCopies(t, 1, handle)
}

// fakeBrokerCopies is fakeBroker sending each reply copies times, like a
// link that duplicates every reply.
func fakeBrokerCopies(t *testing.T, copies int, handle func(timber.Message) timber.Message) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				for {
					h, req, err := timber.ReadFrame(conn)
					if err != nil {
						return
					}
					resp := handle(req)
					if resp == nil {
						return
					}
					for range copies {
						if err := timber.WriteFrame(conn, timber.Header{ID: h.ID}, resp); err != nil {
							return
						}
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// deadAddr returns an address where nothing is listening.
func deadAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// publishLog collects the publishes a fake leader receives.
type publishLog struct {
	mu   sync.Mutex
	reqs []timber.Publish
}

func (l *publishLog) add(p *timber.Publish) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.reqs = append(l.reqs, *p)
	return len(l.reqs)
}

func (l *publishLog) get() []timber.Publish {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]timber.Publish(nil), l.reqs...)
}

// leader acks every publish with the next global position.
func leader(log *publishLog) func(timber.Message) timber.Message {
	return func(m timber.Message) timber.Message {
		p := m.(*timber.Publish)
		n := log.add(p)
		return &timber.PublishAck{Topic: p.Topic, TopicNum: uint64(n - 1), GlobalPos: uint64(n - 1)}
	}
}

func newClient(t *testing.T, brokers []string, opts Options) *Client {
	t.Helper()
	c, err := New(brokers, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func TestPublishFollowsRedirect(t *testing.T) {
	var log publishLog
	leaderAddr := fakeBroker(t, leader(&log))
	var redirects atomic.Int32 // requests that reached the follower
	follower := fakeBroker(t, func(timber.Message) timber.Message {
		redirects.Add(1)
		return &timber.NotLeader{LeaderAddr: leaderAddr}
	})
	// The next broker in the list. A client that follows the redirect
	// never asks it.
	var skipped atomic.Int32
	next := fakeBroker(t, func(timber.Message) timber.Message {
		skipped.Add(1)
		return &timber.NotLeader{LeaderAddr: leaderAddr}
	})

	c := newClient(t, []string{follower, next, leaderAddr}, Options{})
	for want := range uint64(2) {
		ack, err := c.Publish(context.Background(), "orders", []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		if ack.TopicNum != want {
			t.Errorf("ack = %+v, want orders#%d", ack, want)
		}
	}

	// Once redirected, the client stays with the leader.
	if n := redirects.Load(); n != 1 {
		t.Errorf("follower got %d requests, want 1", n)
	}
	if n := skipped.Load(); n != 0 {
		t.Errorf("the next broker in the list got %d requests, want 0: the client did not follow the redirect", n)
	}
	got := log.get()
	if len(got) != 2 {
		t.Fatalf("leader got %d publishes, want 2", len(got))
	}
	for i, p := range got {
		if p.PublisherID != c.ID() || p.Seq != uint64(i) {
			t.Errorf("publish %d has ID %s/%d, want %s/%d", i, p.PublisherID, p.Seq, c.ID(), i)
		}
	}
}

func TestPublishSkipsDeadBroker(t *testing.T) {
	var log publishLog
	c := newClient(t, []string{deadAddr(t), fakeBroker(t, leader(&log))}, Options{})
	if _, err := c.Publish(context.Background(), "orders", []byte("x")); err != nil {
		t.Fatal(err)
	}
}

// TestRetrySendsSameRecord has the leader hang up on the first attempt, as
// if it crashed before acking. The retry must carry the same record ID, so
// a duplicate is detectable.
func TestRetrySendsSameRecord(t *testing.T) {
	var log publishLog
	ack := leader(&log)
	addr := fakeBroker(t, func(m timber.Message) timber.Message {
		if len(log.get()) == 0 {
			log.add(m.(*timber.Publish))
			return nil // hang up
		}
		return ack(m)
	})

	var resends []uint64
	c := newClient(t, []string{addr}, Options{OnResend: func(seq uint64) { resends = append(resends, seq) }})
	if _, err := c.Publish(context.Background(), "orders", []byte("x")); err != nil {
		t.Fatal(err)
	}
	got := log.get()
	if len(got) != 2 || !reflect.DeepEqual(got[0], got[1]) {
		t.Fatalf("leader got %+v, want the same publish twice", got)
	}
	if !reflect.DeepEqual(resends, []uint64{0}) {
		t.Errorf("OnResend calls = %v, want one for Seq 0", resends)
	}
}

func TestPublishGivesUpAtDeadline(t *testing.T) {
	c := newClient(t, []string{deadAddr(t), deadAddr(t)}, Options{Deadline: 200 * time.Millisecond})
	start := time.Now()
	if _, err := c.Publish(context.Background(), "orders", []byte("x")); err == nil {
		t.Fatal("expected an error with every broker down")
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Errorf("gave up after %v, want about 200ms", took)
	}
}

func TestPublishRejectsBadInput(t *testing.T) {
	c := newClient(t, []string{deadAddr(t)}, Options{})
	if _, err := c.Publish(context.Background(), "", []byte("x")); err == nil {
		t.Error("empty topic: expected error")
	}
	if _, err := c.Publish(context.Background(), timber.EpochTopic, []byte("x")); err == nil {
		t.Error("reserved topic: expected error")
	}
	if _, err := c.Publish(context.Background(), "orders", make([]byte, timber.MaxRecordSize+1)); err == nil {
		t.Error("oversize record: expected error")
	}
}

// readServer serves reads from a fixed log, and remembers the positions
// of the last read it got. With nothing to return it replies with an empty
// batch at once, as a broker does when its poll times out.
type readServer struct {
	mu   sync.Mutex
	log  []timber.Record
	last map[string]uint64
}

func (s *readServer) handle(m timber.Message) timber.Message {
	s.mu.Lock()
	defer s.mu.Unlock()
	req := m.(*timber.Read)
	s.last = req.Positions
	var out []timber.Record
	for _, r := range s.log {
		if from, ok := req.Positions[r.Topic]; ok && r.TopicNum >= from {
			out = append(out, r)
		}
	}
	return &timber.ReadBatch{Records: out}
}

func (s *readServer) lastPositions() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.last
}

func TestReaderSaveAndResume(t *testing.T) {
	srv := &readServer{log: []timber.Record{
		{GlobalPos: 0, Topic: "orders", TopicNum: 0, Data: []byte("o0")},
		{GlobalPos: 1, Topic: "payments", TopicNum: 0, Data: []byte("p0")},
		{GlobalPos: 2, Topic: "orders", TopicNum: 1, Data: []byte("o1")},
	}}
	c := newClient(t, []string{fakeBroker(t, srv.handle)}, Options{})
	ctx := context.Background()

	// Replay both topics from #0.
	r := c.NewReader(map[string]uint64{"orders": 0, "payments": 0})
	defer r.Close()
	got, err := r.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, srv.log) {
		t.Fatalf("Next = %+v, want the whole log", got)
	}
	want := map[string]uint64{"orders": 2, "payments": 1}
	if !reflect.DeepEqual(r.Positions(), want) {
		t.Fatalf("positions = %v, want %v", r.Positions(), want)
	}

	path := filepath.Join(t.TempDir(), "positions.json")
	if err := r.SavePosition(path); err != nil {
		t.Fatal(err)
	}

	// A new Reader resumes right after the saved records: its first read
	// asks for orders#2 and payments#1.
	r2, err := c.Resume(path)
	if err != nil {
		t.Fatal(err)
	}
	defer r2.Close()
	if !reflect.DeepEqual(r2.Positions(), want) {
		t.Fatalf("resumed positions = %v, want %v", r2.Positions(), want)
	}
	srv.mu.Lock()
	srv.log = append(srv.log, timber.Record{GlobalPos: 3, Topic: "orders", TopicNum: 2, Data: []byte("o2")})
	srv.mu.Unlock()
	got, err = r2.Next(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].TopicNum != 2 {
		t.Fatalf("after resume, Next = %+v, want only orders#2", got)
	}
	if last := srv.lastPositions(); !reflect.DeepEqual(last, want) {
		t.Errorf("resumed read asked for %v, want %v", last, want)
	}

	if _, err := c.Resume(filepath.Join(t.TempDir(), "missing.json")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing file: err = %v, want fs.ErrNotExist", err)
	}
	if entries, _ := os.ReadDir(filepath.Dir(path)); len(entries) != 1 {
		t.Errorf("SavePosition left %d files behind, want just the positions file", len(entries))
	}
}

// TestNextStopsOnCancel parks a read at a broker that never answers, as a
// read waiting for new records does, and checks that cancelling its
// context returns at once.
func TestNextStopsOnCancel(t *testing.T) {
	never := make(chan struct{})
	t.Cleanup(func() { close(never) })
	addr := fakeBroker(t, func(timber.Message) timber.Message {
		<-never
		return nil
	})
	c := newClient(t, []string{addr}, Options{})
	r := c.NewReader(map[string]uint64{"orders": 0})
	defer r.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := r.Next(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want context.DeadlineExceeded", err)
	}
	if took := time.Since(start); took > time.Second {
		t.Errorf("Next took %v to stop, want about 100ms", took)
	}
}

// TestSkipsDuplicatedReply has a broker whose every reply arrives twice.
// Each publish must get its own ack, not the copy of the one before.
func TestSkipsDuplicatedReply(t *testing.T) {
	var log publishLog
	c := newClient(t, []string{fakeBrokerCopies(t, 2, leader(&log))}, Options{})
	for want := range uint64(3) {
		ack, err := c.Publish(context.Background(), "orders", []byte("x"))
		if err != nil {
			t.Fatal(err)
		}
		if ack.GlobalPos != want {
			t.Fatalf("publish %d got the ack for position %d", want, ack.GlobalPos)
		}
	}
}

// TestFaultsApplyToRequests blocks the link pub->b0, so the publish goes
// to b1 instead and b0 never sees it.
func TestFaultsApplyToRequests(t *testing.T) {
	rules := filepath.Join(t.TempDir(), "rules.json")
	if err := os.WriteFile(rules, []byte(`{"pub->b0":{"block":true}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	faults := faultnet.New("pub", rules, 1)
	t.Cleanup(faults.Close)

	var blocked, open publishLog
	brokers := []string{fakeBroker(t, leader(&blocked)), fakeBroker(t, leader(&open))}
	c := newClient(t, brokers, Options{RequestTimeout: 200 * time.Millisecond, Faults: faults})
	if _, err := c.Publish(context.Background(), "orders", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if b, o := len(blocked.get()), len(open.get()); b != 0 || o != 1 {
		t.Fatalf("b0 got %d publishes and b1 got %d; want 0 and 1", b, o)
	}
}
