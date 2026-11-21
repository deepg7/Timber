package faultnet

import (
	"net"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"p3/timber"
)

// newNet writes rules to a temp rules file and returns a Net sending as b0.
func newNet(t *testing.T, rules string, seed int64) (*Net, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "rules.json")
	if rules != "" {
		if err := os.WriteFile(path, []byte(rules), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	n := New("b0", path, seed)
	t.Cleanup(n.Close)
	return n, path
}

// pipe returns a connected pair whose read side drains into ch until the
// connection fails.
func pipe(t *testing.T) (net.Conn, <-chan timber.Message) {
	t.Helper()
	c0, c1 := net.Pipe()
	t.Cleanup(func() { c0.Close(); c1.Close() })
	ch := make(chan timber.Message, 16)
	go func() {
		for {
			m, err := timber.ReadMessage(c1)
			if err != nil {
				close(ch)
				return
			}
			ch <- m
		}
	}()
	return c0, ch
}

func recv(t *testing.T, ch <-chan timber.Message, d time.Duration) timber.Message {
	t.Helper()
	select {
	case m, ok := <-ch:
		if !ok {
			t.Fatal("connection failed before a message arrived")
		}
		return m
	case <-time.After(d):
		t.Fatal("timed out waiting for a message")
	}
	return nil
}

// recvNone passes if no message arrives within d.
func recvNone(t *testing.T, ch <-chan timber.Message, d time.Duration) {
	t.Helper()
	select {
	case m := <-ch:
		t.Fatalf("got unexpected message %T %+v", m, m)
	case <-time.After(d):
	}
}

func pub(data byte) *timber.Publish {
	return &timber.Publish{Topic: "orders", Data: []byte{data}, PublisherID: "p1", Seq: 1}
}

func TestBlockDeliversNothing(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"block":true}}`, 1)
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recvNone(t, ch, 100*time.Millisecond)
}

func TestDropAllDeliversNothing(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"drop":1.0}}`, 1)
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recvNone(t, ch, 100*time.Millisecond)
}

func TestNoFileMeansNoFaults(t *testing.T) {
	n, _ := newNet(t, "", 1) // path that does not exist
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	if m := recv(t, ch, time.Second); m.(*timber.Publish).Data[0] != 1 {
		t.Fatalf("wrong data: %+v", m)
	}
}

func TestDuplicateDeliversTwice(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"dup":1.0}}`, 1)
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(7)); err != nil {
		t.Fatal(err)
	}
	m1 := recv(t, ch, time.Second)
	m2 := recv(t, ch, time.Second)
	p1, p2 := m1.(*timber.Publish), m2.(*timber.Publish)
	if p1.Data[0] != 7 || p2.Data[0] != 7 {
		t.Fatalf("expected two copies of the record, got %+v and %+v", p1, p2)
	}
}

func TestSendFrameKeepsHeader(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"dup":1.0}}`, 1)
	c0, c1 := net.Pipe()
	t.Cleanup(func() { c0.Close(); c1.Close() })
	want := timber.Header{ID: 9, From: "c"}
	go n.SendFrame(c0, "b1", want, pub(1))
	for range 2 { // both copies of the duplicate
		h, _, err := timber.ReadFrame(c1)
		if err != nil {
			t.Fatal(err)
		}
		if h != want {
			t.Fatalf("header = %+v, want %+v", h, want)
		}
	}
}

func TestDelayedMessageArrivesLate(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"delay":"80ms"}}`, 1)
	c0, ch := pipe(t)
	start := time.Now()
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recv(t, ch, time.Second)
	if elapsed := time.Since(start); elapsed < 80*time.Millisecond {
		t.Fatalf("message arrived after %v, wanted at least 80ms", elapsed)
	}
}

func TestJitterReorders(t *testing.T) {
	n, _ := newNet(t, `{"b0->b1":{"delay":"2ms","jitter":"60ms"}}`, 7)
	c0, ch := pipe(t)
	const k = 12
	errs := make(chan error, k)
	for i := 0; i < k; i++ {
		go func(i int) { errs <- n.Send(c0, "b1", pub(byte(i))) }(i)
	}
	for i := 0; i < k; i++ {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	var got []int
	for i := 0; i < k; i++ {
		m := recv(t, ch, 3*time.Second)
		got = append(got, int(m.(*timber.Publish).Data[0]))
	}
	want := append([]int(nil), got...)
	sort.Ints(want)
	for i := range got {
		if got[i] != want[i] {
			return // reordered: some message arrived out of send order
		}
	}
	t.Fatal("messages arrived in send order; jitter did not reorder them")
}

func TestEditingFileChangesBehavior(t *testing.T) {
	n, path := newNet(t, `{"b0->b1":{"drop":1.0}}`, 1)
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recvNone(t, ch, 150*time.Millisecond)

	// The poller checks every 100 ms, so the new rules apply within ~200 ms.
	if err := os.WriteFile(path, []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	for {
		if err := n.Send(c0, "b1", pub(1)); err != nil {
			t.Fatal(err)
		}
		select {
		case m := <-ch:
			if m.(*timber.Publish).Data[0] != 1 {
				t.Fatalf("wrong data: %+v", m)
			}
			return
		case <-time.After(50 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatal("edited rules file was not picked up within 500 ms")
		}
	}
}

func TestBadRulesFileKeepsLastGoodRules(t *testing.T) {
	n, path := newNet(t, `{"b0->b1":{"drop":1.0}}`, 1)
	c0, ch := pipe(t)
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recvNone(t, ch, 150*time.Millisecond)

	// A file that does not parse must not clear the faults under test.
	if err := os.WriteFile(path, []byte(`{oops`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := n.Send(c0, "b1", pub(1)); err != nil {
		t.Fatal(err)
	}
	recvNone(t, ch, 300*time.Millisecond)
}

// TestFrozenPeerDoesNotBlockOthers freezes one peer, which never reads, like
// a SIGSTOPped broker. A send to it blocks, but sends to other peers must
// still arrive.
func TestFrozenPeerDoesNotBlockOthers(t *testing.T) {
	n, _ := newNet(t, "", 1)
	frozen, frozenPeer := net.Pipe() // net.Pipe has no buffer: a write waits for a read
	t.Cleanup(func() { frozen.Close(); frozenPeer.Close() })
	go n.Send(frozen, "b1", pub(1))
	time.Sleep(50 * time.Millisecond) // let that send block

	c0, ch := pipe(t)
	go n.Send(c0, "b2", pub(2))
	recv(t, ch, time.Second)
}
