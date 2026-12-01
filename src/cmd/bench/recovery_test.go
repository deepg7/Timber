package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"p3/storage"
	"p3/timber"
)

// rec builds a record like the storage tests do.
func rec(pos uint64, topic string, n uint64, data string) timber.Record {
	return timber.Record{GlobalPos: pos, Topic: topic, TopicNum: n, Data: []byte(data), PublisherID: "pub-1", Seq: pos}
}

// writeRecords opens a log in dir, appends recs, and closes it.
func writeRecords(t *testing.T, dir string, recs []timber.Record) {
	t.Helper()
	l, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := l.Append(recs); err != nil {
		t.Fatal(err)
	}
	l.Close()
}

// TestSameRecords checks the identical-copy comparison: identical records
// compare equal, and a difference in any field breaks the equality.
func TestSameRecords(t *testing.T) {
	a := []timber.Record{rec(0, "orders", 0, "a"), rec(1, "orders", 1, "b")}
	if !sameRecords(a, a) {
		t.Fatal("identical records compared unequal")
	}
	if sameRecords(a, a[:1]) {
		t.Error("shorter log compared equal")
	}
	if sameRecords(a, append(a, rec(2, "orders", 2, "c"))) {
		t.Error("more records compared equal")
	}
	bad := rec(1, "orders", 1, "b")
	bad.Data = []byte("z")
	if sameRecords(a, []timber.Record{a[0], bad}) {
		t.Error("different data compared equal")
	}
	badTopic := rec(1, "orders", 1, "b")
	badTopic.Topic = "payments"
	if sameRecords(a, []timber.Record{a[0], badTopic}) {
		t.Error("different topic compared equal")
	}
	badSeq := rec(1, "orders", 1, "b")
	badSeq.Seq = 99
	if sameRecords(a, []timber.Record{a[0], badSeq}) {
		t.Error("different seq compared equal")
	}
	badEpoch := rec(1, "orders", 1, "b")
	badEpoch.Epoch = 7
	if sameRecords(a, []timber.Record{a[0], badEpoch}) {
		t.Error("different epoch compared equal")
	}
	badPub := rec(1, "orders", 1, "b")
	badPub.PublisherID = "pub-2"
	if sameRecords(a, []timber.Record{a[0], badPub}) {
		t.Error("different publisher compared equal")
	}
}

// TestWaitRecords checks the poll loop: a dir that has the records passes
// at once, and one that never reaches the count fails at the deadline.
func TestWaitRecords(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "b0")
	writeRecords(t, dir, []timber.Record{rec(0, "orders", 0, "a"), rec(1, "orders", 1, "b"), rec(2, "orders", 2, "c")})
	ctx := context.Background()
	if err := waitRecords(ctx, dir, 3, time.Second); err != nil {
		t.Fatalf("waitRecords(dir, 3) = %v, want nil", err)
	}
	if err := waitRecords(ctx, dir, 5, 100*time.Millisecond); err == nil {
		t.Fatal("waitRecords(dir, 5) succeeded on a 3-record log")
	}
}
