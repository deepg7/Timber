package storage

import (
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"p3/timber"
)

func rec(pos uint64, topic string, n uint64, data string) timber.Record {
	return timber.Record{GlobalPos: pos, Topic: topic, TopicNum: n, Data: []byte(data), PublisherID: "pub-1", Seq: pos}
}

// sample is three records over two topics.
func sample() []timber.Record {
	return []timber.Record{
		rec(0, "orders", 0, "a"),
		rec(1, "payments", 0, "b"),
		rec(2, "orders", 1, "c"),
	}
}

func mustOpen(t *testing.T, dir string) *Log {
	t.Helper()
	l, err := Open(dir)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	return l
}

func mustAppend(t *testing.T, l *Log, recs ...timber.Record) {
	t.Helper()
	if err := l.Append(recs); err != nil {
		t.Fatalf("append: %v", err)
	}
}

// contents reads every record through Get.
func contents(t *testing.T, l *Log) []timber.Record {
	t.Helper()
	var recs []timber.Record
	for pos := uint64(0); pos < l.Len(); pos++ {
		r, err := l.Get(pos)
		if err != nil {
			t.Fatalf("get %d: %v", pos, err)
		}
		recs = append(recs, r)
	}
	return recs
}

func fileSize(t *testing.T, dir string) int64 {
	t.Helper()
	st, err := os.Stat(filepath.Join(dir, logName))
	if err != nil {
		t.Fatal(err)
	}
	return st.Size()
}

// writeSample writes sample() to a new log in dir and returns where the
// last record's frame starts.
func writeSample(t *testing.T, dir string) int64 {
	t.Helper()
	l := mustOpen(t, dir)
	defer l.Close()
	mustAppend(t, l, sample()...)
	return l.offsets[2]
}

func TestAppendReopen(t *testing.T) {
	dir := t.TempDir()
	want := sample()

	l := mustOpen(t, dir)
	mustAppend(t, l, want[0])
	mustAppend(t, l, want[1:]...) // a batch with two topics
	check := func(l *Log) {
		t.Helper()
		if got := contents(t, l); !reflect.DeepEqual(got, want) {
			t.Fatalf("records:\n got %+v\nwant %+v", got, want)
		}
		if l.TopicLen("orders") != 2 || l.TopicLen("payments") != 1 || l.TopicLen("nope") != 0 {
			t.Errorf("topic lengths: orders=%d payments=%d nope=%d",
				l.TopicLen("orders"), l.TopicLen("payments"), l.TopicLen("nope"))
		}
		if pos, ok := l.TopicPos("orders", 1); !ok || pos != 2 {
			t.Errorf("orders#1 at %d, %v; want 2, true", pos, ok)
		}
		if _, ok := l.TopicPos("orders", 2); ok {
			t.Error("orders#2 should not exist")
		}
		if _, err := l.Get(3); err == nil {
			t.Error("get past the end: expected error")
		}
	}
	check(l)
	l.Close()

	l = mustOpen(t, dir)
	defer l.Close()
	check(l)

	all, err := ReadAll(dir)
	if err != nil || !reflect.DeepEqual(all, want) {
		t.Fatalf("ReadAll = %+v, %v", all, err)
	}
}

func TestAppendRejectsWrongNumbers(t *testing.T) {
	cases := map[string][]timber.Record{
		"wrong global position": {rec(1, "orders", 0, "a")},
		"wrong topic number":    {rec(0, "orders", 1, "a")},
		"repeated topic number": {rec(0, "orders", 0, "a"), rec(1, "orders", 0, "b")},
		"gap later in batch":    {rec(0, "orders", 0, "a"), rec(2, "orders", 1, "b")},
	}
	for name, recs := range cases {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			l := mustOpen(t, dir)
			defer l.Close()
			if err := l.Append(recs); err == nil {
				t.Fatal("expected error")
			}
			if l.Len() != 0 || fileSize(t, dir) != 0 {
				t.Fatalf("a rejected batch left data: len=%d size=%d", l.Len(), fileSize(t, dir))
			}
			mustAppend(t, l, rec(0, "orders", 0, "ok")) // still usable
		})
	}
}

func TestTruncateFrom(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir)
	mustAppend(t, l, sample()...) // orders#0 @0, payments#0 @1, orders#1 @2
	end := l.offsets[1]

	if err := l.TruncateFrom(3); err != nil || l.Len() != 3 {
		t.Fatalf("truncate at the end: len=%d, %v; want 3, nil", l.Len(), err)
	}
	if err := l.TruncateFrom(1); err != nil {
		t.Fatal(err)
	}
	if l.Len() != 1 || l.TopicLen("orders") != 1 || l.TopicLen("payments") != 0 || fileSize(t, dir) != end {
		t.Fatalf("after truncate: len=%d orders=%d payments=%d size=%d; want 1 1 0 %d",
			l.Len(), l.TopicLen("orders"), l.TopicLen("payments"), fileSize(t, dir), end)
	}
	next := rec(1, "orders", 1, "d") // numbering continues from the shorter log
	mustAppend(t, l, next)
	l.Close()

	l = mustOpen(t, dir)
	defer l.Close()
	want := []timber.Record{sample()[0], next}
	if got := contents(t, l); !reflect.DeepEqual(got, want) {
		t.Fatalf("after reopen:\n got %+v\nwant %+v", got, want)
	}
	if l.TopicLen("orders") != 2 || l.TopicLen("payments") != 0 {
		t.Errorf("after reopen: orders=%d payments=%d; want 2 0", l.TopicLen("orders"), l.TopicLen("payments"))
	}

	if err := l.TruncateFrom(0); err != nil || l.Len() != 0 || fileSize(t, dir) != 0 {
		t.Fatalf("truncate all: len=%d size=%d, %v", l.Len(), fileSize(t, dir), err)
	}
	mustAppend(t, l, rec(0, "payments", 0, "e"))
}

func TestSavedEpoch(t *testing.T) {
	dir := t.TempDir()
	l := mustOpen(t, dir)
	if l.Epoch() != 0 {
		t.Fatalf("new log: epoch %d, want 0", l.Epoch())
	}
	for _, e := range []uint64{3, 7} {
		if err := l.SaveEpoch(e); err != nil {
			t.Fatal(err)
		}
		l.Close()
		l = mustOpen(t, dir)
		if l.Epoch() != e {
			t.Fatalf("after reopen: epoch %d, want %d", l.Epoch(), e)
		}
	}
	l.Close()
}

// TestTornTail cuts the last record's frame at every byte, as a crash in
// the middle of a write would.
func TestTornTail(t *testing.T) {
	src := t.TempDir()
	lastStart := writeSample(t, src)
	data, err := os.ReadFile(filepath.Join(src, logName))
	if err != nil {
		t.Fatal(err)
	}

	for cut := lastStart; cut < int64(len(data)); cut++ {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, logName), data[:cut], 0o644); err != nil {
			t.Fatal(err)
		}
		l := mustOpen(t, dir)
		if got := contents(t, l); !reflect.DeepEqual(got, sample()[:2]) {
			t.Fatalf("cut at %d: records %+v", cut, got)
		}
		if size := fileSize(t, dir); size != lastStart {
			t.Fatalf("cut at %d: file is %d bytes, want truncated to %d", cut, size, lastStart)
		}
		mustAppend(t, l, rec(2, "orders", 1, "retry"))
		l.Close()

		all, err := ReadAll(dir)
		if err != nil || len(all) != 3 || string(all[2].Data) != "retry" {
			t.Fatalf("cut at %d: after append and reopen: %+v, %v", cut, all, err)
		}
	}
}

func TestBadChecksum(t *testing.T) {
	src := t.TempDir()
	lastStart := writeSample(t, src)
	data, err := os.ReadFile(filepath.Join(src, logName))
	if err != nil {
		t.Fatal(err)
	}
	corrupt := func(at int64) string {
		dir := t.TempDir()
		bad := append([]byte(nil), data...)
		bad[at] ^= 0xff
		if err := os.WriteFile(filepath.Join(dir, logName), bad, 0o644); err != nil {
			t.Fatal(err)
		}
		return dir
	}

	// The last record is complete but damaged: a half-written record whose
	// length reached the disk. It is dropped.
	dir := corrupt(lastStart + headerSize + 2)
	l := mustOpen(t, dir)
	if l.Len() != 2 || fileSize(t, dir) != lastStart {
		t.Errorf("damaged last record: len=%d size=%d, want 2 and %d", l.Len(), fileSize(t, dir), lastStart)
	}
	l.Close()

	// A damaged record with records after it is not a torn write. Opening
	// must fail rather than silently drop the records after it.
	dir = corrupt(headerSize + 2)
	if _, err := Open(dir); err == nil {
		t.Error("damage mid-file: Open should fail")
	}
	if _, err := ReadAll(dir); err == nil {
		t.Error("damage mid-file: ReadAll should fail")
	}
	if size := fileSize(t, dir); size != int64(len(data)) {
		t.Errorf("a failed Open changed the file: %d bytes, want %d", size, len(data))
	}
}

func TestReadAllLeavesFileAlone(t *testing.T) {
	dir := t.TempDir()
	writeSample(t, dir)
	f, err := os.OpenFile(filepath.Join(dir, logName), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{0, 0, 0}) // a header cut short
	f.Close()
	before := fileSize(t, dir)

	all, err := ReadAll(dir)
	if err != nil || len(all) != 3 {
		t.Fatalf("ReadAll = %d records, %v; want 3", len(all), err)
	}
	if fileSize(t, dir) != before {
		t.Error("ReadAll changed the file")
	}

	if all, err := ReadAll(filepath.Join(dir, "missing")); err != nil || all != nil {
		t.Errorf("missing log: %v, %v; want empty", all, err)
	}
}

func TestEmptyDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "new", "broker")
	l := mustOpen(t, dir)
	defer l.Close()
	if l.Len() != 0 {
		t.Fatalf("len = %d", l.Len())
	}
	mustAppend(t, l, rec(0, "orders", 0, "a"))
}

// TestConcurrentReadWrite runs Get alongside Append; run it with -race.
func TestConcurrentReadWrite(t *testing.T) {
	l := mustOpen(t, t.TempDir())
	defer l.Close()
	const n uint64 = 50

	var wg sync.WaitGroup
	wg.Go(func() {
		for i := range n {
			if err := l.Append([]timber.Record{rec(i, "orders", i, "x")}); err != nil {
				t.Error(err)
				return
			}
		}
	})
	for range 4 {
		wg.Go(func() {
			for l.Len() < n {
				if k := l.Len(); k > 0 {
					got, err := l.Get(k - 1)
					if err != nil || got.GlobalPos != k-1 {
						t.Errorf("get %d = %+v, %v", k-1, got, err)
						return
					}
				}
			}
		})
	}
	wg.Wait()
}
