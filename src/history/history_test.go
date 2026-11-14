package history

import (
	"fmt"
	"path/filepath"
	"reflect"
	"sync"
	"testing"

	"p3/timber"
)

func TestRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.jsonl")
	want := []Event{
		{Proc: "pub-1", Op: Publish, Phase: Invoke, Topic: "orders", Data: []byte("o0"), PublisherID: "pub-1", Seq: 0},
		{Proc: "pub-1", Op: Publish, Phase: OK, Topic: "orders", Data: []byte("o0"), PublisherID: "pub-1", Seq: 0, TopicNum: 0, GlobalPos: 0},
		{Proc: "reader-1", Op: Read, Phase: Invoke, Positions: map[string]uint64{"orders": 0, "payments": 3}},
		{Proc: "reader-1", Op: Read, Phase: OK, Records: []timber.Record{
			{GlobalPos: 0, Topic: "orders", TopicNum: 0, Data: []byte("o0"), PublisherID: "pub-1", Seq: 0},
		}},
		{Proc: "reader-1", Op: Restart},
		{Proc: "pub-2", Op: Publish, Phase: Fail, Topic: "orders", Data: []byte("x"), PublisherID: "pub-2", Seq: 4},
	}

	r, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range want {
		if err := r.Record(e); err != nil {
			t.Fatal(err)
		}
	}
	r.Close()

	got, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("read %d events, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i].Time.IsZero() {
			t.Errorf("event %d has no time", i)
		}
		want[i].Time = got[i].Time // Record sets the time
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Errorf("event %d:\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
}

// TestConcurrentRecord checks that events from many clients at once all
// arrive, one per line, in time order.
func TestConcurrentRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.jsonl")
	r, err := Create(path)
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for c := range 4 {
		wg.Go(func() {
			for range 25 {
				if err := r.Record(Event{Proc: fmt.Sprintf("pub-%d", c), Op: Publish, Phase: Invoke}); err != nil {
					t.Error(err)
				}
			}
		})
	}
	wg.Wait()
	r.Close()

	got, err := ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 100 {
		t.Fatalf("read %d events, want 100", len(got))
	}
	for i := 1; i < len(got); i++ {
		if got[i].Time.Before(got[i-1].Time) {
			t.Fatalf("event %d is earlier than the event before it", i)
		}
	}
}
