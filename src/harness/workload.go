package harness

import (
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"time"

	"p3/client"
	"p3/history"
)

// The workload every fault test runs: publishers send records to random
// topics, one at a time, and readers read every topic from #0. Each one
// records every operation in the run's history file, for the checker.
const (
	publishers = 2
	readers    = 2
)

// topics are the topics the workload publishes to and reads.
var topics = []string{"t0", "t1", "t2"}

// StartWorkload starts the workload's publishers and readers against the
// cluster. They run until stop is called. stop waits for them to finish
// and returns the recorded history. The history file is kept in the run
// dir, so a failed test leaves it behind for debugging.
func (h *Harness) StartWorkload() (stop func() []history.Event) {
	h.t.Helper()
	path := filepath.Join(h.dir, "history.jsonl")
	rec, err := history.Create(path)
	if err != nil {
		h.t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range publishers {
		c := h.newClient()
		rng := rand.New(rand.NewSource(h.seed + int64(i)))
		wg.Go(func() { h.publishLoop(ctx, fmt.Sprintf("pub-%d", i), c, rng, rec) })
	}
	for i := range readers {
		c := h.newClient()
		wg.Go(func() { h.readLoop(ctx, fmt.Sprintf("reader-%d", i), c, rec) })
	}

	finish := func() {
		cancel()
		wg.Wait()
	}
	// If the test stops early, the clients still stop before the brokers
	// are killed. Cleanups run last-registered first.
	h.t.Cleanup(finish)

	return func() []history.Event {
		h.t.Helper()
		finish()
		if err := rec.Close(); err != nil {
			h.t.Fatal(err)
		}
		events, err := history.ReadFile(path)
		if err != nil {
			h.t.Fatal(err)
		}
		return events
	}
}

// newClient returns a client for the cluster, closed when the test ends.
func (h *Harness) newClient() *client.Client {
	h.t.Helper()
	c, err := client.New(h.peers, client.Options{PollTimeout: pollTimeout, Deadline: 5 * time.Second})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close() })
	return c
}

// publishLoop publishes "<publisherID>-<seq>" to random topics, one record
// at a time, until ctx is done. The data names the record, so it is easy to
// find in a history file or a log dump.
func (h *Harness) publishLoop(ctx context.Context, proc string, c *client.Client, rng *rand.Rand, rec *history.Recorder) {
	// The client numbers its publishes 0, 1, 2, ..., so seq is the Seq of
	// the record this loop is about to send.
	for seq := uint64(0); ctx.Err() == nil; seq++ {
		e := history.Event{
			Proc: proc, Op: history.Publish, Phase: history.Invoke,
			Topic:       topics[rng.Intn(len(topics))],
			Data:        fmt.Appendf(nil, "%s-%d", c.ID(), seq),
			PublisherID: c.ID(),
			Seq:         seq,
		}
		h.record(rec, e)
		ack, err := c.Publish(ctx, e.Topic, e.Data)
		if err != nil {
			e.Phase = history.Fail
		} else {
			e.Phase, e.TopicNum, e.GlobalPos = history.OK, ack.TopicNum, ack.GlobalPos
		}
		h.record(rec, e)
	}
}

// readLoop reads every topic from #0 until ctx is done. A failed read keeps
// the reader's place, so the next read continues where it was and the
// reader never starts over.
func (h *Harness) readLoop(ctx context.Context, proc string, c *client.Client, rec *history.Recorder) {
	from := map[string]uint64{}
	for _, t := range topics {
		from[t] = 0
	}
	r := c.NewReader(from)
	defer r.Close()

	for ctx.Err() == nil {
		h.record(rec, history.Event{Proc: proc, Op: history.Read, Phase: history.Invoke, Positions: r.Positions()})
		recs, err := r.Next(ctx)
		e := history.Event{Proc: proc, Op: history.Read, Phase: history.OK, Records: recs}
		if err != nil {
			e.Phase = history.Fail
		}
		h.record(rec, e)
	}
}

// record writes e to the history. A history with a missing event can't be
// checked, so a failed write fails the test.
func (h *Harness) record(rec *history.Recorder, e history.Event) {
	if err := rec.Record(e); err != nil {
		h.t.Errorf("record %s's %s %s: %v", e.Proc, e.Op, e.Phase, err)
	}
}
