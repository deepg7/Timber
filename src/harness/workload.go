package harness

import (
	"bytes"
	"context"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"time"

	"p3/client"
	"p3/history"
)

// load is the shape of a workload: how many clients, how fast and how big
// the publishes are, and whether readers restart.
type load struct {
	publishers, readers int
	rate                float64 // records per second over all publishers; 0 means each goes as fast as it can
	size                int     // bytes of data per record; 0 means just the record's name
	restarts            bool    // readers save their positions and restart on a seeded schedule
}

// faultLoad is the workload every fault test runs: publishers send records
// to random topics as fast as they can, one at a time, and readers read
// every topic from #0, saving their positions and restarting now and then.
var faultLoad = load{publishers: 2, readers: 2, restarts: true}

// standardLoad is the load the time limits are checked at: 4 publishers
// sending 1 KB records at 100 records per second in total, and readers
// that keep up, so each one is waiting for the next record.
var standardLoad = load{publishers: 4, readers: 2, rate: 100, size: 1024}

// After each successful read, a restarting reader saves its positions
// with saveChance, or restarts from its file with restartChance. A
// restart can come after records that were never saved, as after a crash.
const (
	saveChance    = 0.3
	restartChance = 0.05
)

// topics are the topics the workload publishes to and reads.
var topics = []string{"t0", "t1", "t2"}

// StartWorkload starts the fault-test workload against the cluster. Each
// client records every operation in the run's history file, for the
// checker, and the harness adds its fault events while the workload runs.
// The clients run until stop is called. stop waits for them to finish and
// returns the history. The history file is kept in the run dir, so a
// failed test leaves it behind for debugging.
func (h *Harness) StartWorkload() (stop func() []history.Event) {
	h.t.Helper()
	return h.startLoad(faultLoad)
}

// StartStandardLoad is StartWorkload with the standard load, for checking
// the time limits.
func (h *Harness) StartStandardLoad() (stop func() []history.Event) {
	h.t.Helper()
	return h.startLoad(standardLoad)
}

func (h *Harness) startLoad(l load) (stop func() []history.Event) {
	h.t.Helper()
	path := filepath.Join(h.dir, "history.jsonl")
	rec, err := history.Create(path)
	if err != nil {
		h.t.Fatal(err)
	}
	h.rec = rec

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	h.wlMu.Lock()
	h.pubCancel = make([]context.CancelFunc, l.publishers)
	h.pubKilled = make([]bool, l.publishers)
	h.pubGate = make([]chan struct{}, l.publishers)
	h.pubStart = make([]func(), l.publishers)
	h.readerCancel = make([]context.CancelFunc, l.readers)
	h.readerStart = make([]func(), l.readers)
	for i := range l.publishers {
		h.startPublisher(ctx, &wg, i, l, rec)
	}
	for i := range l.readers {
		h.startReader(ctx, &wg, i, l, rec)
	}
	h.wlMu.Unlock()

	finish := func() {
		cancel()
		wg.Wait()
		h.wlMu.Lock()
		h.pubCancel, h.pubKilled, h.pubGate, h.pubStart = nil, nil, nil, nil
		h.readerCancel, h.readerStart = nil, nil
		h.wlMu.Unlock()
	}
	// If the test stops early, the clients still stop before the brokers
	// are killed. Cleanups run last-registered first.
	h.t.Cleanup(finish)

	return func() []history.Event {
		h.t.Helper()
		finish()
		h.rec = nil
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

// startPublisher launches publisher i with a fresh client, so a publisher
// started after a kill has a new unique publisher ID, as a restarted
// publisher process would. The caller holds wlMu.
func (h *Harness) startPublisher(parent context.Context, wg *sync.WaitGroup, i int, l load, rec *history.Recorder) {
	proc := fmt.Sprintf("pub-%d", i)
	ctx, cancel := context.WithCancel(parent)
	// A record sent again may be stored twice, and the checker allows
	// that only where the history shows a resend.
	var c *client.Client
	c = h.newClient(proc, func(seq uint64) {
		h.record(rec, history.Event{Proc: proc, Op: history.Publish, Phase: history.Resend, PublisherID: c.ID(), Seq: seq})
	})
	rng := rand.New(rand.NewSource(h.seed + int64(i)))
	h.pubCancel[i], h.pubKilled[i], h.pubGate[i] = cancel, false, nil
	h.pubStart[i] = func() { h.startPublisher(parent, wg, i, l, rec) }
	wg.Go(func() { h.publishLoop(ctx, i, proc, c, l, rng, rec) })
}

// startReader launches reader i, resuming from its positions file when it
// has one, as a restarted reader does. The caller holds wlMu.
func (h *Harness) startReader(parent context.Context, wg *sync.WaitGroup, i int, l load, rec *history.Recorder) {
	proc := fmt.Sprintf("reader-%d", i)
	ctx, cancel := context.WithCancel(parent)
	c := h.newClient(proc, nil)
	var rng *rand.Rand
	if l.restarts {
		rng = rand.New(rand.NewSource(h.seed + int64(l.publishers+i)))
	}
	h.readerCancel[i] = cancel
	h.readerStart[i] = func() { h.startReader(parent, wg, i, l, rec) }
	wg.Go(func() {
		path := filepath.Join(h.dir, proc+".positions")
		r, err := c.Resume(path)
		if err != nil {
			from := map[string]uint64{}
			for _, t := range topics {
				from[t] = 0
			}
			r = c.NewReader(from)
		} else {
			h.record(rec, history.Event{Proc: proc, Op: history.Restart, Positions: r.Positions()})
		}
		h.readLoop(ctx, proc, c, r, rng, rec)
	})
}

// killPublisher abandons publisher i like a crashed process: an in-flight
// publish's result is dropped without an event, and the record it may
// already have stored stays, as after a real crash.
func (h *Harness) killPublisher(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.pubCancel[i] == nil {
		return
	}
	h.pubKilled[i] = true
	h.pubCancel[i]()
}

// freezePublisher pauses publisher i between publishes until thawPublisher.
func (h *Harness) freezePublisher(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.pubCancel[i] == nil {
		return
	}
	h.pubGate[i] = make(chan struct{})
}

// thawPublisher releases a frozen publisher.
func (h *Harness) thawPublisher(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.pubGate[i] == nil {
		return
	}
	close(h.pubGate[i])
	h.pubGate[i] = nil
}

// killReader abandons reader i like a crashed process: its in-flight read
// fails, and nothing it received after its last save is recorded.
func (h *Harness) killReader(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.readerCancel[i] == nil {
		return
	}
	h.readerCancel[i]()
}

// restartReader starts a fresh reader i from its positions file.
func (h *Harness) restartReader(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.readerStart[i] == nil {
		return
	}
	h.readerStart[i]()
}

// startPub starts a fresh publisher i with a new publisher ID.
func (h *Harness) startPub(i int) {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	if h.pubStart[i] == nil {
		return
	}
	h.pubStart[i]()
}

// publishLoop publishes to random topics, one record at a time, until ctx
// is done, at l's share of its rate if it has one. Each record's data
// starts with "<publisherID>-<seq>", padded to l.size, so it is easy to
// find in a history file or a log dump.
func (h *Harness) publishLoop(ctx context.Context, i int, proc string, c *client.Client, l load, rng *rand.Rand, rec *history.Recorder) {
	var tick <-chan time.Time
	if l.rate > 0 {
		t := time.NewTicker(time.Duration(float64(time.Second) * float64(l.publishers) / l.rate))
		defer t.Stop()
		tick = t.C
	}
	// The client numbers its publishes 0, 1, 2, ..., so seq is the Seq of
	// the record this loop is about to send.
	for seq := uint64(0); ctx.Err() == nil; seq++ {
		if tick != nil {
			select {
			case <-ctx.Done():
				return
			case <-tick:
			}
		}
		if g := h.pubGateAt(i); g != nil {
			select {
			case <-g:
			case <-ctx.Done():
				return
			}
		}
		data := fmt.Appendf(nil, "%s-%d", c.ID(), seq)
		if len(data) < l.size {
			data = append(data, bytes.Repeat([]byte("."), l.size-len(data))...)
		}
		e := history.Event{
			Proc: proc, Op: history.Publish, Phase: history.Invoke,
			Topic:       topics[rng.Intn(len(topics))],
			Data:        data,
			PublisherID: c.ID(),
			Seq:         seq,
		}
		h.record(rec, e)
		ack, err := c.Publish(ctx, e.Topic, e.Data)
		if h.publisherKilled(i) {
			return // crashed mid-publish: the record may or may not be stored
		}
		if err != nil {
			e.Phase = history.Fail
		} else {
			e.Phase, e.TopicNum, e.GlobalPos = history.OK, ack.TopicNum, ack.GlobalPos
		}
		h.record(rec, e)
	}
}

// pubGateAt returns publisher i's gate, nil while it runs freely.
func (h *Harness) pubGateAt(i int) chan struct{} {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	return h.pubGate[i]
}

// publisherKilled reports whether publisher i was killed, so its loop can
// exit without recording the in-flight publish's result.
func (h *Harness) publisherKilled(i int) bool {
	h.wlMu.Lock()
	defer h.wlMu.Unlock()
	return h.pubKilled[i]
}

// readLoop reads every topic until ctx is done, keeping the reader's place
// across failed reads. With rng set, it also saves its positions after
// some reads and restarts from its file after others, recording both. The
// reader r comes in from startReader: fresh from #0, or resumed from the
// positions file after a kill.
func (h *Harness) readLoop(ctx context.Context, proc string, c *client.Client, r *client.Reader, rng *rand.Rand, rec *history.Recorder) {
	path := filepath.Join(h.dir, proc+".positions")
	save := func() {
		positions := r.Positions()
		if err := r.SavePosition(path); err != nil {
			h.t.Errorf("%s save: %v", proc, err)
			return
		}
		h.record(rec, history.Event{Proc: proc, Op: history.Save, Positions: positions})
	}
	if rng != nil {
		save() // so a restart always has a file to resume from
	}

	for ctx.Err() == nil {
		h.record(rec, history.Event{Proc: proc, Op: history.Read, Phase: history.Invoke, Positions: r.Positions()})
		recs, err := r.Next(ctx)
		e := history.Event{Proc: proc, Op: history.Read, Phase: history.OK, Records: recs}
		if err != nil {
			e.Phase = history.Fail
		}
		h.record(rec, e)
		if rng == nil || err != nil {
			continue
		}

		switch x := rng.Float64(); {
		case x < restartChance:
			r.Close()
			resumed, err := c.Resume(path)
			if err != nil {
				h.t.Errorf("%s resume: %v", proc, err)
				return
			}
			r = resumed
			h.record(rec, history.Event{Proc: proc, Op: history.Restart, Positions: r.Positions()})
		case x < restartChance+saveChance:
			save()
		}
	}
}

// record writes e to the history. A history with a missing event can't be
// checked, so a failed write fails the test.
func (h *Harness) record(rec *history.Recorder, e history.Event) {
	if err := rec.Record(e); err != nil {
		h.t.Errorf("record %s's %s %s: %v", e.Proc, e.Op, e.Phase, err)
	}
}
