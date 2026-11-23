// Package controller implements the Timber controller: the one process
// that decides which broker leads.
//
// It sends every broker a Heartbeat at a fixed interval, naming the
// current epoch and leader, and each broker answers with a Status. When
// no Status from the leader arrives for the detection timeout, the
// controller replaces it:
//
//  1. Save epoch e+1 with no leader, before any broker hears of it.
//  2. Send heartbeats for e+1 with no leader. A broker that takes e+1
//     refuses the old leader's messages from then on.
//  3. Once a majority of brokers report e+1, wait up to one more
//     heartbeat for the rest, then choose among those that reported: the
//     one whose last record has the newest epoch, then the longest log,
//     then the lowest ID. The wait lets the most up-to-date broker win
//     whenever it is reachable, and broker 0 lead a new cluster.
//  4. Save e+1 with that leader, then name it in the heartbeats.
//
// Every committed record is on a majority, and any two majorities share a
// broker, so the majority in step 3 includes a broker holding every
// committed record, and the broker chosen is at least as up to date as
// that one. Saving before
// announcing means a restarted controller never names a different leader
// for an epoch a broker has already heard, and never reuses an epoch.
//
// The controller is not replicated. While it is down, a failed leader is
// not replaced.
package controller

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"p3/faultnet"
	"p3/storage"
	"p3/timber"
)

// stateName is the file in the data directory holding the saved state.
const stateName = "controller-state"

// state is what the controller keeps on disk: the latest epoch it started
// and the leader it named for it, or timber.NoLeader if it has not named
// one yet.
type state struct {
	Epoch  uint64
	Leader int
}

// report is one Status, and the broker it came from.
type report struct {
	from   int
	status *timber.Status
}

// Controller watches a cluster of brokers and replaces a failed leader.
type Controller struct {
	peers    []string
	dir      string
	detect   time.Duration
	interval time.Duration
	faults   *faultnet.Net // nil means no faults

	reports chan report // every Status received, for decide
	quit    chan struct{}
	closing sync.Once      // Close may run twice: once from Run on an error
	wg      sync.WaitGroup // the per-broker goroutines

	mu  sync.Mutex
	cur state // what the heartbeats announce; changed only by save
}

// New loads the saved state from dir and prepares to watch the brokers at
// peers. If a leader was saved, the controller keeps naming it. If none
// was, either the cluster is new or the controller stopped between saving
// an epoch and choosing its leader, so it starts the next epoch: no broker
// ever heard a leader for the saved one. detect is how long the leader may
// go unheard, and interval is the time between heartbeats. A non-empty
// faultsFile names a fault-rules file for the controller's sends (the
// links c->b0, c->b1, ...), seeded with seed.
func New(peers []string, dir string, detect, interval time.Duration, faultsFile string, seed int64) (*Controller, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	saved, err := load(dir)
	if err != nil {
		return nil, err
	}
	c := &Controller{
		peers:    peers,
		dir:      dir,
		detect:   detect,
		interval: interval,
		reports:  make(chan report),
		quit:     make(chan struct{}),
		cur:      saved,
	}
	if saved.Leader == timber.NoLeader {
		if err := c.save(state{saved.Epoch + 1, timber.NoLeader}); err != nil {
			return nil, err
		}
	} else {
		log.Printf("controller: epoch %d: resuming with leader b%d", saved.Epoch, saved.Leader)
	}
	if faultsFile != "" {
		c.faults = faultnet.New("c", faultsFile, seed)
	}
	return c, nil
}

// Run watches the brokers until Close, and returns nil then. It returns an
// error if the state cannot be saved, since going on without it could name
// two leaders for one epoch.
func (c *Controller) Run() error {
	for i := range c.peers {
		c.wg.Go(func() { c.watch(i) })
	}
	err := c.decide()
	if err != nil {
		c.Close()
	}
	c.wg.Wait()
	return err
}

// Close stops Run.
func (c *Controller) Close() {
	c.closing.Do(func() {
		close(c.quit)
		if c.faults != nil {
			c.faults.Close()
		}
	})
}

// State returns the epoch and leader the heartbeats announce now.
func (c *Controller) State() (epoch uint64, leader int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.cur.Epoch, c.cur.Leader
}

// decide makes every change to the epoch and leader. It keeps the latest
// Status from each broker, replaces a leader that goes unheard for the
// detection timeout, and names a leader once a majority report the new
// epoch and the rest have had one more heartbeat to answer.
func (c *Controller) decide() error {
	n := len(c.peers)
	latest := make([]*timber.Status, n)
	unheard := time.NewTimer(c.detect) // fires when the leader goes quiet
	defer unheard.Stop()
	var waitRest <-chan time.Time // set while a majority waits for the rest

	// rearm resets the detection timeout, first dropping a tick that
	// fired but no one has read: a stale tick read later would look like
	// a fresh timeout and fence a leader that answered in time.
	rearm := func() {
		if !unheard.Stop() {
			select {
			case <-unheard.C:
			default:
			}
		}
		unheard.Reset(c.detect)
	}

	// appoint names best as the leader of epoch. The detection timeout
	// starts once the save is done: the save syncs to disk, which can take
	// most of the timeout, and no broker hears of the leader before then.
	appoint := func(epoch uint64, best int) error {
		waitRest = nil
		if err := c.save(state{epoch, best}); err != nil {
			return err
		}
		rearm()
		return nil
	}

	for {
		epoch, leader := c.State()
		select {
		case <-c.quit:
			return nil

		case r := <-c.reports:
			latest[r.from] = r.status
			if leader != timber.NoLeader {
				if r.from == leader {
					rearm()
				}
				continue
			}
			best, votes := choose(latest, epoch)
			switch {
			case votes == n:
				if err := appoint(epoch, best); err != nil {
					return err
				}
			case votes > n/2 && waitRest == nil:
				waitRest = time.After(c.interval)
			}

		case <-waitRest:
			waitRest = nil
			// A reordered, older Status can take a vote back; then the
			// next report starts the wait again.
			if best, votes := choose(latest, epoch); votes > n/2 {
				if err := appoint(epoch, best); err != nil {
					return err
				}
			}

		case <-unheard.C:
			if leader == timber.NoLeader {
				continue // still waiting for a majority on this epoch
			}
			log.Printf("controller: epoch %d: leader b%d unheard for %v", epoch, leader, c.detect)
			if err := c.save(state{epoch + 1, timber.NoLeader}); err != nil {
				return err
			}
		}
	}
}

// choose picks the best leader for epoch from each broker's latest
// Status, among the brokers that report that epoch, and returns how many
// do. The best one's last record has the newest epoch, then its log is
// the longest; ties go to the lowest ID.
func choose(latest []*timber.Status, epoch uint64) (best, votes int) {
	best = timber.NoLeader
	for i, s := range latest {
		if s == nil || s.Epoch != epoch {
			continue
		}
		votes++
		if best == timber.NoLeader || newer(s, latest[best]) {
			best = i
		}
	}
	return best, votes
}

// newer reports whether log a is strictly more up to date than log b.
func newer(a, b *timber.Status) bool {
	if a.LastEpoch != b.LastEpoch {
		return a.LastEpoch > b.LastEpoch
	}
	return a.Len > b.Len
}

// watch keeps a connection to broker i until Close, redialing it every
// interval while the broker is down.
func (c *Controller) watch(i int) {
	for {
		conn, err := net.DialTimeout("tcp", c.peers[i], c.interval)
		if err == nil {
			c.heartbeats(i, conn)
			conn.Close()
		}
		select {
		case <-c.quit:
			return
		case <-time.After(c.interval):
		}
	}
}

// heartbeats sends broker i a Heartbeat every interval on conn and passes
// each Status it gets back to decide, until conn fails or Close. Every
// Status describes the broker as it is when sent, so none is matched to
// the heartbeat it answers.
func (c *Controller) heartbeats(i int, conn net.Conn) {
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			msg, err := timber.ReadMessage(conn)
			if err != nil {
				return
			}
			s, ok := msg.(*timber.Status)
			if !ok {
				return // a broken peer; the caller closes conn
			}
			select {
			case c.reports <- report{i, s}:
			case <-c.quit:
				return
			}
		}
	}()

	tick := time.NewTicker(c.interval)
	defer tick.Stop()
	to := fmt.Sprintf("b%d", i)
	for id := uint64(1); ; id++ {
		epoch, leader := c.State()
		h := timber.Header{ID: id, From: "c"}
		if err := c.send(conn, to, h, &timber.Heartbeat{Epoch: epoch, Leader: leader}); err != nil {
			return
		}
		select {
		case <-tick.C:
		case <-done:
			return
		case <-c.quit:
			return
		}
	}
}

// send writes one message, applying the fault rules for the link when the
// controller has a rules file.
func (c *Controller) send(conn net.Conn, to string, h timber.Header, msg timber.Message) error {
	if c.faults == nil {
		return timber.WriteFrame(conn, h, msg)
	}
	return c.faults.SendFrame(conn, to, h, msg)
}

// save writes s to disk, then makes it what the heartbeats announce.
func (c *Controller) save(s state) error {
	b, err := json.Marshal(s)
	if err != nil {
		return err
	}
	if err := storage.WriteFileAtomic(c.dir, stateName, b); err != nil {
		return fmt.Errorf("controller: save state: %w", err)
	}
	c.mu.Lock()
	c.cur = s
	c.mu.Unlock()
	if s.Leader == timber.NoLeader {
		log.Printf("controller: epoch %d: choosing a leader", s.Epoch)
	} else {
		log.Printf("controller: epoch %d: leader is b%d", s.Epoch, s.Leader)
	}
	return nil
}

// Saved returns the epoch and leader saved in dir, as a restarted
// controller would load them.
func Saved(dir string) (epoch uint64, leader int, err error) {
	s, err := load(dir)
	return s.Epoch, s.Leader, err
}

// load reads the saved state in dir. A missing file means a new cluster:
// epoch 0 and no leader.
func load(dir string) (state, error) {
	b, err := os.ReadFile(filepath.Join(dir, stateName))
	if errors.Is(err, fs.ErrNotExist) {
		return state{0, timber.NoLeader}, nil
	}
	if err != nil {
		return state{}, err
	}
	var s state
	if err := json.Unmarshal(b, &s); err != nil {
		return state{}, fmt.Errorf("controller: bad state file: %w", err)
	}
	return s, nil
}
