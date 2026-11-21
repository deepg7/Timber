// Package faultnet wraps message sends with per-link fault rules for the
// fault tests: block, drop, delay with jitter, duplicate. Rules
// come from a JSON file like {"b0->b1": {"drop": 0.2}} that is reread every
// 100 ms; with no file, sends pass through unchanged. Each message is sent
// by exactly one process, so sender-side rules cover both directions of
// every link. See rules.example.json for a sample. Only the Go standard
// library is used.
package faultnet

import (
	"encoding/json"
	"math/rand"
	"net"
	"os"
	"sync"
	"time"

	"p3/timber"
)

// reloadInterval is how often the rules file is checked for changes.
const reloadInterval = 100 * time.Millisecond

// Rule is the fault configuration for one directed link.
type Rule struct {
	Block  bool          // deliver nothing on this link
	Drop   float64       // probability a message is dropped [0,1]
	Delay  time.Duration // fixed delay before delivery
	Jitter time.Duration // extra uniform 0..Jitter delay; reorders concurrent sends
	Dup    float64       // probability a message is delivered twice [0,1]
}

// RuleJSON is the on-disk form of a Rule, as one value in the rules file's
// link map; durations are strings like "5ms". The harness writes files of
// these.
type RuleJSON struct {
	Block  bool    `json:"block"`
	Drop   float64 `json:"drop"`
	Delay  string  `json:"delay"`
	Jitter string  `json:"jitter"`
	Dup    float64 `json:"dup"`
}

// Net sends messages as one process (its self name), applying the rule for
// each link first.
type Net struct {
	self string
	path string

	mu      sync.Mutex
	rules   map[string]Rule
	lastMod time.Time
	lastSz  int64
	rng     *rand.Rand

	stop chan struct{}
}

// New returns a Net that sends as self and applies rules from path.
// A missing file means no faults. New loads the file before returning and
// starts a goroutine that reloads it every 100 ms; Close stops that.
// Send blocks while a rule delays a message, so keep at most one Send in
// flight per link unless reordering is wanted (the leader sends one Append
// at a time per follower).
func New(self, path string, seed int64) *Net {
	n := &Net{
		self: self,
		path: path,
		rng:  rand.New(rand.NewSource(seed)),
		stop: make(chan struct{}),
	}
	n.reload()
	if path != "" {
		go func() {
			t := time.NewTicker(reloadInterval)
			defer t.Stop()
			for {
				select {
				case <-n.stop:
					return
				case <-t.C:
					n.reload()
				}
			}
		}()
	}
	return n
}

// Close stops the reload goroutine. It does not close connections.
func (n *Net) Close() { close(n.stop) }

// Name returns the name n sends as: the left side of its links' rules.
func (n *Net) Name() string { return n.self }

// Send is SendFrame with an empty header.
func (n *Net) Send(conn net.Conn, to string, msg timber.Message) error {
	return n.SendFrame(conn, to, timber.Header{}, msg)
}

// SendFrame applies the rule for the link self->to, then writes msg with
// header h to conn. On a blocked link or a drop the message silently
// vanishes and SendFrame returns nil: the protocol above detects the loss
// through missing replies.
func (n *Net) SendFrame(conn net.Conn, to string, h timber.Header, msg timber.Message) error {
	r := n.ruleFor(n.self + "->" + to)
	if r.Block || n.chance(r.Drop) {
		return nil
	}
	copies := 1
	if n.chance(r.Dup) {
		copies = 2
	}
	for i := 0; i < copies; i++ {
		if d := n.sampleDelay(r); d > 0 {
			time.Sleep(d)
		}
		// No lock here: WriteMessage sends the whole frame in one Write, and
		// Go's net.Conn implementations never interleave two Writes on one
		// connection. A lock shared by all links would let a write blocked
		// on one frozen peer stall the sends to every other peer.
		if err := timber.WriteFrame(conn, h, msg); err != nil {
			return err
		}
	}
	return nil
}

// reload rereads the rules file if it changed. A missing file clears all
// rules; a file that fails to parse is ignored so a bad edit mid-experiment
// cannot silently clear the faults under test.
func (n *Net) reload() {
	fi, err := os.Stat(n.path)
	if err != nil {
		n.setRules(nil, time.Time{}, 0)
		return
	}
	n.mu.Lock()
	unchanged := fi.ModTime().Equal(n.lastMod) && fi.Size() == n.lastSz
	n.mu.Unlock()
	if unchanged {
		return
	}
	data, err := os.ReadFile(n.path)
	if err != nil {
		return // stat/read race; retry on the next tick
	}
	var file map[string]RuleJSON
	if err := json.Unmarshal(data, &file); err != nil {
		return
	}
	rules := make(map[string]Rule, len(file))
	for link, rj := range file {
		r := Rule{Block: rj.Block, Drop: rj.Drop, Dup: rj.Dup}
		var err error
		if rj.Delay != "" {
			if r.Delay, err = time.ParseDuration(rj.Delay); err != nil {
				return
			}
		}
		if rj.Jitter != "" {
			if r.Jitter, err = time.ParseDuration(rj.Jitter); err != nil {
				return
			}
		}
		rules[link] = r
	}
	n.setRules(rules, fi.ModTime(), fi.Size())
}

func (n *Net) setRules(rules map[string]Rule, mod time.Time, sz int64) {
	n.mu.Lock()
	n.rules, n.lastMod, n.lastSz = rules, mod, sz
	n.mu.Unlock()
}

func (n *Net) ruleFor(link string) Rule {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rules[link]
}

func (n *Net) chance(p float64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rng.Float64() < p
}

// sampleDelay returns the rule's Delay plus a fresh uniform 0..Jitter draw.
func (n *Net) sampleDelay(r Rule) time.Duration {
	if r.Jitter <= 0 {
		return r.Delay
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	return r.Delay + time.Duration(n.rng.Int63n(int64(r.Jitter)))
}
