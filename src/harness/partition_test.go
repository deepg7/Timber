package harness

// Partition and link-fault tests: links cut or made unreliable between
// the leader and its followers, between the controller and the brokers,
// and between a client and the leader. Each runs the workload, cuts or
// degrades the links, heals them, and checks the run with checkRun.

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"p3/faultnet"
	"p3/history"
)

// block cuts a link. messy drops, delays and duplicates on it, at rates
// low enough that the cluster keeps committing.
var (
	block = faultnet.RuleJSON{Block: true}
	messy = faultnet.RuleJSON{Drop: 0.02, Delay: "2ms", Jitter: "10ms", Dup: 0.1}
)

// effect is what the cluster must do while a cut holds.
type effect int

const (
	// keepsServing: publishes keep being acknowledged.
	keepsServing effect = iota
	// stalls: the leader stays leader but commits nothing, so no publish
	// is acknowledged and no reader gets anything new.
	stalls
	// replacesLeader: the controller replaces the leader, the new one
	// serves within the recovery limit, and publishes are acknowledged.
	replacesLeader
)

// clientNames returns the names the workload's clients send as.
func clientNames() []string {
	var names []string
	for i := range faultLoad.publishers {
		names = append(names, fmt.Sprintf("pub-%d", i))
	}
	for i := range faultLoad.readers {
		names = append(names, fmt.Sprintf("reader-%d", i))
	}
	return names
}

// allLinks returns every link a run sends on: between brokers, between
// the controller and each broker, and between each workload client and
// each broker, both ways.
func (h *Harness) allLinks() []string {
	var links []string
	for i := range h.n {
		b := h.name(i)
		for j := range h.n {
			if j != i {
				links = append(links, b+"->"+h.name(j))
			}
		}
		for _, p := range append([]string{"c"}, clientNames()...) {
			links = append(links, p+"->"+b, b+"->"+p)
		}
	}
	return links
}

// linksOf returns every link to or from process p.
func (h *Harness) linksOf(p string) []string {
	return slices.DeleteFunc(h.allLinks(), func(l string) bool {
		return !strings.HasPrefix(l, p+"->") && !strings.HasSuffix(l, "->"+p)
	})
}

// testCut runs the workload on each cluster size, applies cut, holds it
// for 2 s once it is in effect, heals every link, and checks the run.
// While the cut holds, the cluster must do what want says; after the
// heal, publishes must be acknowledged again. check, if not nil, checks
// the history further; from and to bound when the cut held.
func testCut(t *testing.T, seed int64, want effect, cut func(h *Harness, leader int), check func(t *testing.T, events []history.Event, from, to time.Time)) {
	seed = scenarioSeed(t, seed)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			// A request or reply lost to a cut or a drop costs its client
			// a whole attempt. With the default 2 s, both publishers can be
			// waiting out a lost message for the whole window below.
			h.requestTimeout = 500 * time.Millisecond
			stop := h.StartWorkload()
			time.Sleep(jittered(h.rng, 500*time.Millisecond))

			leader := h.leader()
			start := time.Now()
			cut(h, leader)
			waitForRules()
			if want == replacesLeader {
				nl := h.waitNewLeader(leader, h.n/2+1, recoveryLimit-time.Since(start))
				t.Logf("b%d replaced b%d", nl, leader)
			}
			time.Sleep(300 * time.Millisecond) // messages sent before the cut land
			from := time.Now()
			time.Sleep(brief(2 * time.Second))
			to := time.Now()
			if want == stalls && h.leader() != leader {
				t.Errorf("the controller replaced b%d, which it could still hear", leader)
			}
			h.Heal()
			// A request lost to the cut waits out its timeout before the
			// client sends it again.
			time.Sleep(3 * time.Second)

			events := stop()
			acked := ackedBetween(events, from, to)
			switch {
			case want == stalls && acked > 0:
				t.Errorf("%d publishes were acknowledged while the leader could not reach a majority", acked)
			case want != stalls && acked == 0:
				t.Error("no publish was acknowledged while the cut held")
			}
			if want == stalls {
				checkNothingNew(t, events, from, to)
			}
			if ackedBetween(events, to, time.Now()) == 0 {
				t.Error("no publish was acknowledged after the heal")
			}
			if check != nil {
				check(t, events, from, to)
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}

// checkNothingNew fails the test if a reader received, between from and
// to, a record past every one acknowledged or read before from: one that
// was committed while the cut held.
func checkNothingNew(t *testing.T, events []history.Event, from, to time.Time) {
	t.Helper()
	var seen uint64
	for _, e := range events {
		if e.Phase != history.OK || e.Time.After(to) {
			continue
		}
		if e.Time.Before(from) {
			if e.Op == history.Publish {
				seen = max(seen, e.GlobalPos)
			}
			for _, r := range e.Records {
				seen = max(seen, r.GlobalPos)
			}
			continue
		}
		for _, r := range e.Records {
			if r.GlobalPos > seen {
				t.Errorf("%s read %s#%d at %d while the cut held, past everything before it (up to %d)",
					e.Proc, r.Topic, r.TopicNum, r.GlobalPos, seen)
				return
			}
		}
	}
}

// TestLeaderCutFromFollowers cuts the leader off from every follower
// while the clients and the controller still reach it: from the leader to
// the followers, the other way, and both ways. The controller still hears
// the leader, so it keeps it, and without a majority the leader commits
// nothing until the cut heals.
func TestLeaderCutFromFollowers(t *testing.T) {
	for _, c := range []struct {
		name    string
		out, in bool
	}{
		{"leader to followers", true, false},
		{"followers to leader", false, true},
		{"both ways", true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			testCut(t, 1600, stalls, func(h *Harness, leader int) {
				var links []string
				for f := range h.n {
					if f == leader {
						continue
					}
					if c.out {
						links = append(links, h.name(leader)+"->"+h.name(f))
					}
					if c.in {
						links = append(links, h.name(f)+"->"+h.name(leader))
					}
				}
				h.SetRule(block, links...)
			}, nil)
		})
	}
}

// TestControllerCutFromLeader cuts the links between the controller and a
// healthy leader, both ways. The controller stops hearing the leader and
// replaces it. The old leader never hears the new epoch from the
// controller; it steps down when a follower refuses it with that epoch.
func TestControllerCutFromLeader(t *testing.T) {
	testCut(t, 1700, replacesLeader, func(h *Harness, leader int) {
		h.SetRule(block, "c->"+h.name(leader), h.name(leader)+"->c")
	}, nil)
}

// TestControllerCutOff cuts the controller off from every broker. It
// cannot replace anyone, but the brokers do not need it to keep serving:
// the leader keeps committing. Once healed, the epoch the controller
// started when the leader went unheard reaches the brokers, and it
// appoints a leader for it.
func TestControllerCutOff(t *testing.T) {
	testCut(t, 1800, keepsServing, func(h *Harness, leader int) {
		h.SetRule(block, h.linksOf("c")...)
	}, nil)
}

// TestControllerAndLeaderInMinority splits the cluster, with the
// controller and the leader on one side and the followers on the other,
// while the clients still reach everyone. The controller hears the
// leader, so it keeps it, and the leader cannot commit without the
// followers: nothing is acknowledged until the split heals.
func TestControllerAndLeaderInMinority(t *testing.T) {
	testCut(t, 1900, stalls, func(h *Harness, leader int) {
		var links []string
		for f := range h.n {
			if f == leader {
				continue
			}
			for _, p := range []string{"c", h.name(leader)} {
				links = append(links, p+"->"+h.name(f), h.name(f)+"->"+p)
			}
		}
		h.SetRule(block, links...)
	}, nil)
}

// TestClientCutFromLeader cuts one publisher off from the leader, both
// ways, while it still reaches the other brokers, which send it back to
// the leader. It gets no acknowledgement until the cut heals, while the
// other clients carry on. A publish whose reply was lost is sent again,
// so it may be stored twice, with a resend event for the checker.
func TestClientCutFromLeader(t *testing.T) {
	testCut(t, 2000, keepsServing, func(h *Harness, leader int) {
		h.SetRule(block, "pub-0->"+h.name(leader), h.name(leader)+"->pub-0")
	}, func(t *testing.T, events []history.Event, from, to time.Time) {
		during, after := 0, 0
		for _, e := range events {
			if e.Proc != "pub-0" || e.Op != history.Publish || e.Phase != history.OK {
				continue
			}
			switch {
			case e.Time.After(to):
				after++
			case e.Time.After(from):
				during++
			}
		}
		if during > 0 {
			t.Errorf("pub-0 got %d acknowledgements while cut off from the leader", during)
		}
		if after == 0 {
			t.Error("pub-0 got no acknowledgement after the cut healed")
		}
	})
}

// TestMessyAllLinks makes every link unreliable at once: between brokers,
// between the controller and each broker, and between each client and
// each broker, both ways. Messages are dropped, delayed and duplicated.
// Publishes must keep being acknowledged. checkRun then checks that a
// duplicated publish was never stored twice without a resend event, and
// that no client took a stale reply as its acknowledgement: its record
// would not be where the acknowledgement says.
func TestMessyAllLinks(t *testing.T) {
	testCut(t, 2100, keepsServing, func(h *Harness, leader int) {
		h.SetRule(messy, h.allLinks()...)
	}, nil)
}
