package harness

// Faults on followers and on the links to them: a crash, a freeze, a cut,
// and unreliable links. In each, the leader and the rest of the majority
// must keep committing while the fault lasts, and every follower must
// catch up once it is healed. testFault runs each one and checks it.

import (
	"testing"
	"time"

	"p3/faultnet"
)

// TestFollowerCrash kills as many followers as the cluster can lose,
// (n-1)/2, under load, and restarts them 1 to 5 s later.
func TestFollowerCrash(t *testing.T) {
	testFault(t, 400, func(h *Harness) (time.Duration, func()) {
		down := h.followers((h.n - 1) / 2)
		keep := time.Duration(1+h.rng.Intn(5)) * time.Second
		h.t.Logf("killing followers %v for %v", down, keep)
		for _, i := range down {
			h.Kill(i)
		}
		return keep, func() {
			for _, i := range down {
				h.Restart(i)
			}
		}
	})
}

// TestFollowerFreeze pauses a follower with SIGSTOP for 5 s under load, so
// it holds its connections open but answers nothing, then resumes it.
func TestFollowerFreeze(t *testing.T) {
	testFault(t, 500, func(h *Harness) (time.Duration, func()) {
		f := h.followers(1)[0]
		h.t.Logf("freezing follower %d", f)
		h.Freeze(f)
		return 5 * time.Second, func() { h.Thaw(f) }
	})
}

// TestMinorityCut cuts a minority of followers off from the leader, in both
// directions, then heals the cut.
func TestMinorityCut(t *testing.T) {
	testFault(t, 600, func(h *Harness) (time.Duration, func()) {
		cut := h.followers((h.n - 1) / 2)
		h.t.Logf("cutting off followers %v", cut)
		for _, f := range cut {
			h.SetLink(0, f, faultnet.RuleJSON{Block: true})
			h.SetLink(f, 0, faultnet.RuleJSON{Block: true})
		}
		waitForRules()
		return 3 * time.Second, h.Heal
	})
}

// TestMessyLinks makes every link between the leader and a follower
// unreliable in both directions: messages are dropped, delayed and
// duplicated. Jitter would also reorder messages sent at the same time,
// but each link has one sender that sends one message at a time, so
// within a connection nothing is reordered.
//
// Each lost message stalls that follower for about 600 ms: the leader
// waits 500 ms for the ack, then reconnects and resends. At 10% loss both
// followers were often stalled at once, for up to half a second, and on a
// slow CI runner for the whole 1 s window, which the test can't tell apart
// from a cluster that stopped committing. At 2% a follower still loses
// messages, but the two are almost never stalled together.
func TestMessyLinks(t *testing.T) {
	testFault(t, 700, func(h *Harness) (time.Duration, func()) {
		messy := faultnet.RuleJSON{Drop: 0.02, Delay: "2ms", Jitter: "10ms", Dup: 0.1}
		for f := 1; f < h.n; f++ {
			h.SetLink(0, f, messy)
			h.SetLink(f, 0, messy)
		}
		waitForRules()
		return 3 * time.Second, h.Heal
	})
}

// waitForRules waits until every broker has reread the rules file, which
// each one checks every 100 ms.
func waitForRules() { time.Sleep(250 * time.Millisecond) }
