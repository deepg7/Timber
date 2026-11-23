package harness

// Leader-change tests: the controller replaces a leader that crashes or
// freezes under the workload, also when new leaders crash as soon as they
// take over, and when the controller crashes or freezes too. Publishes
// must be acknowledged again within the detection timeout plus 5 s of the
// fault, counted from the controller's return if it was down, and the run
// must pass checkRun, which also checks that the old leader ends with the
// same log as everyone else once it is back. Each test takes its seed from
// TIMBER_SEED when set, so scripts/scenarios.sh can sweep seeds.

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"p3/checker"
	"p3/controller"
	"p3/faultnet"
	"p3/history"
	"p3/timber"
)

// recoveryLimit is the controller's default detection timeout plus 5 s.
const recoveryLimit = time.Second + 5*time.Second

// waitNewLeader waits until the controller names a leader other than old,
// and that leader's epoch-start record is on at least need logs, and
// returns it. need 1 means it has just taken over; a majority means it is
// serving.
func (h *Harness) waitNewLeader(old, need int, within time.Duration) int {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for l := h.leader(); l == old || l == timber.NoLeader; l = h.leader() {
		if time.Now().After(deadline) {
			h.t.Fatalf("b%d was not replaced within %v", old, within)
		}
		time.Sleep(25 * time.Millisecond)
	}
	return h.waitEpochStart(need, time.Until(deadline))
}

// waitAppointing waits until the controller has saved an epoch after
// epoch and has not named its leader yet: it is in the middle of
// appointing one.
func (h *Harness) waitAppointing(epoch uint64, within time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for {
		e, l, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
		if err != nil {
			h.t.Fatal(err)
		}
		if e > epoch && l == timber.NoLeader {
			return
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("the controller did not start appointing a leader after epoch %d within %v (saved: epoch %d, leader %d)", epoch, within, e, l)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// stillAppointing fails the test unless the controller's saved state names
// no leader: a test that stopped the controller in the middle of
// appointing one checks this to know it did.
func (h *Harness) stillAppointing() {
	h.t.Helper()
	if _, l, err := controller.Saved(filepath.Join(h.dir, "data", "c")); err != nil || l != timber.NoLeader {
		h.t.Errorf("the controller had named b%d (err %v) before it stopped, so it was not stopped while appointing", l, err)
	}
}

// testLeaderFault runs the workload, applies fault to the leader, waits
// until the controller replaces it, lets the new leader take publishes for
// a second, heals the fault, and checks the run. check, if not nil, then
// checks the history and final logs further.
func testLeaderFault(t *testing.T, seed int64, fault func(h *Harness, leader int) (heal func()), check func(t *testing.T, events []history.Event, logs [][]timber.Record)) {
	seed = scenarioSeed(t, seed)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(jittered(h.rng, 500*time.Millisecond))

			old := h.leader()
			heal := fault(h, old)
			nl := h.waitNewLeader(old, h.n/2+1, 10*time.Second)
			t.Logf("b%d replaced b%d", nl, old)
			time.Sleep(time.Second)
			heal()
			time.Sleep(time.Second)

			events := stop()
			if !slices.ContainsFunc(events, func(e history.Event) bool { return e.Op == history.Fault && e.Leader }) {
				t.Error("no fault was recorded as a leader fault, so the recovery time went unchecked")
			}
			if l := h.leader(); l == old {
				t.Errorf("the controller named b%d again after replacing it", old)
			}
			for _, v := range checker.CheckProgress(events, checker.Limits{Recovery: recoveryLimit}) {
				t.Errorf("%s violated: %s", v.Property, v.Detail)
			}
			logs := h.FinalLogs(10 * time.Second)
			checkRun(t, events, logs)
			if check != nil {
				check(t, events, logs)
			}
		})
	}
}

// TestLeaderKill crashes the leader under load and restarts it once it is
// replaced: it rejoins as a follower.
func TestLeaderKill(t *testing.T) {
	testLeaderFault(t, 800, func(h *Harness, leader int) func() {
		h.Kill(leader)
		return func() { h.Restart(leader) }
	}, nil)
}

// TestLeaderFreeze freezes the leader until it is replaced, then thaws it.
// None of the publishes it was holding may be acknowledged, and the
// records only it stored are removed when it rejoins as a follower.
func TestLeaderFreeze(t *testing.T) {
	testLeaderFault(t, 900, func(h *Harness, leader int) func() {
		h.Freeze(leader)
		return func() { h.Thaw(leader) }
	}, nil)
}

// TestNewLeaderCrashes kills the leader, then kills each new leader as
// soon as it has taken over, three times in a row. While a new leader is
// being chosen, every link between brokers is blocked, so its epoch-start
// record and any publish it takes stay on its own log. Each kill restarts
// the broker killed before it, so a majority stays up, and those brokers
// come back with logs that end in different epochs. The last leader must
// repair them all, losing no acknowledged record. Recovery time is checked
// from the last kill only: each earlier one is followed by another fault
// before anything can be acknowledged.
func TestNewLeaderCrashes(t *testing.T) {
	seed := scenarioSeed(t, 1100)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(jittered(h.rng, 500*time.Millisecond))

			killed := h.leader()
			h.Kill(killed)
			for range 3 {
				for i := range h.n {
					for j := range h.n {
						if i != j {
							h.SetLink(i, j, faultnet.RuleJSON{Block: true})
						}
					}
				}
				waitForRules()
				l := h.waitNewLeader(killed, 1, 10*time.Second)
				t.Logf("b%d took over; killing it", l)
				h.Kill(l)
				h.Heal()
				h.Restart(killed)
				killed = l
			}
			nl := h.waitNewLeader(killed, h.n/2+1, 10*time.Second)
			t.Logf("b%d is serving", nl)
			time.Sleep(time.Second)
			h.Restart(killed)
			time.Sleep(time.Second)

			events := stop()
			last := 0
			for i, e := range events {
				if e.Op == history.Fault && e.Kind == "kill" && e.Leader {
					last = i
				}
			}
			for _, v := range checker.CheckProgress(events[last:], checker.Limits{Recovery: recoveryLimit}) {
				t.Errorf("%s violated: %s", v.Property, v.Detail)
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}

// TestControllerAndLeaderCrash kills the controller and the leader
// together. No leader can be named while the controller is down; once it
// restarts, it resumes naming the leader it saved, finds it gone, and
// replaces it.
func TestControllerAndLeaderCrash(t *testing.T) {
	testLeaderFault(t, 1200, func(h *Harness, leader int) func() {
		h.Kill(Controller)
		h.Kill(leader)
		time.Sleep(jittered(h.rng, 500*time.Millisecond))
		h.Restart(Controller)
		return func() { h.Restart(leader) }
	}, nil)
}

// TestControllerCrashWhileAppointing kills the leader, then kills the
// controller after it has saved a new epoch but before it has named that
// epoch's leader. The restarted controller must start yet another epoch,
// since brokers may have heard the saved one, and appoint a leader for it.
func TestControllerCrashWhileAppointing(t *testing.T) {
	testLeaderFault(t, 1300, func(h *Harness, leader int) func() {
		epoch, _, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
		if err != nil {
			t.Fatal(err)
		}
		h.Kill(leader)
		h.waitAppointing(epoch, 5*time.Second)
		h.Kill(Controller)
		time.Sleep(jittered(h.rng, 500*time.Millisecond))
		h.stillAppointing()
		h.Restart(Controller)
		return func() { h.Restart(leader) }
	}, nil)
}

// TestControllerFreezeWhileAppointing kills the leader, then freezes the
// controller after it has saved a new epoch but before it has named that
// epoch's leader, for longer than the detection timeout. Once thawed, it
// must finish appointing one.
func TestControllerFreezeWhileAppointing(t *testing.T) {
	testLeaderFault(t, 1400, func(h *Harness, leader int) func() {
		epoch, _, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
		if err != nil {
			t.Fatal(err)
		}
		h.Kill(leader)
		h.waitAppointing(epoch, 5*time.Second)
		h.Freeze(Controller)
		time.Sleep(jittered(h.rng, 1500*time.Millisecond))
		h.stillAppointing()
		h.Thaw(Controller)
		return func() { h.Restart(leader) }
	}, nil)
}

// TestClientsFollowNewLeader kills the leader while every client is
// waiting on it. Its links to the followers are blocked first, so each
// publisher's record is stored only on the leader and each reader waits
// with nothing new to read. Each publisher must send its record again,
// with the same publisher ID and Seq, and have it acknowledged by the new
// leader. Each reader's read must go on at the new leader from the
// positions it asked for.
func TestClientsFollowNewLeader(t *testing.T) {
	var oldEpoch uint64
	testLeaderFault(t, 1000, func(h *Harness, leader int) func() {
		for i := range h.n {
			if i != leader {
				h.SetLink(leader, i, faultnet.RuleJSON{Block: true})
			}
		}
		waitForRules()
		time.Sleep(200 * time.Millisecond) // every client is now waiting on the leader
		var err error
		if oldEpoch, _, err = controller.Saved(filepath.Join(h.dir, "data", "c")); err != nil {
			t.Fatal(err)
		}
		h.Kill(leader)
		h.Heal()
		return func() { h.Restart(leader) }
	}, func(t *testing.T, events []history.Event, logs [][]timber.Record) {
		// Find each client's operation in flight at the kill. Events are
		// in the order they happened, so this does not rely on their times.
		kill := slices.IndexFunc(events, func(e history.Event) bool {
			return e.Op == history.Fault && e.Kind == "kill" && e.Leader
		})
		if kill < 0 {
			return // testLeaderFault has reported it
		}
		inFlight := map[string]history.Event{}
		for _, e := range events[:kill] {
			switch e.Phase {
			case history.Invoke:
				inFlight[e.Proc] = e
			case history.OK, history.Fail:
				delete(inFlight, e.Proc)
			}
		}
		if want := faultLoad.publishers + faultLoad.readers; len(inFlight) != want {
			t.Fatalf("%d clients were waiting on the leader when it was killed, want all %d", len(inFlight), want)
		}

		for proc, sent := range inFlight {
			i := kill + slices.IndexFunc(events[kill:], func(e history.Event) bool {
				return e.Proc == proc && (e.Phase == history.OK || e.Phase == history.Fail)
			})
			if i < kill {
				t.Errorf("%s's %s in flight at the kill never finished", proc, sent.Op)
				continue
			}
			done := events[i]
			if done.Phase != history.OK {
				t.Errorf("%s's %s in flight at the kill failed", proc, sent.Op)
				continue
			}

			if sent.Op == history.Publish {
				resent := slices.ContainsFunc(events[kill:i], func(e history.Event) bool {
					return e.Phase == history.Resend && e.PublisherID == sent.PublisherID && e.Seq == sent.Seq
				})
				if !resent {
					t.Errorf("%s's record %s/%d was acknowledged after the kill without being sent again", proc, sent.PublisherID, sent.Seq)
				}
				r := logs[0][done.GlobalPos]
				if r.PublisherID != sent.PublisherID || r.Seq != sent.Seq || r.Epoch <= oldEpoch {
					t.Errorf("%s's record %s/%d was acknowledged at %d, which holds %s/%d from epoch %d; want it from after epoch %d",
						proc, sent.PublisherID, sent.Seq, done.GlobalPos, r.PublisherID, r.Seq, r.Epoch, oldEpoch)
				}
				continue
			}

			if len(done.Records) == 0 {
				t.Errorf("%s's read in flight at the kill returned nothing", proc)
			}
			seen := map[string]bool{}
			for _, r := range done.Records {
				if !seen[r.Topic] && r.TopicNum != sent.Positions[r.Topic] {
					t.Errorf("%s asked for %s#%d but the new leader started it at #%d", proc, r.Topic, sent.Positions[r.Topic], r.TopicNum)
				}
				seen[r.Topic] = true
			}
		}
	})
}
