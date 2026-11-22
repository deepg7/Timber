package harness

// Leader-change tests: the controller replaces a leader that crashes or
// freezes under the workload. Publishes must be acknowledged again within
// the detection timeout plus 5 s of the fault, and the run must pass
// checkRun, which also checks that the old leader ends with the same log
// as everyone else once it is back.

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"p3/checker"
	"p3/history"
	"p3/timber"
)

// recoveryLimit is the controller's default detection timeout plus 5 s.
const recoveryLimit = time.Second + 5*time.Second

// waitNewLeader waits until the controller names a leader other than old,
// and that leader is serving, and returns it.
func (h *Harness) waitNewLeader(old int, within time.Duration) int {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for l := h.leader(); l == old || l == timber.NoLeader; l = h.leader() {
		if time.Now().After(deadline) {
			h.t.Fatalf("b%d was not replaced within %v", old, within)
		}
		time.Sleep(25 * time.Millisecond)
	}
	return h.waitServing(time.Until(deadline))
}

// testLeaderFault runs the workload, applies fault to the leader, waits
// until the controller replaces it, lets the new leader take publishes for
// a second, heals the fault, and checks the run.
func testLeaderFault(t *testing.T, seed int64, fault func(h *Harness, leader int) (heal func())) {
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(500 * time.Millisecond)

			old := h.leader()
			heal := fault(h, old)
			nl := h.waitNewLeader(old, 10*time.Second)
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
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}

// TestLeaderKill crashes the leader under load and restarts it once it is
// replaced: it rejoins as a follower.
func TestLeaderKill(t *testing.T) {
	testLeaderFault(t, 800, func(h *Harness, leader int) func() {
		h.Kill(leader)
		return func() { h.Restart(leader) }
	})
}

// TestLeaderFreeze freezes the leader until it is replaced, then thaws it.
// None of the publishes it was holding may be acknowledged, and the
// records only it stored are removed when it rejoins as a follower.
func TestLeaderFreeze(t *testing.T) {
	testLeaderFault(t, 900, func(h *Harness, leader int) func() {
		h.Freeze(leader)
		return func() { h.Thaw(leader) }
	})
}
