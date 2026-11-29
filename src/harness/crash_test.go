package harness

// Crash fault tests: a write torn by a crash, and every broker crashing at
// once. Like the other fault tests, each one runs the workload,
// injects its fault, and checks the run with checkRun.

import (
	"fmt"
	"testing"
	"time"
)

// TestTornWrite crashes a broker in the middle of a write: it is killed
// under load, its log is left ending in half a record, and it restarts. A
// follower goes first, then the leader. Each must drop the torn record,
// catch up, and lose nothing that was acknowledged.
func TestTornWrite(t *testing.T) {
	seed := scenarioSeed(t, 200)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			var restarted time.Time
			for _, i := range []int{n - 1, 0} { // a follower, then the leader
				time.Sleep(500 * time.Millisecond)
				h.Kill(i)
				h.TearTail(i)
				h.Restart(i)
				restarted = time.Now()
			}
			time.Sleep(time.Second)

			events := stop()
			if ackedBetween(events, restarted, time.Now()) == 0 {
				t.Error("no publish was acknowledged after the leader restarted")
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}

// TestAllCrash kills every broker at once under load, like a power cut,
// then restarts them one at a time in an order drawn from the seed. No
// acknowledged record may be lost, and the cluster must serve publishes
// again afterwards.
func TestAllCrash(t *testing.T) {
	seed := scenarioSeed(t, 300)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(time.Second)

			for i := range n {
				h.Kill(i)
			}
			order := h.rng.Perm(n)
			t.Logf("restarting in order %v", order)
			for _, i := range order {
				time.Sleep(200 * time.Millisecond)
				h.Restart(i)
			}
			restarted := time.Now()
			time.Sleep(time.Second)

			events := stop()
			if ackedBetween(events, restarted, time.Now()) == 0 {
				t.Error("no publish was acknowledged after every broker restarted")
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}
