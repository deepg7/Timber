package harness

// What the fault tests share: the cluster sizes they run with and
// checkRun, which checks a run with the checker and checks that every
// broker ends with the same log. TestNoFaults is the baseline, with the
// workload on a healthy cluster. A fault test does the same, but injects its
// fault while the workload runs and heals it before the check.

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"p3/checker"
	"p3/history"
	"p3/timber"
)

// sizes returns the cluster sizes each test runs with: 3 and 5 brokers, or
// only 3 with -short, which keeps CI fast.
func sizes() []int {
	if testing.Short() {
		return []int{3}
	}
	return []int{3, 5}
}

// brief returns d, or at most 1 s with -short, so faults stay short in CI.
func brief(d time.Duration) time.Duration {
	if testing.Short() {
		return min(d, time.Second)
	}
	return d
}

// ackedBetween counts the publishes acknowledged between from and to.
// checkRun only asks for some acknowledgement in the whole run, which the
// publishes before a fault already give.
func ackedBetween(events []history.Event, from, to time.Time) int {
	n := 0
	for _, e := range events {
		if e.Op == history.Publish && e.Phase == history.OK && e.Time.After(from) && e.Time.Before(to) {
			n++
		}
	}
	return n
}

// followers returns k different followers (brokers 1 to n-1), drawn from
// the seed.
func (h *Harness) followers(k int) []int {
	picked := h.rng.Perm(h.n - 1)[:k]
	for i := range picked {
		picked[i]++
	}
	return picked
}

// testFault runs a test whose fault the majority must ride out. For each
// cluster size it runs the workload, applies fault, keeps it in place for
// as long as fault says, and heals it. Publishes must keep being
// acknowledged while the fault lasts, and the run must pass checkRun.
func testFault(t *testing.T, seed int64, fault func(h *Harness) (keep time.Duration, heal func())) {
	seed = scenarioSeed(t, seed)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(500 * time.Millisecond)

			keep, heal := fault(h)
			// Messages already on their way when the fault started can still
			// commit publishes, so the window that must see acks starts a
			// little later.
			time.Sleep(200 * time.Millisecond)
			from := time.Now()
			time.Sleep(brief(keep))
			to := time.Now()
			heal()
			time.Sleep(time.Second)

			events := stop()
			if ackedBetween(events, from, to) == 0 {
				t.Error("no publish was acknowledged while the fault lasted")
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}

// checkRun fails the test if the checker finds a violation, or if a broker's
// final log differs from the leader's. It also checks the workload itself:
// every operation finished, and something was acknowledged and read, since
// a run that did nothing checks nothing.
func checkRun(t *testing.T, events []history.Event, logs [][]timber.Record) {
	t.Helper()
	for _, v := range checker.Check(events, logs) {
		t.Errorf("%s violated: %s", v.Property, v.Detail)
	}
	for i := 1; i < len(logs); i++ {
		if !reflect.DeepEqual(logs[0], logs[i]) {
			t.Errorf("broker %d's log differs from the leader's", i)
		}
	}

	open := map[string]int{} // per client: invokes minus completions
	acked, read := 0, 0
	for _, e := range events {
		switch e.Phase {
		case history.Invoke:
			open[e.Proc]++
		case history.OK, history.Fail:
			open[e.Proc]--
		}
		if e.Phase == history.OK && e.Op == history.Publish {
			acked++
		}
		if e.Phase == history.OK && e.Op == history.Read {
			read += len(e.Records)
		}
	}
	for proc, n := range open {
		if n != 0 {
			t.Errorf("%s recorded %d more invokes than completions", proc, n)
		}
	}
	if acked == 0 || read == 0 {
		t.Errorf("%d publishes acknowledged and %d records read; the run checked nothing", acked, read)
	}
	t.Logf("%d events: %d publishes acknowledged, %d records read", len(events), acked, read)
}

// TestNoFaults is the baseline: the workload runs on a healthy cluster.
func TestNoFaults(t *testing.T) {
	seed := scenarioSeed(t, 100)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			time.Sleep(time.Second)
			checkRun(t, stop(), h.FinalLogs(10*time.Second))
		})
	}
}

// TestDeliveryTime runs the standard load on a healthy cluster: readers
// must get 99% of records within 100 ms of their acknowledgement.
func TestDeliveryTime(t *testing.T) {
	seed := scenarioSeed(t, 200)
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartStandardLoad()
			time.Sleep(brief(5 * time.Second))
			events := stop()
			for _, v := range checker.CheckProgress(events, checker.Limits{Delivery: 100 * time.Millisecond}) {
				t.Errorf("%s violated: %s", v.Property, v.Detail)
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}
