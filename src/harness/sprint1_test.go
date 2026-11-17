package harness

// What the Sprint 1 fault tests share: the cluster sizes they run with and
// checkRun, which checks a run against S1, S2 and S4 and checks that every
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

// checkRun fails the test if the run broke S1, S2 or S4, or if a broker's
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
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, 100+int64(n))
			stop := h.StartWorkload()
			time.Sleep(time.Second)
			checkRun(t, stop(), h.FinalLogs(10*time.Second))
		})
	}
}
