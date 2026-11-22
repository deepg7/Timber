package harness

import (
	"math/rand"
	"os"
	"strconv"
	"testing"
	"time"

	"p3/checker"
	"p3/history"
)

// Scenario tests run a seeded fault schedule against the workload and hold
// the whole run to the checker. -short keeps one quick seed at 3 brokers;
// scripts/scenarios.sh sweeps seeds through TIMBER_SEED, so the full seed
// counts run locally, not in CI.

// scenarioSeed returns TIMBER_SEED when set, else def, so a script can
// sweep seeds without touching the test.
func scenarioSeed(t *testing.T, def int64) int64 {
	t.Helper()
	if s := os.Getenv("TIMBER_SEED"); s != "" {
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatalf("TIMBER_SEED=%q: %v", s, err)
		}
		return n
	}
	return def
}

// jittered returns from plus a seeded share of a second, so each seed's
// faults land at slightly different moments.
func jittered(rng *rand.Rand, from time.Duration) time.Duration {
	return from + time.Duration(rng.Intn(500))*time.Millisecond
}

// TestPublisherCrashAndResend: crash a publisher mid-publish and start a replacement
// with a new publisher ID, then freeze the leader for longer than the
// clients' request timeout but shorter than the controller's detection
// timeout. In-flight publishes are resent to the frozen leader, which
// stays leader, so on thawing it stores the originals and the resends.
// The checker must see every duplicate covered by a resend event, and the
// final logs identical: durability, real-time order and no invented
// records.
func TestPublisherCrashAndResend(t *testing.T) {
	seed := scenarioSeed(t, 13)
	h := Start(t, 3, seed)
	h.requestTimeout = 250 * time.Millisecond
	stop := h.StartWorkload()
	rng := rand.New(rand.NewSource(seed))

	crash := jittered(rng, brief(2*time.Second))
	h.Apply(Schedule{
		{At: crash, Do: "kill-pub 1"},
		{At: crash + 500*time.Millisecond, Do: "start-pub 1"},
		{At: crash + time.Second, Do: "freeze 0"},
		{At: crash + 1500*time.Millisecond, Do: "thaw 0"},
	})
	events := stop()
	logs := h.FinalLogs(10 * time.Second)
	for _, v := range checker.Check(events, logs) {
		t.Errorf("%s: %s", v.Property, v.Detail)
	}

	// The scenario must have produced what it claims: a resent publish
	// and a record stored twice in the leader's log, or it ran vacuously.
	var resends int
	for _, e := range events {
		if e.Op == history.Publish && e.Phase == history.Resend {
			resends++
		}
	}
	if resends == 0 {
		t.Error("no publish was resent; the scenario exercised nothing")
	}
	type id struct {
		pub string
		seq uint64
	}
	counts := map[id]int{}
	dup := false
	for _, r := range logs[0] {
		k := id{r.PublisherID, r.Seq}
		counts[k]++
		if counts[k] == 2 {
			dup = true
		}
	}
	if !dup {
		t.Error("no record was stored twice; the scenario exercised nothing")
	}
}

// TestReaderCrashBeforeSave: kill a reader after it received records but before it
// saved them, then restart it from its file. It must resume exactly at its
// saved positions (resume without gaps), and the final logs stay
// identical.
func TestReaderCrashBeforeSave(t *testing.T) {
	seed := scenarioSeed(t, 14)
	h := Start(t, 3, seed)
	stop := h.StartWorkload()
	rng := rand.New(rand.NewSource(seed))

	crash := jittered(rng, brief(2*time.Second))
	h.Apply(Schedule{
		{At: crash, Do: "kill-reader 0"},
		{At: crash + time.Second, Do: "restart-reader 0"},
	})
	events := stop()
	for _, v := range checker.Check(events, h.FinalLogs(10*time.Second)) {
		t.Errorf("%s: %s", v.Property, v.Detail)
	}

	// The scenario must have produced a crash with reads on both sides of
	// it, or it ran vacuously.
	restarted, before, after := false, 0, 0
	for _, e := range events {
		if e.Proc != "reader-0" {
			continue
		}
		if e.Op == history.Restart {
			restarted = true
		}
		if e.Op == history.Read && e.Phase == history.OK {
			if restarted {
				after++
			} else {
				before++
			}
		}
	}
	if !restarted || before == 0 || after == 0 {
		t.Errorf("restarted %v, reads before %d, after %d; the scenario exercised nothing", restarted, before, after)
	}
}
