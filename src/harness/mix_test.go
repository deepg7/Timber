package harness

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// TestRandomFaults runs the workload under faults drawn from the seed.
// Each round picks one or two processes, brokers or the controller, and
// for each one crashes it, freezes it, cuts it off from everyone, or makes
// every link unreliable; holds that for 0.5 to 2 s; and undoes it. Once
// the rounds end, a leader must be serving and acknowledging publishes,
// and the whole run must pass checkRun. Recovery time is not checked,
// since a round can hit each new leader before it acknowledges anything.
//
// The rounds run for 20 s, 5 s with -short, or TIMBER_DURATION when set.
// For long runs over many seeds:
//
//	TIMBER_DURATION=3m scripts/scenarios.sh TestRandomFaults 20
func TestRandomFaults(t *testing.T) {
	seed := scenarioSeed(t, 2200)
	dur := 20 * time.Second
	if testing.Short() {
		dur = 5 * time.Second
	}
	if s := os.Getenv("TIMBER_DURATION"); s != "" {
		d, err := time.ParseDuration(s)
		if err != nil {
			t.Fatalf("TIMBER_DURATION=%q: %v", s, err)
		}
		dur = d
	}
	for _, n := range sizes() {
		t.Run(fmt.Sprintf("%d brokers", n), func(t *testing.T) {
			h := Start(t, n, seed+int64(n))
			stop := h.StartWorkload()
			procs := []int{Controller}
			for i := range n {
				procs = append(procs, i)
			}

			for end := time.Now().Add(dur); time.Now().Before(end); {
				var undo []func()
				for _, k := range h.rng.Perm(len(procs))[:1+h.rng.Intn(2)] {
					p := procs[k]
					switch h.rng.Intn(4) {
					case 0:
						h.Kill(p)
						undo = append(undo, func() { h.Restart(p) })
					case 1:
						h.Freeze(p)
						undo = append(undo, func() { h.Thaw(p) })
					case 2:
						h.SetRule(block, h.linksOf(h.name(p))...)
					case 3:
						h.SetRule(messy, h.allLinks()...)
					}
				}
				time.Sleep(500*time.Millisecond + time.Duration(h.rng.Intn(1500))*time.Millisecond)
				for _, u := range undo {
					u()
				}
				h.Heal()
				time.Sleep(500*time.Millisecond + time.Duration(h.rng.Intn(500))*time.Millisecond)
			}

			l := h.waitEpochStart(h.n/2+1, 15*time.Second)
			serving := time.Now()
			t.Logf("b%d is serving after the last round", l)
			time.Sleep(time.Second)
			events := stop()
			if ackedBetween(events, serving, time.Now()) == 0 {
				t.Error("no publish was acknowledged after the last round")
			}
			checkRun(t, events, h.FinalLogs(10*time.Second))
		})
	}
}
