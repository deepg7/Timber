package harness

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

// A schedule is a seeded fault plan: one step per line, run against the
// clock from when Apply starts, with every step recorded in the workload's
// history alongside the clients' events, so the checker sees the faults
// exactly as the clients experienced them.

// Step is one scheduled action: Do runs at At after the schedule starts.
type Step struct {
	At time.Duration `json:"at"`
	Do string        `json:"do"`
}

// Schedule is a seeded fault plan over a running workload.
type Schedule []Step

// Apply writes s to the run dir, so a failing test leaves behind exactly
// what ran, then runs each step at its time. It returns after the last
// step. Broker steps go through the fault methods, which record their own
// events; workload steps pause or abandon one client and record the event
// themselves.
func (h *Harness) Apply(s Schedule) {
	h.t.Helper()
	b, err := json.Marshal(s)
	if err != nil {
		h.t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(h.dir, "schedule.json"), b, 0o644); err != nil {
		h.t.Fatal(err)
	}
	start := time.Now()
	for _, step := range s {
		if d := step.At - time.Since(start); d > 0 {
			time.Sleep(d)
		}
		h.runStep(step.Do)
	}
}

// runStep performs one step's Do. The verb is one of kill, freeze, thaw,
// restart, heal for a broker (or the controller, kill c), and kill-pub,
// start-pub, freeze-pub, thaw-pub, kill-reader, restart-reader for a
// workload client. All take the client's index; heal takes none.
func (h *Harness) runStep(do string) {
	h.t.Helper()
	f := strings.Fields(do)
	if len(f) == 0 {
		h.t.Fatalf("schedule: empty step")
	}
	var i int
	if len(f) > 1 {
		n, err := strconv.Atoi(f[1])
		if err != nil {
			h.t.Fatalf("schedule: %q: %v", do, err)
		}
		i = n
	}
	switch f[0] {
	case "kill":
		h.Kill(i)
	case "freeze":
		h.Freeze(i)
	case "thaw":
		h.Thaw(i)
	case "restart":
		h.Restart(i)
	case "heal":
		h.Heal()
	case "kill-pub":
		h.fault("kill", fmt.Sprintf("pub-%d", i), false, false)
		h.killPublisher(i)
	case "start-pub":
		h.startPub(i)
		h.fault("kill", fmt.Sprintf("pub-%d", i), true, false)
	case "freeze-pub":
		h.fault("freeze", fmt.Sprintf("pub-%d", i), false, false)
		h.freezePublisher(i)
	case "thaw-pub":
		h.thawPublisher(i)
		h.fault("freeze", fmt.Sprintf("pub-%d", i), true, false)
	case "kill-reader":
		h.fault("kill", fmt.Sprintf("reader-%d", i), false, false)
		h.killReader(i)
	case "restart-reader":
		h.restartReader(i)
		h.fault("kill", fmt.Sprintf("reader-%d", i), true, false)
	default:
		h.t.Fatalf("schedule: unknown step %q", do)
	}
}
