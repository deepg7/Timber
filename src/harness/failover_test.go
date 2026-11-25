package harness

// The failover-window benchmark: how long publishes go unacknowledged
// after the leader crashes, and where that time goes, for a range of
// controller detection timeouts.

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"testing"
	"time"

	"p3/controller"
	"p3/timber"
)

// TestFailoverWindow runs the standard load's publishers on 3 brokers and
// crashes the leader again and again, each time after a 1 s warm-up, for
// each detection timeout. The window runs from the crash to the first
// acknowledgement after it. It is split into detection, until the
// controller starts a new epoch; appointment, until it saves the new
// leader; and first commit, until a publish is acknowledged. The crashed
// broker restarts before the next warm-up.
//
// It logs one CSV row per timeout, and fails if any window is longer than
// the recovery limit: the detection timeout plus 5 s. -short runs 250 ms
// and 1 s, otherwise 250 ms, 500 ms, 1 s and 2 s, each with TIMBER_CRASHES
// crashes (10 if unset). The full sweep:
//
//	TIMBER_CRASHES=100 go test -run TestFailoverWindow -v -timeout 0 ./harness
func TestFailoverWindow(t *testing.T) {
	detects := []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second}
	if testing.Short() {
		detects = []time.Duration{250 * time.Millisecond, time.Second}
	}
	crashes := 10
	if s := os.Getenv("TIMBER_CRASHES"); s != "" {
		var err error
		if crashes, err = strconv.Atoi(s); err != nil || crashes < 1 {
			t.Fatalf("TIMBER_CRASHES=%q: want a positive number", s)
		}
	}

	t.Log("detect_ms,crashes,min_ms,p50_ms,p99_ms,max_ms,detection_p50_ms,appointment_p50_ms,first_commit_p50_ms")
	for _, d := range detects {
		t.Run(d.String(), func(t *testing.T) {
			h := Start(t, 3, 2300)
			// The controller takes its detection timeout when it starts.
			h.detect = d
			h.Kill(Controller)
			h.Restart(Controller)
			acks := h.publishAtStandardLoad(t)

			wait := d + 10*time.Second
			var windows, detections, appointments, commits []time.Duration
			for range crashes {
				time.Sleep(time.Second) // warm-up; the broker restarted last catches up
				_, epoch, old := h.waitSaved(func(_ uint64, l int) bool { return l != timber.NoLeader }, wait)

				killed := time.Now()
				h.Kill(old)
				fenced, _, _ := h.waitSaved(func(e uint64, _ int) bool { return e > epoch }, wait)
				appointed, _, _ := h.waitSaved(func(e uint64, l int) bool { return e > epoch && l != timber.NoLeader }, wait)
				// Only the new leader can acknowledge after it is appointed;
				// an earlier one could be a late reply from the crashed leader.
				first, ok := acks.firstAfter(appointed, killed.Add(wait))
				if !ok {
					t.Fatalf("no publish was acknowledged within %v of crashing b%d", wait, old)
				}
				h.Restart(old)

				windows = append(windows, first.Sub(killed))
				detections = append(detections, fenced.Sub(killed))
				appointments = append(appointments, appointed.Sub(fenced))
				commits = append(commits, first.Sub(appointed))
			}

			ms := func(d time.Duration) int64 { return d.Milliseconds() }
			median := func(ds []time.Duration) int64 {
				slices.Sort(ds)
				return ms(ds[len(ds)/2])
			}
			slices.Sort(windows)
			n := len(windows)
			t.Logf("%d,%d,%d,%d,%d,%d,%d,%d,%d", ms(d), n,
				ms(windows[0]), ms(windows[n/2]), ms(windows[(n*99+99)/100-1]), ms(windows[n-1]),
				median(detections), median(appointments), median(commits))
			if limit := d + 5*time.Second; windows[n-1] > limit {
				t.Errorf("longest window %v, over the recovery limit of %v", windows[n-1], limit)
			}
		})
	}
}

// waitSaved polls the controller's saved state until ok holds for it, and
// returns when that was first seen, and the state. It fails the test after
// within.
func (h *Harness) waitSaved(ok func(epoch uint64, leader int) bool, within time.Duration) (time.Time, uint64, int) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for {
		epoch, leader, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
		now := time.Now()
		if err != nil {
			h.t.Fatal(err)
		}
		if ok(epoch, leader) {
			return now, epoch, leader
		}
		if now.After(deadline) {
			h.t.Fatalf("controller state still epoch %d, leader %d after %v", epoch, leader, within)
		}
		time.Sleep(time.Millisecond)
	}
}

// ackTimes records when each publish was acknowledged.
type ackTimes struct {
	mu    sync.Mutex
	times []time.Time
}

func (a *ackTimes) add(at time.Time) {
	a.mu.Lock()
	a.times = append(a.times, at)
	a.mu.Unlock()
}

// firstAfter waits until a publish is acknowledged after t, and returns
// when the first one was. It gives up at deadline. Later calls ask about
// later times, so it forgets everything recorded so far once it answers.
func (a *ackTimes) firstAfter(t, deadline time.Time) (time.Time, bool) {
	for time.Now().Before(deadline) {
		a.mu.Lock()
		var first time.Time
		for _, at := range a.times {
			if at.After(t) && (first.IsZero() || at.Before(first)) {
				first = at
			}
		}
		if !first.IsZero() {
			a.times = nil
		}
		a.mu.Unlock()
		if !first.IsZero() {
			return first, true
		}
		time.Sleep(time.Millisecond)
	}
	return time.Time{}, false
}

// publishAtStandardLoad runs the standard load's publishers until the test
// ends, without recording a history, and returns when each publish was
// acknowledged. The times stay in memory, so they keep the monotonic clock
// and a wall-clock jump does not skew a window.
func (h *Harness) publishAtStandardLoad(t *testing.T) *ackTimes {
	t.Helper()
	acks := &ackTimes{}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	every := time.Duration(float64(standardLoad.publishers) / standardLoad.rate * float64(time.Second))
	data := bytes.Repeat([]byte("x"), standardLoad.size)
	for range standardLoad.publishers {
		c := h.newClient("", nil)
		wg.Go(func() {
			tick := time.NewTicker(every)
			defer tick.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-tick.C:
				}
				if _, err := c.Publish(ctx, "failover", data); err == nil {
					acks.add(time.Now())
				}
			}
		})
	}
	// Registered after the clients, so it runs before they close.
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})
	return acks
}
