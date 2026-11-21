// Package harness runs a real Timber cluster as separate broker processes
// on one machine, so tests can crash, freeze and cut it apart the way the
// fault tests do.
//
// Start builds the broker binary once, gives every broker a data dir and a
// shared fault-rules file inside a run dir, starts each broker, and waits
// until each accepts connections. Kill, Restart, Freeze, Thaw, TearTail,
// SetLink and Heal inject the faults; FinalLogs heals everything, waits
// for the logs to agree, stops the cluster and returns the logs. While a
// workload runs, every fault and every heal is recorded in its history.
//
// The seed drives TearTail's torn-tail length, the brokers' fault-rule
// draws and the workload's choices, so a failing run can be replayed with
// the same seed. A failed
// test keeps its run dir (broker logs, data dirs, rules) and prints where
// it is; a passing one is deleted.
package harness

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"p3/client"
	"p3/faultnet"
	"p3/history"
	"p3/storage"
	"p3/timber"
)

const (
	// pollTimeout is short so a read parked on a broker that dies does not
	// hold a test for the production 30 s.
	pollTimeout = 2 * time.Second
	// logName is the log file storage keeps in each data dir. It is fixed
	// by the storage package; TearTail needs it to reach the raw file.
	logName = "log"
)

// Harness is one running cluster. The zero value is not usable; call
// Start.
type Harness struct {
	t       *testing.T
	dir     string // the run dir: bin/, logs/, data/, rules.json
	seed    int64
	rng     *rand.Rand
	n       int
	peers   []string
	bin     string
	rules   map[string]faultnet.RuleJSON
	cmds    []*exec.Cmd // nil while a broker is stopped
	logF    []*os.File
	stopped []bool

	// rec is the running workload's history, which fault events go into
	// too. nil when no workload is running.
	rec *history.Recorder
}

// fixedLeader is the broker every broker is told leads.
const fixedLeader = 0

// Start builds the broker binary and starts n brokers as processes. Broker
// 0 is the fixed leader. It fails the test if any broker does not accept
// connections within a few seconds.
func Start(t *testing.T, n int, seed int64) *Harness {
	t.Helper()
	dir, err := os.MkdirTemp("", "timber-run-")
	if err != nil {
		t.Fatal(err)
	}

	h := &Harness{
		t:       t,
		dir:     dir,
		seed:    seed,
		rng:     rand.New(rand.NewSource(seed)),
		n:       n,
		bin:     filepath.Join(dir, "bin", "broker"),
		rules:   map[string]faultnet.RuleJSON{},
		cmds:    make([]*exec.Cmd, n),
		logF:    make([]*os.File, n),
		stopped: make([]bool, n),
	}
	t.Logf("harness: n=%d seed=%d dir=%s", n, seed, dir)

	// A failed test keeps its run dir for debugging; a passing one is
	// deleted. t.Failed() is only final inside cleanup, hence here.
	t.Cleanup(func() {
		for i, cmd := range h.cmds {
			if cmd != nil {
				cmd.Process.Kill()
				cmd.Wait()
				h.cmds[i] = nil
			}
		}
		for _, f := range h.logF {
			f.Close()
		}
		if t.Failed() {
			t.Logf("test failed; keeping run dir %s", dir)
			return
		}
		os.RemoveAll(dir)
	})

	build := exec.Command("go", "build", "-o", h.bin, "./cmd/broker")
	build.Dir = ".." // the module root, from this package's directory
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build broker: %v\n%s", err, out)
	}

	if err := os.MkdirAll(filepath.Join(h.dir, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	rulesPath := h.writeRules()
	for i := range n {
		h.peers = append(h.peers, fmt.Sprintf("127.0.0.1:%d", 7000+i))
	}
	for i := range n {
		h.start(i, rulesPath)
	}
	for i, addr := range h.peers {
		h.waitDial(i, addr, 5*time.Second)
	}
	return h
}

// start runs broker i as a process, logging its output to the run dir.
func (h *Harness) start(i int, rulesPath string) {
	h.t.Helper()
	// Append, so a restarted broker's log keeps what it printed before the
	// crash.
	logFile, err := os.OpenFile(filepath.Join(h.dir, "logs", fmt.Sprintf("b%d.log", i)),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		h.t.Fatal(err)
	}
	if h.logF[i] != nil {
		h.logF[i].Close() // the previous run's process is gone
	}
	h.logF[i] = logFile

	cmd := exec.Command(h.bin,
		"-id", fmt.Sprint(i),
		"-peers", strings.Join(h.peers, ","),
		"-leader", fmt.Sprint(fixedLeader),
		"-data", filepath.Join(h.dir, "data", fmt.Sprintf("b%d", i)),
		"-poll-timeout", pollTimeout.String(),
		"-faults", rulesPath,
		"-seed", fmt.Sprint(h.seed+int64(i)),
	)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start broker %d: %v", i, err)
	}
	h.cmds[i], h.stopped[i] = cmd, false
}

// writeRules marshals the current rules to the shared rules file and
// returns its path. Brokers reread it within 100 ms.
func (h *Harness) writeRules() string {
	h.t.Helper()
	b, err := json.Marshal(h.rules)
	if err != nil {
		h.t.Fatal(err)
	}
	path := filepath.Join(h.dir, "rules.json")
	if err := os.WriteFile(path, b, 0o644); err != nil {
		h.t.Fatal(err)
	}
	return path
}

// waitDial dials addr until it is accepted or the timeout passes.
func (h *Harness) waitDial(i int, addr string, within time.Duration) {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		conn, err := net.Dial("tcp", addr)
		if err == nil {
			conn.Close()
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	h.t.Fatalf("broker %d at %s did not accept connections within %v", i, addr, within)
}

// newClient returns a client for the cluster, closed when the test ends.
// Each attempt waits up to 2 s for its publish to commit before the client
// sends it again: a publish sent again can be stored twice, and some tests
// count records exactly. onResend, if not nil, becomes the client's
// OnResend.
func (h *Harness) newClient(onResend func(seq uint64)) *client.Client {
	h.t.Helper()
	c, err := client.New(h.peers, client.Options{
		RequestTimeout: 2 * time.Second,
		PollTimeout:    pollTimeout,
		Deadline:       5 * time.Second,
		OnResend:       onResend,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close() })
	return c
}

// Kill crashes broker i: SIGKILL, no cleanup, like a power cut.
func (h *Harness) Kill(i int) {
	h.t.Helper()
	if h.cmds[i] == nil {
		return
	}
	h.fault("kill", fmt.Sprintf("b%d", i), false, i == fixedLeader)
	h.cmds[i].Process.Kill() // SIGKILL
	h.cmds[i].Wait()         // reap it
	h.cmds[i] = nil
	h.stopped[i] = true
}

// Restart starts broker i again on its existing data dir.
func (h *Harness) Restart(i int) {
	h.t.Helper()
	h.start(i, filepath.Join(h.dir, "rules.json"))
	h.waitDial(i, h.peers[i], 5*time.Second)
	h.fault("kill", fmt.Sprintf("b%d", i), true, false)
}

// Freeze pauses broker i with SIGSTOP; it answers nothing until Thaw.
func (h *Harness) Freeze(i int) {
	h.t.Helper()
	h.fault("freeze", fmt.Sprintf("b%d", i), false, i == fixedLeader)
	if err := h.cmds[i].Process.Signal(syscall.SIGSTOP); err != nil {
		h.t.Fatalf("freeze broker %d: %v", i, err)
	}
}

// Thaw resumes a frozen broker with SIGCONT.
func (h *Harness) Thaw(i int) {
	h.t.Helper()
	if err := h.cmds[i].Process.Signal(syscall.SIGCONT); err != nil {
		h.t.Fatalf("thaw broker %d: %v", i, err)
	}
	h.fault("freeze", fmt.Sprintf("b%d", i), true, false)
}

// TearTail appends the first k bytes of a valid frame to broker i's log,
// like a crash in the middle of a write. The broker must be stopped; k is
// drawn from the seed, so the same seed tears the same amount.
func (h *Harness) TearTail(i int) {
	h.t.Helper()
	if !h.stopped[i] {
		h.t.Fatalf("TearTail: broker %d is still running; Kill it first", i)
	}
	body, err := json.Marshal(timber.Record{
		GlobalPos: 0, Topic: "torn", TopicNum: 0, Data: []byte("torn tail"),
		PublisherID: "harness", Seq: 0,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	frame := make([]byte, 8+len(body))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(body)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(body))
	copy(frame[8:], body)

	k := 1 + h.rng.Intn(len(frame)-1) // at least 1 byte, never a whole frame
	f, err := os.OpenFile(filepath.Join(h.dir, "data", fmt.Sprintf("b%d", i), logName),
		os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		h.t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(frame[:k]); err != nil {
		h.t.Fatal(err)
	}
	h.t.Logf("TearTail(b%d): appended %d of %d bytes", i, k, len(frame))
}

// SetLink applies rule to the link b<from> -> b<to>. Brokers reread the
// rules file, so it takes effect within about 100 ms.
func (h *Harness) SetLink(from, to int, rule faultnet.RuleJSON) {
	h.t.Helper()
	link := fmt.Sprintf("b%d->b%d", from, to)
	h.fault("link", link, false, false)
	h.rules[link] = rule
	h.writeRules()
}

// Heal clears every fault rule.
func (h *Harness) Heal() {
	h.t.Helper()
	healed := h.rules
	h.rules = map[string]faultnet.RuleJSON{}
	h.writeRules()
	for link := range healed {
		h.fault("link", link, true, false)
	}
}

// fault adds a fault event to the running workload's history, if there is
// one. A fault is recorded just before it starts and just after it heals,
// so its window in the history covers all of it.
func (h *Harness) fault(kind, target string, healed, leader bool) {
	if h.rec == nil {
		return
	}
	h.record(h.rec, history.Event{Proc: "harness", Op: history.Fault, Kind: kind, Target: target, Healed: healed, Leader: leader})
}

// FinalLogs heals all faults, then polls every data dir until all logs
// have the same length or the timeout passes, stops every broker, and
// returns each broker's log, read with storage.ReadAll.
func (h *Harness) FinalLogs(within time.Duration) [][]timber.Record {
	h.t.Helper()
	h.Heal()
	deadline := time.Now().Add(within)
	var logs [][]timber.Record
	for {
		logs = nil
		same := true
		for i := range h.n {
			recs, err := storage.ReadAll(filepath.Join(h.dir, "data", fmt.Sprintf("b%d", i)))
			if err != nil {
				h.t.Fatal(err)
			}
			logs = append(logs, recs)
			if len(recs) != len(logs[0]) {
				same = false
			}
		}
		if same {
			break
		}
		if !time.Now().Before(deadline) {
			lens := make([]string, h.n)
			for i, l := range logs {
				lens[i] = fmt.Sprintf("b%d=%d", i, len(l))
			}
			h.t.Fatalf("logs did not converge within %v (%s)", within, strings.Join(lens, " "))
		}
		time.Sleep(25 * time.Millisecond)
	}
	for i := range h.n {
		h.Kill(i)
	}
	return logs
}
