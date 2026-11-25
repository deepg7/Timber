// Package harness runs a real Timber cluster, its brokers and its
// controller, as separate processes on one machine, so tests can crash,
// freeze and cut it apart the way the fault tests do.
//
// Start builds the broker and controller binaries once, gives every
// process a data dir and a shared fault-rules file inside a run dir,
// starts each broker, waits until each accepts connections, starts the
// controller, and waits until the leader it names is serving. Kill,
// Restart, Freeze, Thaw, TearTail, SetRule, SetLink and Heal inject the
// faults; the first four also take the controller.
// FinalLogs heals everything, waits for the logs to agree, stops the
// cluster and returns the logs. While a workload runs, every fault and
// every heal is recorded in its history.
//
// The seed drives TearTail's torn-tail length, every process's fault-rule
// draws and the workload's choices, so a failing run can be replayed with
// the same seed. A failed test keeps its run dir (process logs, data dirs,
// rules) and prints where it is; a passing one is deleted.
package harness

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"math/rand"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"p3/client"
	"p3/controller"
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

// Controller is the index Kill, Restart, Freeze and Thaw take to act on
// the controller instead of a broker.
const Controller = -1

// Harness is one running cluster. The zero value is not usable; call
// Start.
type Harness struct {
	t     *testing.T
	dir   string // the run dir: bin/, logs/, data/, rules.json
	seed  int64
	rng   *rand.Rand
	n     int
	peers []string
	bin   string // the dir holding the broker and controller binaries
	rules map[string]faultnet.RuleJSON
	// Keyed by broker index, or Controller.
	cmds    map[int]*exec.Cmd // nil while a process is stopped
	logF    map[int]*os.File
	stopped map[int]bool

	// rec is the running workload's history, which fault events go into
	// too. nil when no workload is running.
	rec *history.Recorder

	// requestTimeout is how long a client created after it is set waits for
	// a publish to commit before sending it again; 0 means 2 s.
	requestTimeout time.Duration

	// detect is the detection timeout the controller is started with
	// after it is set; 0 means the controller's default.
	detect time.Duration

	// Workload client controls, set by startLoad and cleared on stop.
	// cancel abandons one client like a crashed process; start relaunches
	// it with a fresh client and publisher ID; gate, when not nil, pauses
	// a publisher between publishes until it is closed.
	wlMu         sync.Mutex
	pubCancel    []context.CancelFunc
	pubKilled    []bool
	pubGate      []chan struct{}
	pubStart     []func()
	readerCancel []context.CancelFunc
	readerStart  []func()
}

// Start builds the binaries, starts n brokers as processes, starts the
// controller, and waits until the leader it names is serving. On a new
// cluster every log is empty, and ties go to the lowest ID, so the leader
// is broker 0; tests count on that, and Start fails the test if it is not.
// Broker i listens on port base+i, where base comes from TIMBER_PORT_BASE
// (7000 if unset), so runs that overlap in time can each be given their
// own ports. It fails the test if any broker does not accept connections
// within a few seconds, or no leader is serving within 10 s.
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
		bin:     filepath.Join(dir, "bin"),
		rules:   map[string]faultnet.RuleJSON{},
		cmds:    map[int]*exec.Cmd{},
		logF:    map[int]*os.File{},
		stopped: map[int]bool{},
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

	// With -o naming a dir, go build writes one binary per command into it.
	build := exec.Command("go", "build", "-o", h.bin+string(filepath.Separator), "./cmd/broker", "./cmd/controller")
	build.Dir = ".." // the module root, from this package's directory
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build broker and controller: %v\n%s", err, out)
	}

	if err := os.MkdirAll(filepath.Join(h.dir, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	rulesPath := h.writeRules()
	base := 7000
	if s := os.Getenv("TIMBER_PORT_BASE"); s != "" {
		if base, err = strconv.Atoi(s); err != nil {
			t.Fatalf("TIMBER_PORT_BASE=%q: %v", s, err)
		}
	}
	for i := range n {
		h.peers = append(h.peers, fmt.Sprintf("127.0.0.1:%d", base+i))
	}
	for i := range n {
		h.start(i, rulesPath)
	}
	for i, addr := range h.peers {
		h.waitDial(i, addr, 5*time.Second)
	}
	h.start(Controller, rulesPath)
	if l := h.waitEpochStart(h.n/2+1, 10*time.Second); l != 0 {
		t.Fatalf("the controller named b%d to lead a new cluster, want b0", l)
	}
	return h
}

// waitEpochStart waits until the controller has named a leader and that
// leader's epoch-start record is on at least need logs, and returns the
// leader. With need 1 the leader has just taken over. With need a
// majority it is serving: it acknowledges publishes and answers reads.
func (h *Harness) waitEpochStart(need int, within time.Duration) int {
	h.t.Helper()
	deadline := time.Now().Add(within)
	for {
		epoch, leader, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
		if err != nil {
			h.t.Fatal(err)
		}
		if leader != timber.NoLeader {
			holders := 0
			for i := range h.n {
				recs, err := storage.ReadAll(filepath.Join(h.dir, "data", fmt.Sprintf("b%d", i)))
				if err == nil && slices.ContainsFunc(recs, func(r timber.Record) bool {
					return r.Topic == timber.EpochTopic && r.Epoch == epoch && r.PublisherID == h.name(leader)
				}) {
					holders++
				}
			}
			if holders >= need {
				return leader
			}
		}
		if time.Now().After(deadline) {
			h.t.Fatalf("no leader's epoch-start record was on %d logs within %v (controller state: epoch %d, leader %d)", need, within, epoch, leader)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

// leader returns the broker the controller names as leader now, or
// timber.NoLeader if it names none.
func (h *Harness) leader() int {
	_, leader, err := controller.Saved(filepath.Join(h.dir, "data", "c"))
	if err != nil {
		return timber.NoLeader
	}
	return leader
}

// isLeader reports whether process i is the broker the controller names
// as leader now.
func (h *Harness) isLeader(i int) bool {
	return i != Controller && i == h.leader()
}

// start runs broker i, or the controller, as a process, logging its output
// to the run dir.
func (h *Harness) start(i int, rulesPath string) {
	h.t.Helper()
	name := h.name(i)
	// Append, so a restarted process's log keeps what it printed before the
	// crash.
	logFile, err := os.OpenFile(filepath.Join(h.dir, "logs", name+".log"),
		os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		h.t.Fatal(err)
	}
	if h.logF[i] != nil {
		h.logF[i].Close() // the previous run's process is gone
	}
	h.logF[i] = logFile

	bin, args := "controller", []string{}
	if i != Controller {
		bin, args = "broker", []string{
			"-id", fmt.Sprint(i),
			"-poll-timeout", pollTimeout.String(),
		}
	} else if h.detect != 0 {
		args = []string{"-detect", h.detect.String()}
	}
	cmd := exec.Command(filepath.Join(h.bin, bin), append(args,
		"-peers", strings.Join(h.peers, ","),
		"-data", filepath.Join(h.dir, "data", name),
		"-faults", rulesPath,
		"-seed", fmt.Sprint(h.seed+int64(i)),
	)...)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start %s: %v", name, err)
	}
	h.cmds[i], h.stopped[i] = cmd, false
}

// name returns what process i is called in file names and fault rules:
// b<i> for a broker, c for the controller.
func (h *Harness) name(i int) string {
	if i == Controller {
		return "c"
	}
	return fmt.Sprintf("b%d", i)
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
// Each attempt waits up to 2 s (or h.requestTimeout) for its publish to
// commit before the client sends it again: a publish sent again can be
// stored twice, and some tests count records exactly. A client with a
// name sends through the fault rules for the links <name>->b<i>, and
// brokers reply through b<i>-><name>; an empty name means no faults.
// onResend, if not nil, becomes the client's OnResend.
func (h *Harness) newClient(name string, onResend func(seq uint64)) *client.Client {
	h.t.Helper()
	timeout := h.requestTimeout
	if timeout == 0 {
		timeout = 2 * time.Second
	}
	var faults *faultnet.Net
	if name != "" {
		faults = faultnet.New(name, filepath.Join(h.dir, "rules.json"), h.seed+int64(crc32.ChecksumIEEE([]byte(name))))
		h.t.Cleanup(faults.Close) // after the client closes: cleanups run last first
	}
	c, err := client.New(h.peers, client.Options{
		RequestTimeout: timeout,
		PollTimeout:    pollTimeout,
		Deadline:       5 * time.Second,
		Faults:         faults,
		OnResend:       onResend,
	})
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(func() { c.Close() })
	return c
}

// Kill crashes broker i, or the controller: SIGKILL, no cleanup, like a
// power cut.
func (h *Harness) Kill(i int) {
	h.t.Helper()
	if h.cmds[i] == nil {
		return
	}
	h.fault("kill", h.name(i), false, h.isLeader(i))
	h.cmds[i].Process.Kill() // SIGKILL
	h.cmds[i].Wait()         // reap it
	h.cmds[i] = nil
	h.stopped[i] = true
}

// Restart starts broker i, or the controller, again on its existing data
// dir. A broker must accept connections again before it returns; the
// controller dials out and has no port to wait on.
func (h *Harness) Restart(i int) {
	h.t.Helper()
	h.start(i, filepath.Join(h.dir, "rules.json"))
	if i != Controller {
		h.waitDial(i, h.peers[i], 5*time.Second)
	}
	h.fault("kill", h.name(i), true, false)
}

// Freeze pauses broker i, or the controller, with SIGSTOP; it does nothing
// until Thaw.
func (h *Harness) Freeze(i int) {
	h.t.Helper()
	h.fault("freeze", h.name(i), false, h.isLeader(i))
	if err := h.cmds[i].Process.Signal(syscall.SIGSTOP); err != nil {
		h.t.Fatalf("freeze %s: %v", h.name(i), err)
	}
}

// Thaw resumes a frozen broker or controller with SIGCONT.
func (h *Harness) Thaw(i int) {
	h.t.Helper()
	if err := h.cmds[i].Process.Signal(syscall.SIGCONT); err != nil {
		h.t.Fatalf("thaw %s: %v", h.name(i), err)
	}
	h.fault("freeze", h.name(i), true, false)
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

// SetRule applies rule to each link, named by its sender and receiver:
// "b0->b1", "c->b0", "b0->c", "pub-0->b1" or "b1->pub-0". Every process
// rereads the rules file, so it takes effect within about 100 ms.
func (h *Harness) SetRule(rule faultnet.RuleJSON, links ...string) {
	h.t.Helper()
	for _, link := range links {
		h.fault("link", link, false, false)
		h.rules[link] = rule
	}
	h.writeRules()
}

// SetLink applies rule to the link b<from> -> b<to>.
func (h *Harness) SetLink(from, to int, rule faultnet.RuleJSON) {
	h.t.Helper()
	h.SetRule(rule, fmt.Sprintf("b%d->b%d", from, to))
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
// have the same length or the timeout passes, stops the controller and
// every broker, and returns each broker's log, read with storage.ReadAll.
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
	h.Kill(Controller)
	for i := range h.n {
		h.Kill(i)
	}
	return logs
}
