package harness

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	"p3/client"
	"p3/controller"
	"p3/faultnet"
	"p3/storage"
	"p3/timber"
)

// clientRecords returns recs without the leaders' epoch-start records.
func clientRecords(recs []timber.Record) []timber.Record {
	return slices.DeleteFunc(slices.Clone(recs), func(r timber.Record) bool { return r.Topic == timber.EpochTopic })
}

// firstCopies returns recs with only the first copy of each publish. A
// publish the client sent again after a timeout may be stored twice, which
// the system allows; the copies share a publisher ID and sequence number.
func firstCopies(recs []timber.Record) []timber.Record {
	type publish struct {
		id  string
		seq uint64
	}
	seen := map[publish]bool{}
	var out []timber.Record
	for _, r := range recs {
		if p := (publish{r.PublisherID, r.Seq}); !seen[p] {
			seen[p] = true
			out = append(out, r)
		}
	}
	return out
}

func publish(t *testing.T, c *client.Client, topic, data string) timber.PublishAck {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	ack, err := c.Publish(ctx, topic, []byte(data))
	if err != nil {
		t.Fatalf("publish %q: %v", data, err)
	}
	return ack
}

// TestKillRestart crashes a follower and brings it back: the dead broker
// refuses connections, publishes keep being acked by the remaining
// majority, the restarted broker serves again, and all three logs
// converge to identical copies. This is the -short smoke test.
func TestKillRestart(t *testing.T) {
	h := Start(t, 3, scenarioSeed(t, 1))
	c := h.newClient("", nil)

	publish(t, c, "orders", "before")
	h.Kill(1)
	if conn, err := net.Dial("tcp", h.peers[1]); err == nil {
		conn.Close()
		t.Fatal("killed broker 1 still accepts connections")
	}
	publish(t, c, "orders", "during") // leader + follower 2 still commit
	h.Restart(1)
	publish(t, c, "orders", "after")

	logs := h.FinalLogs(5 * time.Second)
	for i := range logs[1:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after restart", 1+i)
		}
	}
	if n := len(clientRecords(logs[0])); n != 3 {
		t.Fatalf("leader log has %d published records, want 3", n)
	}
}

// TestControllerKillFreeze kills, restarts, freezes and thaws the
// controller under the workload. The cluster must not notice, and the
// restarted controller must carry on from what it saved: the same leader
// if it had named one, or else the next epoch.
func TestControllerKillFreeze(t *testing.T) {
	h := Start(t, 3, scenarioSeed(t, 5))
	stop := h.StartWorkload()

	dir := filepath.Join(h.dir, "data", "c")
	waitSaved := func(what string, ok func(epoch uint64, leader int) bool) (uint64, int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for {
			epoch, leader, err := controller.Saved(dir)
			if err != nil {
				t.Fatal(err)
			}
			if ok(epoch, leader) {
				return epoch, leader
			}
			if time.Now().After(deadline) {
				t.Fatalf("controller saved epoch %d, leader %d; want %s", epoch, leader, what)
			}
			time.Sleep(25 * time.Millisecond)
		}
	}

	epoch, leader := waitSaved("an epoch", func(e uint64, _ int) bool { return e > 0 })
	h.Kill(Controller)
	h.Restart(Controller)
	if leader == timber.NoLeader {
		epoch++
	}
	waitSaved(fmt.Sprintf("epoch %d, leader %d", epoch, leader), func(e uint64, l int) bool {
		return e == epoch && l == leader
	})

	h.Freeze(Controller)
	time.Sleep(500 * time.Millisecond)
	h.Thaw(Controller)
	time.Sleep(500 * time.Millisecond)

	checkRun(t, stop(), h.FinalLogs(10*time.Second))
}

// TestFreezeThaw freezes the leader: a publish inside the freeze gets no
// reply within half a second, and after the thaw publishes work again.
// Both records end up in every log once. The freeze is shorter than the
// controller's detection timeout, so the leader is not replaced.
func TestFreezeThaw(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, scenarioSeed(t, 2))
	c := h.newClient("", nil)

	h.Freeze(0)
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	_, err := c.Publish(ctx, "orders", []byte("frozen"))
	cancel()
	if err == nil {
		t.Fatal("publish to a frozen leader got a reply within 500 ms")
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish to frozen leader: got %v, want a deadline timeout", err)
	}

	h.Thaw(0)
	publish(t, c, "orders", "thawed")

	// The leader still handles the frozen publish once thawed. The client
	// gave up on it and closed that connection, so the thawed publish came
	// on a new one, and either can land first.
	deadline := time.Now().Add(5 * time.Second)
	for {
		l0, err := storage.ReadAll(filepath.Join(h.dir, "data", "b0"))
		if err != nil {
			t.Fatal(err)
		}
		if len(clientRecords(l0)) >= 2 || time.Now().After(deadline) {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	for i, l := range h.FinalLogs(5 * time.Second) {
		var got []string
		for _, r := range clientRecords(l) {
			got = append(got, string(r.Data))
		}
		slices.Sort(got)
		if !slices.Equal(got, []string{"frozen", "thawed"}) {
			t.Errorf("b%d holds %q, want frozen and thawed once each", i, got)
		}
	}
}

// TestTearTail crashes a follower, tears its log tail, and restarts it:
// recovery drops the torn record, the broker comes back with the same
// number of records as before the tear, and the cluster converges.
func TestTearTail(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, scenarioSeed(t, 3))
	c := h.newClient("", nil)
	for k := range 5 {
		publish(t, c, "orders", fmt.Sprintf("rec-%d", k))
	}

	h.Kill(2)
	h.TearTail(2)
	h.Restart(2)

	logs := h.FinalLogs(5 * time.Second)
	if n := len(clientRecords(logs[2])); n != 5 {
		t.Fatalf("torn broker recovered with %d published records, want the 5 complete ones", n)
	}
	for i := range logs[2:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after a torn tail", 1+i)
		}
	}
}

// TestBlockedLinkCatchUp proves the -faults plumbing end to end: a rule
// blocking b0->b1 starves follower 1 while the leader and follower 2 keep
// committing, and after Heal the blocked follower catches up to an
// identical log.
func TestBlockedLinkCatchUp(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, scenarioSeed(t, 4))
	c := h.newClient("", nil)
	publish(t, c, "orders", "first")

	h.SetLink(0, 1, faultnet.RuleJSON{Block: true})
	// Brokers reread the rules file every 100 ms; wait past that so the
	// block is in force before the publishes, or they race the reload.
	time.Sleep(250 * time.Millisecond)
	publish(t, c, "orders", "second")
	publish(t, c, "orders", "third")

	// The leader and follower 2 hold all three; follower 1 is starved.
	l0, err := storage.ReadAll(filepath.Join(h.dir, "data", "b0"))
	if err != nil {
		h.t.Fatal(err)
	}
	if n := len(clientRecords(l0)); n != 3 {
		t.Fatalf("leader log has %d published records, want 3", n)
	}
	l1, err := storage.ReadAll(filepath.Join(h.dir, "data", "b1"))
	if err != nil {
		h.t.Fatal(err)
	}
	if n := len(clientRecords(l1)); n >= 3 {
		t.Fatalf("blocked follower 1 has %d published records, want fewer than 3", n)
	}

	h.Heal()
	logs := h.FinalLogs(5 * time.Second)
	for i := range logs[1:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after healing", 1+i)
		}
	}
	if n := len(clientRecords(logs[1])); n != 3 {
		t.Fatalf("follower 1 caught up to %d published records, want 3", n)
	}
}

// TestBlockedAckLink blocks only b1->b0, the direction follower 1's acks
// travel, with follower 2 down. Follower 1 still receives and stores the
// record, but the leader never hears so, and nothing commits. Once the
// link heals, the record commits and publishes are acknowledged again.
func TestBlockedAckLink(t *testing.T) {
	if testing.Short() {
		t.Skip("process-heavy; TestKillRestart covers the harness in CI")
	}
	h := Start(t, 3, scenarioSeed(t, 7))
	c := h.newClient("", nil)
	publish(t, c, "orders", "first")

	h.Kill(2)
	h.SetLink(1, 0, faultnet.RuleJSON{Block: true})
	time.Sleep(250 * time.Millisecond) // past the brokers' 100 ms rules reload
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	_, err := c.Publish(ctx, "orders", []byte("unacked"))
	cancel()
	if err == nil {
		t.Fatal("a publish was acknowledged though no follower's ack could reach the leader")
	}
	l1, err := storage.ReadAll(filepath.Join(h.dir, "data", "b1"))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(clientRecords(l1)); n != 2 {
		t.Fatalf("follower 1 holds %d published records, want 2: the block should stop only its acks", n)
	}

	h.Heal()
	h.Restart(2)
	publish(t, c, "orders", "after")
	logs := h.FinalLogs(5 * time.Second)
	for i := range logs[1:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's after healing", 1+i)
		}
	}
	var got []string
	for _, r := range clientRecords(logs[0]) {
		got = append(got, string(r.Data))
	}
	if want := []string{"first", "unacked", "after"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("leader's log holds %q, want %q", got, want)
	}
}

// TestClientLinkBlocked blocks one client's link to the leader. The other
// brokers send it back to the leader, so its publishes fail and none is
// stored, while another client still publishes. Once the link heals, the
// first client publishes again. Both clients give up on an attempt after
// 500 ms, so a slow commit can store a publish twice; the log is compared
// with one copy of each.
func TestClientLinkBlocked(t *testing.T) {
	h := Start(t, 3, scenarioSeed(t, 6))
	faults := faultnet.New("pub", filepath.Join(h.dir, "rules.json"), h.seed)
	t.Cleanup(faults.Close)
	newClient := func(faults *faultnet.Net) *client.Client {
		c, err := client.New(h.peers, client.Options{
			RequestTimeout: 500 * time.Millisecond,
			PollTimeout:    pollTimeout,
			Deadline:       2 * time.Second,
			Faults:         faults,
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c
	}
	cut, other := newClient(faults), newClient(nil)

	publish(t, cut, "orders", "before")
	h.rules["pub->b0"] = faultnet.RuleJSON{Block: true}
	h.writeRules()
	time.Sleep(250 * time.Millisecond) // the client rereads the rules every 100 ms
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	_, err := cut.Publish(ctx, "orders", []byte("blocked"))
	cancel()
	if err == nil {
		t.Fatal("a publish over the blocked link to the leader was acknowledged")
	}
	publish(t, other, "orders", "other")

	h.Heal()
	time.Sleep(250 * time.Millisecond)
	publish(t, cut, "orders", "after")

	logs := h.FinalLogs(5 * time.Second)
	for i := range logs[1:] {
		if !reflect.DeepEqual(logs[0], logs[1+i]) {
			t.Fatalf("broker %d's log differs from the leader's", 1+i)
		}
	}
	var got []string
	for _, r := range firstCopies(clientRecords(logs[0])) {
		got = append(got, string(r.Data))
	}
	if want := []string{"before", "other", "after"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("leader's log holds %q, want %q", got, want)
	}
}
