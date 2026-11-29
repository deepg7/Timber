package main

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"p3/broker"
	"p3/timber"
)

// TestRun benchmarks a one-broker cluster run inside the test, once as
// fast as possible and once at a fixed rate.
func TestRun(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(0, []string{ln.Addr().String()}, t.TempDir(), time.Second, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	go b.Serve(ln)
	t.Cleanup(func() { b.Close() })
	brokers := []string{ln.Addr().String()}
	lead(t, brokers[0])

	// records returns the records column of a row, after checking the row
	// has every column.
	records := func(row string) int {
		t.Helper()
		cols := strings.Split(row, ",")
		if want := len(strings.Split(header, ",")); len(cols) != want {
			t.Fatalf("row %q has %d columns, want %d", row, len(cols), want)
		}
		n, err := strconv.Atoi(cols[5])
		if err != nil {
			t.Fatal(err)
		}
		return n
	}

	row, _, err := run(context.Background(), brokers, 2, 100, 0, 0, time.Second, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if n := records(row); n < 10 {
		t.Errorf("unlimited run published %d records in 1 s: %s", n, row)
	}

	// 20 records/s for 1 s should publish about 20.
	row, _, err = run(context.Background(), brokers, 2, 100, 20, 0, time.Second, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if n := records(row); n < 10 || n > 25 {
		t.Errorf("rate-limited run published %d records, want about 20: %s", n, row)
	}
}

// startBenchCluster starts n in-process brokers with replication between
// them, sends each the heartbeat the controller would, naming broker 0
// leader of epoch 1, and returns the peer addresses.
func startBenchCluster(t *testing.T, n int) []string {
	t.Helper()
	var lns []net.Listener
	var peers []string
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		peers = append(peers, ln.Addr().String())
	}
	for i, ln := range lns {
		b, err := broker.New(i, peers, t.TempDir(), time.Second, "", 1)
		if err != nil {
			t.Fatal(err)
		}
		go b.Serve(ln)
		t.Cleanup(func() {
			b.Close()
			ln.Close()
		})
	}
	for _, addr := range peers {
		lead(t, addr)
	}
	return peers
}

// lead sends the broker at addr the heartbeat the controller would, naming
// broker 0 leader of epoch 1.
func lead(t *testing.T, addr string) {
	t.Helper()
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := timber.WriteMessage(conn, &timber.Heartbeat{Epoch: 1, Leader: 0}); err != nil {
		t.Fatal(err)
	}
	if _, err := timber.ReadMessage(conn); err != nil {
		t.Fatal(err)
	}
}

// TestDelivery runs the publisher sweep's shape on 3 brokers at the
// reference load with a waiting reader, over 1, 4 and 16 publishers:
// every row must have all columns, a counted series, and a delivery p99
// that arrived in plausible time, or the run printed nothing useful.
func TestDelivery(t *testing.T) {
	brokers := startBenchCluster(t, 3)
	dur := 5 * time.Second
	if testing.Short() {
		dur = time.Second
	}
	for _, pubs := range []int{1, 4, 16} {
		row, _, err := run(context.Background(), brokers, pubs, 1024, 100, 500*time.Millisecond, dur, "publishers", true)
		if err != nil {
			t.Fatalf("%d publishers: %v", pubs, err)
		}
		cols := strings.Split(row, ",")
		if len(cols) != len(strings.Split(header, ",")) {
			t.Fatalf("%d publishers: row %q has %d columns, want %d", pubs, row, len(cols), len(strings.Split(header, ",")))
		}
		if cols[11] != "publishers" {
			t.Errorf("%d publishers: series %q, want publishers", pubs, cols[11])
		}
		d99, err := strconv.ParseFloat(cols[13], 64)
		if err != nil {
			t.Fatalf("%d publishers: delivery p99 %q: %v", pubs, cols[13], err)
		}
		if d99 <= 0 || d99 > 2000 {
			t.Errorf("%d publishers: delivery p99 %g ms looks wrong", pubs, d99)
		}
	}
}

// TestReplay fills a topic on 3 brokers, replays it with 2 readers while a
// publisher runs, then runs the publisher alone: each row must have every
// column, the replay row a throughput, and the row without readers some
// measured publishes.
func TestReplay(t *testing.T) {
	brokers := startBenchCluster(t, 3)
	if err := fill(context.Background(), brokers, 4, 100, 200); err != nil {
		t.Fatal(err)
	}
	cols := func(row string) []string {
		t.Helper()
		c := strings.Split(row, ",")
		if want := len(strings.Split(replayHeader, ",")); len(c) != want {
			t.Fatalf("row %q has %d columns, want %d", row, len(c), want)
		}
		return c
	}

	row, err := replay(context.Background(), brokers, 2, 200, 1, 100, 20, time.Second, 0)
	if err != nil {
		t.Fatal(err)
	}
	c := cols(row)
	if c[1] != "2" || c[2] != "200" {
		t.Errorf("replay row %q: want 2 readers of 200 records", row)
	}
	if rps, err := strconv.ParseFloat(c[4], 64); err != nil || rps <= 0 {
		t.Errorf("replay row %q: records_per_s %q", row, c[4])
	}

	row, err = replay(context.Background(), brokers, 0, 200, 1, 100, 20, time.Second, 0)
	if err != nil {
		t.Fatal(err)
	}
	c = cols(row)
	if c[2] != "0" || c[4] != "" {
		t.Errorf("row without readers %q: want no records replayed", row)
	}
	if n, err := strconv.Atoi(c[9]); err != nil || n < 5 {
		t.Errorf("row without readers %q: %s publishes in 1 s at 20/s", row, c[9])
	}
}
