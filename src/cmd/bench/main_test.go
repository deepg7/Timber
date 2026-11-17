package main

import (
	"context"
	"net"
	"strconv"
	"strings"
	"testing"
	"time"

	"p3/broker"
)

// TestRun benchmarks a one-broker cluster run inside the test, once as
// fast as possible and once at a fixed rate.
func TestRun(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b, err := broker.New(0, 0, []string{ln.Addr().String()}, t.TempDir(), time.Second, "", 1)
	if err != nil {
		t.Fatal(err)
	}
	go b.Serve(ln)
	t.Cleanup(func() { b.Close() })
	brokers := []string{ln.Addr().String()}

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

	row, err := run(context.Background(), brokers, 2, 100, 0, 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if n := records(row); n < 10 {
		t.Errorf("unlimited run published %d records in 1 s: %s", n, row)
	}

	// 20 records/s for 1 s should publish about 20.
	row, err = run(context.Background(), brokers, 2, 100, 20, 0, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if n := records(row); n < 10 || n > 25 {
		t.Errorf("rate-limited run published %d records, want about 20: %s", n, row)
	}
}
