package main

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"p3/storage"
	"p3/timber"
)

// fakeCluster runs a one-broker stand-in for a cluster and returns its
// address. It stores publishes and serves reads from them. A read that
// finds nothing new gets an empty batch after a short pause, as from a
// broker whose poll timed out.
func fakeCluster(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	var mu sync.Mutex
	var log []timber.Record
	handle := func(m timber.Message) timber.Message {
		mu.Lock()
		defer mu.Unlock()
		switch m := m.(type) {
		case *timber.Publish:
			var n uint64
			for _, r := range log {
				if r.Topic == m.Topic {
					n++
				}
			}
			r := timber.Record{GlobalPos: uint64(len(log)), Topic: m.Topic, TopicNum: n,
				Data: m.Data, PublisherID: m.PublisherID, Seq: m.Seq}
			log = append(log, r)
			return &timber.PublishAck{Topic: r.Topic, TopicNum: r.TopicNum, GlobalPos: r.GlobalPos}
		case *timber.Read:
			var out []timber.Record
			for _, r := range log {
				if from, ok := m.Positions[r.Topic]; ok && r.TopicNum >= from {
					out = append(out, r)
				}
			}
			return &timber.ReadBatch{Records: out}
		}
		return nil
	}

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				for {
					h, req, err := timber.ReadFrame(conn)
					if err != nil {
						return
					}
					resp := handle(req)
					if b, ok := resp.(*timber.ReadBatch); ok && len(b.Records) == 0 {
						time.Sleep(10 * time.Millisecond)
					}
					if resp == nil || timber.WriteFrame(conn, timber.Header{ID: h.ID}, resp) != nil {
						return
					}
				}
			}()
		}
	}()
	return ln.Addr().String()
}

// timberCmd runs the CLI with args and stdin, and returns what it printed.
func timberCmd(t *testing.T, stdin string, args ...string) string {
	t.Helper()
	var out bytes.Buffer
	if err := run(context.Background(), args, strings.NewReader(stdin), &out); err != nil {
		t.Fatalf("timber %s: %v", strings.Join(args, " "), err)
	}
	return out.String()
}

func TestPublishAndRead(t *testing.T) {
	b := fakeCluster(t)

	// One record per argument, then one per line of stdin.
	if got, want := timberCmd(t, "", "publish", "-b", b, "-t", "orders", "o0", "o1"), "orders#0 @0\norders#1 @1\n"; got != want {
		t.Errorf("publish args printed %q, want %q", got, want)
	}
	if got, want := timberCmd(t, "p0\n", "publish", "-b", b, "-t", "payments"), "payments#0 @2\n"; got != want {
		t.Errorf("publish stdin printed %q, want %q", got, want)
	}

	// read prints what is there, saves its place, and exits once caught up.
	pos := filepath.Join(t.TempDir(), "pos.json")
	got := timberCmd(t, "", "read", "-b", b, "-from", "orders=1,payments=0", "-pos", pos)
	if want := `^orders#1 @1 \S+/1 "o1"\npayments#0 @2 \S+/0 "p0"\n$`; !regexp.MustCompile(want).MatchString(got) {
		t.Errorf("read printed %q, want orders#1 and payments#0", got)
	}

	// Run again with the same -pos file, it continues where it stopped.
	timberCmd(t, "", "publish", "-b", b, "-t", "orders", "o2")
	got = timberCmd(t, "", "read", "-b", b, "-from", "orders=0", "-pos", pos)
	if want := `^orders#2 @3 \S+/0 "o2"\n$`; !regexp.MustCompile(want).MatchString(got) {
		t.Errorf("resumed read printed %q, want only orders#2", got)
	}

	// A damaged positions file is an error, not a silent restart from -from.
	if err := os.WriteFile(pos, []byte("{"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background(), []string{"read", "-b", b, "-from", "orders=0", "-pos", pos}, nil, &bytes.Buffer{}); err == nil {
		t.Error("read with a damaged -pos file: expected an error")
	}
}

func TestDump(t *testing.T) {
	dir := t.TempDir()
	l, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	err = l.Append([]timber.Record{
		{GlobalPos: 0, Topic: "orders", TopicNum: 0, Data: []byte("two\nlines"), PublisherID: "p", Seq: 0},
		{GlobalPos: 1, Topic: "payments", TopicNum: 0, Data: []byte("x"), PublisherID: "p", Seq: 1},
	})
	if err != nil {
		t.Fatal(err)
	}
	l.Close()

	got := timberCmd(t, "", "dump", "-data", dir)
	if want := "orders#0 @0 p/0 \"two\\nlines\"\npayments#0 @1 p/1 \"x\"\n"; got != want {
		t.Errorf("dump printed %q, want %q", got, want)
	}
	if err := run(context.Background(), []string{"dump", "-data", filepath.Join(dir, "typo")}, nil, &bytes.Buffer{}); err == nil {
		t.Error("dump of a missing directory: expected an error")
	}
}

func TestParseFrom(t *testing.T) {
	got, err := parseFrom("orders=3,payments=0")
	if err != nil || len(got) != 2 || got["orders"] != 3 || got["payments"] != 0 {
		t.Errorf("parseFrom = %v, %v; want orders=3 payments=0", got, err)
	}
	for _, bad := range []string{"orders", "orders=", "=3", "orders=x", "orders=-1", "orders=1,"} {
		if _, err := parseFrom(bad); err == nil {
			t.Errorf("parseFrom(%q): expected an error", bad)
		}
	}
}
