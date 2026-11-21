package timber

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"reflect"
	"testing"
)

func sampleMessages() map[string]Message {
	return map[string]Message{
		"publish":     &Publish{Topic: "orders", Data: []byte("order-1"), PublisherID: "pub-1", Seq: 7},
		"publish_ack": &PublishAck{Topic: "orders", TopicNum: 3, GlobalPos: 9},
		"append": &Append{Epoch: 2, PrevEpoch: 1, Records: []Record{
			{GlobalPos: 8, Epoch: 2, Topic: "orders", TopicNum: 2, Data: []byte("a"), PublisherID: "pub-1", Seq: 6},
			{GlobalPos: 9, Epoch: 2, Topic: "orders", TopicNum: 3, Data: []byte("order-1"), PublisherID: "pub-1", Seq: 7},
		}},
		"append_ack": &AppendAck{Epoch: 2, UpTo: 9, Match: true},
		"commit":     &Commit{Epoch: 2, UpTo: 9},
		"read":       &Read{Positions: map[string]uint64{"orders": 3, "payments": 0}, MaxRecords: 100},
		"read_batch": &ReadBatch{Records: []Record{
			{GlobalPos: 9, Topic: "orders", TopicNum: 3, Data: []byte("order-1")},
		}},
		"not_leader": &NotLeader{LeaderAddr: "127.0.0.1:9000"},
		"heartbeat":  &Heartbeat{Epoch: 3, Leader: NoLeader},
		"status":     &Status{Epoch: 3, Leader: 1, Len: 10, LastEpoch: 2},
	}
}

var messageNames = []string{
	"publish", "publish_ack", "append", "append_ack",
	"commit", "read", "read_batch", "not_leader",
	"heartbeat", "status",
}

func TestRoundTrip(t *testing.T) {
	all := sampleMessages()
	var buf bytes.Buffer
	for _, name := range messageNames {
		if err := WriteMessage(&buf, all[name]); err != nil {
			t.Fatalf("write %s: %v", name, err)
		}
	}
	for _, name := range messageNames {
		got, err := ReadMessage(&buf)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		if !reflect.DeepEqual(got, all[name]) {
			t.Errorf("%s: round trip changed the message:\n got %#v\nwant %#v", name, got, all[name])
		}
	}
	if _, err := ReadMessage(&buf); !errors.Is(err, io.EOF) {
		t.Errorf("stream not drained: err = %v", err)
	}
}

func TestHeader(t *testing.T) {
	var buf bytes.Buffer
	want := Header{ID: 42, From: "b1"}
	if err := WriteFrame(&buf, want, &Status{Epoch: 3, Leader: 1}); err != nil {
		t.Fatal(err)
	}
	if err := WriteMessage(&buf, &Heartbeat{Epoch: 3, Leader: 1}); err != nil {
		t.Fatal(err)
	}
	h, msg, err := ReadFrame(&buf)
	if err != nil {
		t.Fatal(err)
	}
	if h != want {
		t.Errorf("header = %+v, want %+v", h, want)
	}
	if _, ok := msg.(*Status); !ok {
		t.Errorf("message = %T, want *Status", msg)
	}
	if h, _, err := ReadFrame(&buf); err != nil || h != (Header{}) {
		t.Errorf("WriteMessage header = %+v, %v; want empty", h, err)
	}
}

func TestBadLengths(t *testing.T) {
	var buf bytes.Buffer

	buf.Write([]byte{0, 0, 0, 0})
	if _, err := ReadMessage(&buf); err == nil {
		t.Error("zero length: expected error")
	}

	buf.Reset()
	buf.Write([]byte{0xff, 0xff, 0xff, 0xff})
	if _, err := ReadMessage(&buf); err == nil {
		t.Error("oversize length: expected error")
	}

	// Header promises more bytes than follow.
	buf.Reset()
	writeRaw(t, &buf, []byte(`{"type":"publish","msg":{}}`))
	body := buf.Bytes()[4:]
	buf.Reset()
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)+1))
	buf.Write(hdr[:])
	buf.Write(body[:len(body)/2])
	if _, err := ReadMessage(&buf); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Errorf("truncated body: err = %v", err)
	}

	buf.Reset()
	if _, err := ReadMessage(&buf); !errors.Is(err, io.EOF) {
		t.Errorf("empty stream: err = %v", err)
	}
}

func TestMalformedFrames(t *testing.T) {
	cases := []struct{ name, body string }{
		{"unknown type", `{"type":"nope","msg":{}}`},
		{"missing type", `{}`},
		{"bad json", `{`},
		{"payload not json", `{"type":"publish","msg":zzz}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			writeRaw(t, &buf, []byte(tc.body))
			if _, err := ReadMessage(&buf); err == nil {
				t.Fatal("expected error, got nil")
			}
		})
	}
}

func TestWriteTooLarge(t *testing.T) {
	// 1 MiB records are legal, so the guard only trips past the framing cap;
	// base64 inflates this payload past it.
	big := &Publish{Topic: "t", Data: make([]byte, maxMessageSize)}
	var buf bytes.Buffer
	if err := WriteMessage(&buf, big); err == nil {
		t.Error("expected error for oversize message")
	}
}

func writeRaw(t *testing.T, w io.Writer, body []byte) {
	t.Helper()
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(len(body)))
	if _, err := w.Write(hdr[:]); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write(body); err != nil {
		t.Fatal(err)
	}
}
