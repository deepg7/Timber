// Package history records what clients did during a test run, so the
// checker can compare it with the specification afterwards. A run's
// history is a JSONL file: one Event per line, in the order the events
// happened.
package history

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"p3/timber"
)

// Op is the client operation an event belongs to.
type Op string

const (
	// Publish marks a publisher publishing one record.
	Publish Op = "publish"
	// Read marks a reader asking for its next batch of records.
	Read Op = "read"
	// Save marks a reader saving its positions (Positions) to its file.
	Save Op = "save"
	// Restart marks a reader starting over from its file. Positions is
	// what it loaded, if it loaded anything. The order check starts fresh
	// for that reader.
	Restart Op = "restart"
	// Fault marks the harness injecting or healing a fault. Its Proc is
	// "harness".
	Fault Op = "fault"
)

// Phase says where in an operation an event was recorded.
type Phase string

// The phases an event can have.
const (
	Invoke Phase = "invoke" // the client is about to send the request
	OK     Phase = "ok"     // the request succeeded
	Fail   Phase = "fail"   // the request failed or timed out; it may still have taken effect
	Resend Phase = "resend" // the client is sending a publish again, so it may be stored twice
)

// Event is one step of one client operation. A client records an Invoke
// event before each operation, then an OK or Fail event after it. A
// publish records a Resend event, with its PublisherID and Seq, before
// each attempt after the first.
type Event struct {
	Time  time.Time
	Proc  string // the client that did the operation, e.g. "reader-2"
	Op    Op
	Phase Phase

	// Publish fields. The OK event repeats the record that was sent, so it
	// can be checked without finding its Invoke event, and adds TopicNum
	// and GlobalPos from the acknowledgement.
	Topic       string `json:",omitempty"`
	Data        []byte `json:",omitempty"`
	PublisherID string `json:",omitempty"`
	Seq         uint64 `json:",omitempty"`
	TopicNum    uint64 `json:",omitempty"`
	GlobalPos   uint64 `json:",omitempty"`

	// Read fields. Positions is set on Invoke: the topic number the read
	// starts from in each topic. Records is set on OK: what the read
	// returned. Save and Restart events set Positions too.
	Positions map[string]uint64 `json:",omitempty"`
	Records   []timber.Record   `json:",omitempty"`

	// Fault fields. Kind is "kill", "freeze" or "link". Target is what the
	// fault hit: a broker ("b0"), the controller ("c"), or a link
	// ("b0->b1"). The event that ends a fault repeats Kind and Target and
	// sets Healed. Leader is set when the target was the leader.
	Kind   string `json:",omitempty"`
	Target string `json:",omitempty"`
	Healed bool   `json:",omitempty"`
	Leader bool   `json:",omitempty"`
}

// PublishedRecord returns the record that a publish event describes.
func (e Event) PublishedRecord() timber.Record {
	return timber.Record{
		GlobalPos:   e.GlobalPos,
		Topic:       e.Topic,
		TopicNum:    e.TopicNum,
		Data:        e.Data,
		PublisherID: e.PublisherID,
		Seq:         e.Seq,
	}
}

// Recorder writes events to a history file. It is safe for concurrent use,
// so all the clients in a run can share one.
type Recorder struct {
	mu  sync.Mutex
	f   *os.File
	enc *json.Encoder
}

// Create creates the history file at path, replacing any old one.
func Create(path string) (*Recorder, error) {
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	return &Recorder{f: f, enc: json.NewEncoder(f)}, nil
}

// Record sets e.Time to now and appends e to the file. Taking the time and
// writing under the same lock keeps the file in time order, even with many
// clients recording at once.
func (r *Recorder) Record(e Event) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e.Time = time.Now()
	return r.enc.Encode(e) // one line per event
}

// Close closes the history file.
func (r *Recorder) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.f.Close()
}

// ReadFile returns the events in the history file at path, in file order.
func ReadFile(path string) ([]Event, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	// A Decoder rather than a line scanner, because a line holding a large
	// read batch can be longer than a scanner's buffer.
	dec := json.NewDecoder(f)
	var events []Event
	for {
		var e Event
		err := dec.Decode(&e)
		if errors.Is(err, io.EOF) {
			return events, nil
		}
		if err != nil {
			return nil, fmt.Errorf("history: %s: event %d: %w", path, len(events)+1, err)
		}
		events = append(events, e)
	}
}
