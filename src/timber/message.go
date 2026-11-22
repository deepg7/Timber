// Package timber holds the wire protocol shared by all Timber processes:
// the message structs and the length-prefixed JSON framing used on TCP
// connections. Only the Go standard library is used.
package timber

import "encoding/json"

// MaxRecordSize is the largest Data a record may carry. Clients check it
// before sending, and brokers reject larger publishes.
const MaxRecordSize = 1 << 20

// Record is one record in the global log. A committed record never
// changes: its identity across topics is GlobalPos and within its topic is
// (Topic, TopicNum). A retried publish carries the same (PublisherID, Seq)
// as the original, so duplicates are detectable.
//
// Epoch is the epoch of the leader that stored the record. Each epoch has
// one leader, and a leader only appends, so (GlobalPos, Epoch) names
// exactly one record.
type Record struct {
	GlobalPos   uint64
	Epoch       uint64
	Topic       string
	TopicNum    uint64
	Data        []byte
	PublisherID string
	Seq         uint64
}

// Message is any struct sent over a Timber connection. The isMessage marker
// seals the interface to the types below.
type Message interface{ isMessage() }

// Publish is a client's request to store one record in Topic.
type Publish struct {
	Topic       string
	Data        []byte
	PublisherID string
	Seq         uint64
}

// PublishAck tells the publisher the record is committed and reports the
// numbers the record carries. A retried publish may be stored a second
// time with new numbers, but only a retried one.
type PublishAck struct {
	Topic     string
	TopicNum  uint64
	GlobalPos uint64
}

// Append replicates records from the leader to a follower. PrevEpoch is
// the epoch of the record just before the batch (0 when the batch starts
// the log), so the follower can check that its log lines up with the
// leader's before storing anything.
type Append struct {
	Epoch     uint64
	PrevEpoch uint64
	Records   []Record // Records[i].GlobalPos == Records[0].GlobalPos + i
}

// AppendAck answers an Append. UpTo is exclusive, so 0 also covers the
// empty log. With Match, the follower checked the batch against its log
// and holds records 0..UpTo-1 as the leader has them. Without it, the
// batch did not line up and UpTo is where the leader should resend from.
// Epoch is the follower's own epoch, so a leader from an older epoch
// learns it was replaced. For now followers leave Match unset and always
// report their full count.
type AppendAck struct {
	Epoch uint64
	UpTo  uint64
	Match bool
}

// Commit tells a follower that records 0..UpTo-1 are committed (UpTo is
// exclusive). Only committed records are acknowledged to publishers or
// served to readers.
type Commit struct {
	Epoch uint64
	UpTo  uint64
}

// Read asks for committed records. Positions gives the next topic number
// to read per topic (orders from #3 and payments from #0). A read with
// nothing available long-polls until a matching record commits; callers
// bound it with the connection deadline. MaxRecords caps the batch
// (0 = broker default).
type Read struct {
	Positions  map[string]uint64
	MaxRecords int
}

// ReadBatch returns committed records, in order within each topic.
type ReadBatch struct {
	Records []Record
}

// NotLeader is sent by a broker that cannot serve a client request.
// Empty LeaderAddr means the leader is not known yet; retry this broker
// later.
type NotLeader struct {
	LeaderAddr string
}

// NoLeader is the Leader value while no leader is known or appointed.
const NoLeader = -1

// EpochTopic is the reserved topic of the record a broker appends when it
// takes over as leader. Brokers refuse client publishes and reads that
// name it.
const EpochTopic = "__epoch__"

// Heartbeat is sent by the controller to every broker at a fixed interval.
// It names the current epoch and its leader by broker ID, or NoLeader
// while the controller is choosing one. A broker saves a newer epoch to
// disk before acting on it.
type Heartbeat struct {
	Epoch  uint64
	Leader int
}

// Status is a broker's reply to every Heartbeat. Epoch and Leader are the
// broker's own view. Len and LastEpoch (the epoch of its last record, 0
// for an empty log) are what the controller compares to choose a new
// leader.
type Status struct {
	Epoch     uint64
	Leader    int
	Len       uint64
	LastEpoch uint64
}

func (*Publish) isMessage()    {}
func (*PublishAck) isMessage() {}
func (*Append) isMessage()     {}
func (*AppendAck) isMessage()  {}
func (*Commit) isMessage()     {}
func (*Read) isMessage()       {}
func (*ReadBatch) isMessage()  {}
func (*NotLeader) isMessage()  {}
func (*Heartbeat) isMessage()  {}
func (*Status) isMessage()     {}

const (
	typePublish    = "publish"
	typePublishAck = "publish_ack"
	typeAppend     = "append"
	typeAppendAck  = "append_ack"
	typeCommit     = "commit"
	typeRead       = "read"
	typeReadBatch  = "read_batch"
	typeNotLeader  = "not_leader"
	typeHeartbeat  = "heartbeat"
	typeStatus     = "status"
)

func typeName(msg Message) string {
	switch msg.(type) {
	case *Publish:
		return typePublish
	case *PublishAck:
		return typePublishAck
	case *Append:
		return typeAppend
	case *AppendAck:
		return typeAppendAck
	case *Commit:
		return typeCommit
	case *Read:
		return typeRead
	case *ReadBatch:
		return typeReadBatch
	case *NotLeader:
		return typeNotLeader
	case *Heartbeat:
		return typeHeartbeat
	case *Status:
		return typeStatus
	default:
		panic("timber: unregistered message type") // unreachable: Message is sealed
	}
}

var messageByName = map[string]func() Message{
	typePublish:    func() Message { return &Publish{} },
	typePublishAck: func() Message { return &PublishAck{} },
	typeAppend:     func() Message { return &Append{} },
	typeAppendAck:  func() Message { return &AppendAck{} },
	typeCommit:     func() Message { return &Commit{} },
	typeRead:       func() Message { return &Read{} },
	typeReadBatch:  func() Message { return &ReadBatch{} },
	typeNotLeader:  func() Message { return &NotLeader{} },
	typeHeartbeat:  func() Message { return &Heartbeat{} },
	typeStatus:     func() Message { return &Status{} },
}

// Header is what the envelope carries next to the message. ID numbers a
// request on its connection, and a reply carries the ID of its request,
// so a duplicated request or a stale reply can be recognized. From names
// the sender as the fault rules do ("b0", "c", or a client's name). The
// zero Header sets neither.
type Header struct {
	ID   uint64 `json:"id,omitempty"`
	From string `json:"from,omitempty"`
}

// Envelope is the on-wire form of a message: a type tag, the header, and
// the JSON-encoded struct.
type Envelope struct {
	Type string `json:"type"`
	Header
	Msg json.RawMessage `json:"msg"`
}
