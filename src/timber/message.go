// Package timber holds the wire protocol shared by all Timber processes:
// the message structs and the length-prefixed JSON framing used on TCP
// connections. Only the Go standard library is used, per the proposal.
package timber

import "encoding/json"

// MaxRecordSize is the largest Data a record may carry. Clients check it
// before sending, and brokers reject larger publishes.
const MaxRecordSize = 1 << 20

// Record is one record in the global log. A committed record never changes
// (S1, S3): its identity across topics is GlobalPos and within its topic is
// (Topic, TopicNum). A retried publish carries the same (PublisherID, Seq)
// as the original, so duplicates are detectable (S6).
type Record struct {
	GlobalPos   uint64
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

// PublishAck tells the publisher the record is committed (S4) and reports
// the numbers the record carries. A retried publish may be stored a second
// time with new numbers (S6 bounds when that can happen).
type PublishAck struct {
	Topic     string
	TopicNum  uint64
	GlobalPos uint64
}

// Append replicates records from the leader to a follower.
type Append struct {
	Epoch   uint64
	Records []Record // Records[i].GlobalPos == Records[0].GlobalPos + i
}

// AppendAck tells the leader how many records this follower has stored.
// UpTo is exclusive: records 0..UpTo-1 are on disk, so 0 also covers the
// empty log. The follower always reports its full count, which is how a
// restarted or wiped follower tells the leader where to resume.
type AppendAck struct {
	Epoch uint64
	UpTo  uint64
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

func (*Publish) isMessage()    {}
func (*PublishAck) isMessage() {}
func (*Append) isMessage()     {}
func (*AppendAck) isMessage()  {}
func (*Commit) isMessage()     {}
func (*Read) isMessage()       {}
func (*ReadBatch) isMessage()  {}
func (*NotLeader) isMessage()  {}

const (
	typePublish    = "publish"
	typePublishAck = "publish_ack"
	typeAppend     = "append"
	typeAppendAck  = "append_ack"
	typeCommit     = "commit"
	typeRead       = "read"
	typeReadBatch  = "read_batch"
	typeNotLeader  = "not_leader"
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
}

// Envelope is the on-wire form of a message: a type tag plus the
// JSON-encoded struct.
type Envelope struct {
	Type string          `json:"type"`
	Msg  json.RawMessage `json:"msg"`
}
