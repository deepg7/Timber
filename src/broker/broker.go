// Package broker implements the Timber broker: it stores records in a
// storage.Log and serves publishers and readers over TCP, one framed
// timber.Message per request.
//
// A broker takes its role from the controller's heartbeats. Every broker
// tracks the epoch they name, saving a newer one to disk before acting on
// it, and refuses replicated messages from any other epoch. The broker a
// heartbeat names leads that epoch; the others follow.
//
// Taking over, the leader appends an epoch-start record in the reserved
// topic timber.EpochTopic, forgets how far each follower had got, and
// replicates to every follower with one connection each (replicate.go).
// The commit index is the highest count that a majority of brokers have
// checked against the leader's log, but it only moves to a point whose
// last record is from the leader's epoch, so nothing commits until the
// epoch-start record is on a majority. Until then client publishes are
// stored but not acknowledged, and reads wait. A publish is acknowledged
// only once the commit index covers it.
//
// A leader steps down when a heartbeat names another leader or a newer
// epoch, or when a follower refuses it with a newer epoch. Its waiting
// publishes then fail with NotLeader, never acknowledged, and so do reads.
// Followers reply NotLeader to client requests, naming the leader from the
// latest heartbeat; they check each replicated batch against their log
// before storing any of it, and repair a diverged tail by truncating it.
package broker

import (
	"fmt"
	"log"
	"net"
	"sort"
	"sync"
	"time"

	"p3/faultnet"
	"p3/storage"
	"p3/timber"
)

// defaultMaxRecords caps a read batch when the request does not say.
const defaultMaxRecords = 100

// A read reply must fit in one message (16 MiB, see timber/frame.go), and
// record data grows by a third as base64 in JSON. So a batch stops at
// maxBatchBytes of record data, though it always holds at least one
// record, and a reader may ask for at most maxBatchRecords records.
const (
	maxBatchBytes   = 8 << 20
	maxBatchRecords = 1000
)

// Broker is one broker process. Serve handles client connections; it is
// safe for concurrent use.
type Broker struct {
	id          int
	peers       []string
	pollTimeout time.Duration
	log         *storage.Log

	mu       sync.Mutex
	epoch    uint64      // the adopted epoch; a newer one is saved to disk first
	hbLeader int         // the leader the heartbeats name, or NoLeader
	lead     *leadership // nil while this broker follows
	// stored[i] is how far broker i's log has been checked against ours
	// during this leadership; this broker's own entry is its log length.
	stored   []uint64
	commit   uint64        // number of committed records; only grows
	commitCh chan struct{} // closed and replaced when commit moves or a leadership ends

	// appendedCh is closed and replaced whenever the log grows, so the
	// replicators push new records without waiting for their 100 ms tick.
	appendedCh chan struct{}

	quit chan struct{} // closed by Close, stops the leader's replicators

	// faults, when set, applies the per-link rules of its file to every
	// message the broker sends: the leader's Appends and Commits, and each
	// reply to a request that names its sender.
	faults *faultnet.Net
}

// leadership is one stretch of this broker leading an epoch, from taking
// over to stepping down. Leading the same epoch again after stepping down
// is a new leadership.
type leadership struct {
	epoch uint64
	start uint64        // where its epoch-start record is in the log
	done  chan struct{} // closed when it ends
}

// New opens the broker's log in data and prepares it to serve clients.
// This broker is peers[id]. It follows until a heartbeat names it leader.
// A non-empty faults names a fault-rules file (reloaded as it changes,
// seeded with seed); an empty one means no faults.
func New(id int, peers []string, data string, pollTimeout time.Duration, faultsFile string, seed int64) (*Broker, error) {
	l, err := storage.Open(data)
	if err != nil {
		return nil, err
	}
	epoch := l.Epoch() // the epoch a heartbeat saved, kept across restarts
	if epoch == 0 {
		epoch = 1 // a fresh broker starts in the first epoch
	}
	b := &Broker{
		id:          id,
		peers:       peers,
		pollTimeout: pollTimeout,
		log:         l,
		epoch:       epoch,
		hbLeader:    timber.NoLeader,
		stored:      make([]uint64, len(peers)),
		commitCh:    make(chan struct{}),
		appendedCh:  make(chan struct{}),
		quit:        make(chan struct{}),
	}
	if faultsFile != "" {
		b.faults = faultnet.New(fmt.Sprintf("b%d", id), faultsFile, seed)
	}
	return b, nil
}

// takeOver makes this broker the leader of its epoch: it appends the
// epoch-start record, forgets how far each follower had got, since a
// follower's log may differ from ours past the records we checked, and
// starts a replicator per follower. Called with mu held.
func (b *Broker) takeOver() error {
	start := b.log.Len()
	rec := timber.Record{
		GlobalPos:   start,
		Epoch:       b.epoch,
		Topic:       timber.EpochTopic,
		TopicNum:    b.log.TopicLen(timber.EpochTopic),
		PublisherID: fmt.Sprintf("b%d", b.id),
		Seq:         b.epoch,
	}
	if err := b.log.Append([]timber.Record{rec}); err != nil {
		return err
	}
	ld := &leadership{epoch: b.epoch, start: start, done: make(chan struct{})}
	b.lead = ld
	for i := range b.stored {
		b.stored[i] = 0
	}
	b.stored[b.id] = b.log.Len()
	for i := range b.peers {
		if i != b.id {
			go b.replicate(i, ld)
		}
	}
	b.setCommit() // a broker alone is its own majority
	log.Printf("broker %d: leading epoch %d from position %d", b.id, ld.epoch, start)
	return nil
}

// stepDown ends this broker's leadership, if it has one. Its replicators
// stop, and its waiting publishes and reads wake up, see the leadership
// is gone and answer NotLeader. Called with mu held.
func (b *Broker) stepDown() {
	if b.lead == nil {
		return
	}
	log.Printf("broker %d: no longer leading epoch %d", b.id, b.lead.epoch)
	close(b.lead.done)
	b.lead = nil
	b.wakeCommit()
}

// wakeCommit wakes everything waiting on commitCh. Called with mu held.
func (b *Broker) wakeCommit() {
	close(b.commitCh)
	b.commitCh = make(chan struct{})
}

// notLeader is the reply to a client request this broker cannot serve.
// It names the leader from the latest heartbeat, unless that is unknown
// or this broker itself. Called with mu held.
func (b *Broker) notLeader() *timber.NotLeader {
	if b.hbLeader == timber.NoLeader || b.hbLeader == b.id {
		return &timber.NotLeader{}
	}
	return &timber.NotLeader{LeaderAddr: b.peers[b.hbLeader]}
}

// Close stops the replicators and closes the log. It does not stop Serve;
// brokers are stopped by killing the process.
func (b *Broker) Close() error {
	close(b.quit)
	if b.faults != nil {
		b.faults.Close()
	}
	return b.log.Close()
}

// send writes one message with header h on a broker-to-broker connection,
// applying the fault rules for the link when the broker has a rules file.
func (b *Broker) send(conn net.Conn, to string, h timber.Header, msg timber.Message) error {
	if b.faults == nil {
		return timber.WriteFrame(conn, h, msg)
	}
	return b.faults.SendFrame(conn, to, h, msg)
}

// Serve accepts connections until l closes. Each connection runs in its
// own goroutine and carries one request at a time.
func (b *Broker) Serve(l net.Listener) error {
	for {
		conn, err := l.Accept()
		if err != nil {
			return err
		}
		go b.serveConn(conn)
	}
}

// serveConn handles one connection: read a message, handle it, reply.
// Any error (a broken frame, a refused request, a failed write) closes
// the connection, because there is nothing safe to reply with.
//
// A sender numbers its requests on each connection, so a request whose ID
// is not above the last one handled is a copy the link duplicated, or one
// it delayed past a later request. Handling it could store a record twice,
// so it is skipped. Requests without an ID are never skipped.
func (b *Broker) serveConn(conn net.Conn) {
	defer conn.Close()
	var last uint64 // the highest request ID handled on conn
	for {
		h, msg, err := timber.ReadFrame(conn)
		if err != nil {
			return
		}
		if h.ID != 0 {
			if h.ID <= last {
				continue
			}
			last = h.ID
		}
		reply, err := b.handle(msg)
		if err != nil {
			return
		}
		if reply == nil {
			continue // Commit gets no reply
		}
		if err := b.reply(conn, h, reply); err != nil {
			return
		}
	}
}

// reply answers the request with header h. The reply carries the request's
// ID, and goes through the fault rules for the link back to the sender
// when the request names its sender and the broker has a rules file.
func (b *Broker) reply(conn net.Conn, h timber.Header, msg timber.Message) error {
	rh := timber.Header{ID: h.ID}
	if b.faults == nil || h.From == "" {
		return timber.WriteFrame(conn, rh, msg)
	}
	return b.faults.SendFrame(conn, h.From, rh, msg)
}

// handle routes one request to its handler.
func (b *Broker) handle(msg timber.Message) (timber.Message, error) {
	switch m := msg.(type) {
	case *timber.Publish:
		return b.publish(m)
	case *timber.Read:
		return b.read(m)
	case *timber.Append:
		return b.append(m)
	case *timber.Commit:
		return b.applyCommit(m)
	case *timber.Heartbeat:
		return b.heartbeat(m)
	default:
		// Any other message on a client connection is broken.
		return nil, fmt.Errorf("broker: cannot handle %T", msg)
	}
}

// publish stores one record and acknowledges it once committed, if this
// broker still leads in the same leadership then. A publish with an empty
// topic, the reserved topic, or more than timber.MaxRecordSize bytes of
// data, is refused by closing the connection; the client library rejects
// all three before sending.
func (b *Broker) publish(m *timber.Publish) (timber.Message, error) {
	if m.Topic == "" || m.Topic == timber.EpochTopic {
		return nil, fmt.Errorf("broker: cannot publish to topic %q", m.Topic)
	}
	if len(m.Data) > timber.MaxRecordSize {
		return nil, fmt.Errorf("broker: record of %d bytes exceeds the %d-byte limit", len(m.Data), timber.MaxRecordSize)
	}

	b.mu.Lock()
	ld := b.lead
	if ld == nil {
		defer b.mu.Unlock()
		return b.notLeader(), nil
	}
	rec := timber.Record{
		GlobalPos:   b.log.Len(),
		Epoch:       ld.epoch,
		Topic:       m.Topic,
		TopicNum:    b.log.TopicLen(m.Topic),
		Data:        m.Data,
		PublisherID: m.PublisherID,
		Seq:         m.Seq,
	}
	if err := b.log.Append([]timber.Record{rec}); err != nil {
		b.mu.Unlock()
		// Append fsynced before returning, but reported a failure, so the
		// record may or may not be on disk. Refuse everything from now on.
		return nil, err
	}
	b.stored[b.id] = b.log.Len()
	b.setCommit()
	close(b.appendedCh) // wake the replicators: there is something to push
	b.appendedCh = make(chan struct{})

	// A publish is acknowledged only once committed: the follower
	// replicators ack checked counts into setCommit, which wakes this
	// wait. If the leadership ends first, a later leader may replace the
	// record, so it is never acknowledged.
	pos := rec.GlobalPos
	for b.lead == ld && b.commit <= pos {
		ch := b.commitCh
		b.mu.Unlock()
		<-ch
		b.mu.Lock()
	}
	defer b.mu.Unlock()
	if b.lead != ld {
		return b.notLeader(), nil
	}
	return &timber.PublishAck{Topic: rec.Topic, TopicNum: rec.TopicNum, GlobalPos: rec.GlobalPos}, nil
}

// setCommit moves the commit index to the count a majority of brokers
// have checked, and wakes the waiters if it moved. That count is the one
// at (n-1)/2 in the ascending sorted counts. It moves only to a point
// whose last record is from this leadership's epoch: an older record on a
// majority can still be replaced, if a broker that lacks it is chosen
// later, but once a record of this epoch is on a majority, every later
// leader holds it and everything before it. Called with mu held.
func (b *Broker) setCommit() {
	if b.lead == nil {
		return
	}
	counts := append([]uint64(nil), b.stored...)
	sort.Slice(counts, func(i, j int) bool { return counts[i] < counts[j] })
	c := counts[(len(counts)-1)/2]
	if c <= b.commit {
		return
	}
	if rec, err := b.log.Get(c - 1); err != nil || rec.Epoch != b.lead.epoch {
		return
	}
	b.commit = c
	b.wakeCommit()
}

// read answers with committed records from each requested topic, merged
// by global position and capped at MaxRecords and maxBatchBytes. A read
// with nothing to return waits for the commit index to move, up to the poll
// timeout, and then replies with an empty batch. A new leader returns
// nothing until its epoch-start record commits, and a broker that is not
// leading, or stops leading during the wait, answers NotLeader. A read
// naming the reserved topic is refused by closing the connection.
func (b *Broker) read(m *timber.Read) (timber.Message, error) {
	if _, ok := m.Positions[timber.EpochTopic]; ok {
		return nil, fmt.Errorf("broker: cannot read topic %q", timber.EpochTopic)
	}
	max := m.MaxRecords
	if max <= 0 {
		max = defaultMaxRecords
	}
	max = min(max, maxBatchRecords)
	deadline := time.Now().Add(b.pollTimeout)
	for {
		b.mu.Lock()
		if b.lead == nil {
			defer b.mu.Unlock()
			return b.notLeader(), nil
		}
		var recs []timber.Record
		if b.commit > b.lead.start {
			recs = b.committed(m.Positions, max)
		}
		ch := b.commitCh
		b.mu.Unlock()
		if len(recs) > 0 || time.Now().After(deadline) {
			return &timber.ReadBatch{Records: recs}, nil
		}
		select {
		case <-ch:
		case <-time.After(time.Until(deadline)):
		}
	}
}

// committed collects the records a read can serve: for each requested
// topic, its records from the requested number up to the commit index,
// until the batch holds maxBatchBytes of data. Called with mu held.
func (b *Broker) committed(positions map[string]uint64, max int) []timber.Record {
	var all []timber.Record
	size := 0 // bytes of record data in all
	for topic, from := range positions {
		for n := from; uint64(len(all)) < uint64(max); n++ {
			pos, ok := b.log.TopicPos(topic, n)
			if !ok || pos >= b.commit {
				break // not stored yet, or stored but not committed
			}
			rec, err := b.log.Get(pos)
			if err != nil {
				break // storage failed; serve the rest and let the reader retry
			}
			if len(all) > 0 && size+len(rec.Data) > maxBatchBytes {
				break // full; the reader gets this record in its next read
			}
			size += len(rec.Data)
			all = append(all, rec)
		}
	}
	sort.Slice(all, func(i, j int) bool { return all[i].GlobalPos < all[j].GlobalPos })
	if len(all) > max {
		all = all[:max]
	}
	return all
}
