// Package broker implements the Timber broker: it stores records in a
// storage.Log and serves publishers and readers over TCP, one framed
// timber.Message per request.
//
// The leader is fixed by a flag until the controller's heartbeats take
// over the role. Every broker tracks the epoch its heartbeats name,
// saving a newer one to disk before acting on it, and refuses replicated
// messages from any other epoch. The leader replicates to every follower
// with one connection each (replicate.go): it sends Appends and Commits,
// and the commit index is the highest count that a majority of brokers
// have stored. A publish is acknowledged only once the commit index
// covers it, so with a majority down, writes stop until they return,
// since no broker replaces a failed leader. Followers reply NotLeader to
// client requests, check each replicated batch against their log before
// storing any of it, and repair a diverged tail by truncating it.
package broker

import (
	"fmt"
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
	leader      int
	peers       []string
	pollTimeout time.Duration
	log         *storage.Log

	mu       sync.Mutex
	epoch    uint64        // the adopted epoch; a newer one is saved to disk first
	hbLeader int           // the leader the heartbeats name, or NoLeader
	stored   []uint64      // stored[i]: how many records broker i holds
	commit   uint64        // number of committed records; only grows
	commitCh chan struct{} // closed and replaced whenever commit moves

	// appendedCh is closed and replaced whenever the log grows, so the
	// replicators push new records without waiting for their 100 ms tick.
	appendedCh chan struct{}

	quit chan struct{} // closed by Close, stops the leader's replicators

	// faults, when set, applies the per-link rules of its file to the
	// leader's broker-to-broker sends. shortcut: follower AppendAcks skip
	// faultnet — leader-direction faults already exercise every recovery
	// path; add ack-direction rules if a test needs them.
	faults *faultnet.Net
}

// New opens the broker's log in data and prepares it to serve clients.
// peers[leader] is the fixed leader; this broker is peers[id].
// A non-empty faults names a fault-rules file (reloaded as it changes,
// seeded with seed); an empty one means no faults.
func New(id, leader int, peers []string, data string, pollTimeout time.Duration, faultsFile string, seed int64) (*Broker, error) {
	log, err := storage.Open(data)
	if err != nil {
		return nil, err
	}
	epoch := log.Epoch() // the epoch a heartbeat saved, kept across restarts
	if epoch == 0 {
		epoch = 1 // a fresh broker starts in the first epoch
	}
	stored := make([]uint64, len(peers))
	stored[id] = log.Len() // records recovered from disk count as stored
	b := &Broker{
		id:          id,
		leader:      leader,
		peers:       peers,
		pollTimeout: pollTimeout,
		log:         log,
		epoch:       epoch,
		hbLeader:    timber.NoLeader,
		stored:      stored,
		commitCh:    make(chan struct{}),
		appendedCh:  make(chan struct{}),
		quit:        make(chan struct{}),
	}
	if faultsFile != "" {
		b.faults = faultnet.New(fmt.Sprintf("b%d", id), faultsFile, seed)
	}
	if id == leader {
		for i := range peers {
			if i != leader {
				go b.replicate(i) // keeps follower i current
			}
		}
	}
	return b, nil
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

// send writes one message on a broker-to-broker connection, applying the
// fault rules for the link when the broker has a rules file.
func (b *Broker) send(conn net.Conn, to string, msg timber.Message) error {
	if b.faults == nil {
		return timber.WriteMessage(conn, msg)
	}
	return b.faults.Send(conn, to, msg)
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
	if b.id != b.leader {
		switch msg.(type) {
		case *timber.Publish, *timber.Read:
			return &timber.NotLeader{LeaderAddr: b.peers[b.leader]}, nil
		}
	}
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

// publish stores one record and acknowledges it once committed. A publish
// with an empty topic, or with more than timber.MaxRecordSize bytes of
// data, is refused by closing the connection; the client library rejects
// both before sending.
func (b *Broker) publish(m *timber.Publish) (timber.Message, error) {
	if m.Topic == "" {
		return nil, fmt.Errorf("broker: empty topic")
	}
	if len(m.Data) > timber.MaxRecordSize {
		return nil, fmt.Errorf("broker: record of %d bytes exceeds the %d-byte limit", len(m.Data), timber.MaxRecordSize)
	}

	b.mu.Lock()
	rec := timber.Record{
		GlobalPos:   b.log.Len(),
		Epoch:       b.epoch,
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
	// replicators ack stored counts into setCommit, which wakes this wait.
	pos := rec.GlobalPos
	for b.commit <= pos {
		ch := b.commitCh
		b.mu.Unlock()
		<-ch
		b.mu.Lock()
	}
	b.mu.Unlock()
	return &timber.PublishAck{Topic: rec.Topic, TopicNum: rec.TopicNum, GlobalPos: rec.GlobalPos}, nil
}

// setCommit recomputes the commit index from the stored counts and wakes
// the waiters if it moved. The count a majority hold is the middle of the
// sorted counts. Called with mu held.
func (b *Broker) setCommit() {
	counts := append([]uint64(nil), b.stored...)
	sort.Slice(counts, func(i, j int) bool { return counts[i] < counts[j] })
	if c := counts[len(counts)/2]; c > b.commit {
		b.commit = c
		close(b.commitCh)
		b.commitCh = make(chan struct{})
	}
}

// read answers with committed records from each requested topic, merged
// by global position and capped at MaxRecords and maxBatchBytes. A read
// with nothing to return waits for the commit index to move, up to the poll
// timeout, and then replies with an empty batch.
func (b *Broker) read(m *timber.Read) (timber.Message, error) {
	max := m.MaxRecords
	if max <= 0 {
		max = defaultMaxRecords
	}
	max = min(max, maxBatchRecords)
	deadline := time.Now().Add(b.pollTimeout)
	for {
		b.mu.Lock()
		recs := b.committed(m.Positions, max)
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
