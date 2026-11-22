// Leader-side replication and the follower's Append/Commit handling.
//
// The leader keeps one connection per follower: a reader goroutine
// forwards AppendAcks to the send loop, and the send loop drives both
// Appends and Commits from one goroutine, so frames cannot interleave.
// It sends an Append whenever the follower is behind, waits up to 500 ms
// for its AppendAck, reconnects on timeout or error, and sends a Commit
// when the commit index moves and at least every 100 ms, so a lost Commit
// is repaired by the next tick.
//
// Catch-up and repair are one rule: the leader resends from wherever the
// follower last verified, and the follower checks every batch against its
// log before storing any of it. A batch that starts past its end, or
// whose PrevEpoch is not the epoch of the record before it, is refused
// with UpTo naming where to resend from — the follower's commit point
// when PrevEpoch disagrees, since everything before it is committed and
// every later leader holds it too. Inside a batch that lines up, the
// first overlapping position with another epoch is where an old leader's
// tail begins: the follower truncates its log there and stores the rest.
// The follower acks only what it checked, never its full count.
//
// Every Append and Commit carries a request ID and the leader's name, so
// the follower's acks go through the fault rules for the link back to the
// leader, and the leader can tell the ack to its latest Append from a copy
// the link delayed or duplicated.
package broker

import (
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"p3/timber"
)

const (
	ackTimeout     = 500 * time.Millisecond
	commitInterval = 100 * time.Millisecond
	dialRetry      = 100 * time.Millisecond
	// shortcut: only one Append is in flight per follower. Pipeline several
	// only if the replication benchmark shows this is the bottleneck.
	appendBytes = 1 << 20
)

// replicate keeps follower i current until the broker closes: dial, drive
// one connection until an error, and retry.
func (b *Broker) replicate(i int) {
	for {
		select {
		case <-b.quit:
			return
		default:
		}
		conn, err := net.Dial("tcp", b.peers[i])
		if err != nil {
			select {
			case <-b.quit:
				return
			case <-time.After(dialRetry):
			}
			continue
		}
		err = b.replicateConn(i, conn)
		conn.Close()
		if err == nil {
			return
		}
		select {
		case <-b.quit:
			return
		case <-time.After(dialRetry):
		}
	}
}

// replicateConn drives one leader→follower connection until an error.
// All sends come from this goroutine, so Append and Commit frames cannot
// interleave without a lock.
func (b *Broker) replicateConn(i int, conn net.Conn) error {
	acks := make(chan uint64, 1)
	errs := make(chan error, 2)
	to := fmt.Sprintf("b%d", i)
	var id uint64          // the ID of the last request sent on conn
	var want atomic.Uint64 // the ID of the Append waiting for its ack

	// send writes msg with the next request ID and the leader's name.
	send := func(msg timber.Message) error {
		id++
		return b.send(conn, to, timber.Header{ID: id, From: fmt.Sprintf("b%d", b.id)}, msg)
	}

	// Reader: forward the first ack to the latest Append; exit on any
	// error or conn close. The epoch is checked first, so a refusal from a
	// newer epoch always ends the connection, whatever its ID.
	go func() {
		var forwarded uint64
		for {
			h, msg, err := timber.ReadFrame(conn)
			if err != nil {
				errs <- err
				return
			}
			ack, ok := msg.(*timber.AppendAck)
			if !ok || ack.Epoch != b.curEpoch() {
				errs <- fmt.Errorf("broker: follower %d sent %T", i, msg)
				return
			}
			// An ack to an earlier Append, or a second copy of this one's,
			// is one the link delayed or duplicated. It says less than the
			// follower knows now, and would take the place of the real ack.
			if h.ID != want.Load() || h.ID == forwarded {
				continue
			}
			forwarded = h.ID
			select {
			case acks <- ack.UpTo:
			default:
			}
		}
	}()

	acked := b.storedAt(i) // a hint; the follower's first ack corrects it
	ticker := time.NewTicker(commitInterval)
	defer ticker.Stop()

	for {
		recs, prev := b.recordsSince(acked)
		if len(recs) > 0 {
			want.Store(id + 1) // before sending, so the reader never sees the ack first
			if err := send(&timber.Append{Epoch: b.curEpoch(), PrevEpoch: prev, Records: recs}); err != nil {
				return err
			}
			select {
			case a := <-acks:
				b.setStored(i, a)
				acked = a
			case <-time.After(ackTimeout):
				return fmt.Errorf("broker: follower %d did not ack within %v", i, ackTimeout)
			case err := <-errs:
				return err
			}
			continue
		}

		// The follower is current: wait for something to happen. A new
		// record (appendedCh) sends an Append; the commit index moving
		// (commitCh) sends a Commit; and the tick sends a Commit anyway, so
		// a lost Commit is repaired by the next one. The channel fields are
		// closed and replaced under mu, so snapshot them under mu too.
		b.mu.Lock()
		appendedCh, commitCh := b.appendedCh, b.commitCh
		b.mu.Unlock()
		select {
		case a := <-acks:
			b.setStored(i, a)
			acked = a
		case err := <-errs:
			return err
		case <-appendedCh:
		case <-commitCh:
		case <-ticker.C:
		}
		if err := send(&timber.Commit{Epoch: b.curEpoch(), UpTo: b.commitNow()}); err != nil {
			return err
		}
	}
}

// recordsSince returns the records after global position from, capped at
// about 1 MB, or nil when the follower is current, plus the epoch of the
// record before them (0 when the batch starts the log), which goes in the
// Append's PrevEpoch. Called with no lock held; it takes mu for the whole
// read.
func (b *Broker) recordsSince(from uint64) ([]timber.Record, uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	total := b.log.Len()
	if from >= total {
		return nil, 0
	}
	var prev uint64
	if from > 0 {
		if rec, err := b.log.Get(from - 1); err == nil {
			prev = rec.Epoch
		}
	}
	var recs []timber.Record
	size := 0
	for pos := from; pos < total; pos++ {
		rec, err := b.log.Get(pos)
		if err != nil {
			break
		}
		size += len(rec.Data) + 128 // slack for the JSON frame around the data
		if len(recs) > 0 && size > appendBytes {
			break
		}
		recs = append(recs, rec)
	}
	return recs, prev
}

// curEpoch returns the broker's adopted epoch.
func (b *Broker) curEpoch() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.epoch
}

// setStored records the follower's last acked count and recomputes the
// commit index, which wakes publish waiters and commit senders.
func (b *Broker) setStored(i int, n uint64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if n > b.stored[i] {
		b.stored[i] = n
		b.setCommit()
	}
}

func (b *Broker) storedAt(i int) uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.stored[i]
}

func (b *Broker) commitNow() uint64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.commit
}

// append checks the leader's batch against our log before storing any of
// it, and acks only what it verified — never our full count, since a tail
// left by an old leader may differ. A batch that starts past our end is
// refused with UpTo: our end, so the leader resends from there. A batch
// whose PrevEpoch is not the epoch of our record just before it is
// refused with UpTo: our commit point — everything before it is
// committed, so every later leader holds those records and can resend
// from there. Inside a batch that lines up, the first overlapping
// position whose epoch differs is where an old leader's tail begins: the
// log is truncated there and the rest of the batch stored.
//
// An Append from another epoch is refused with our epoch: a lower one
// tells a replaced leader it is deposed at once, a higher one tells an
// over-eager leader we have not fenced yet — only the controller's
// heartbeat raises the epoch.
func (b *Broker) append(m *timber.Append) (timber.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.Epoch != b.epoch {
		return &timber.AppendAck{Epoch: b.epoch, UpTo: 0, Match: false}, nil
	}
	have := b.log.Len()
	if len(m.Records) == 0 {
		return &timber.AppendAck{Epoch: b.epoch, UpTo: have, Match: false}, nil
	}
	first := m.Records[0].GlobalPos
	if first > have {
		// A gap: nothing to compare against, nothing to store.
		return &timber.AppendAck{Epoch: b.epoch, UpTo: have, Match: false}, nil
	}
	var prev uint64
	if first > 0 {
		rec, err := b.log.Get(first - 1)
		if err != nil {
			return nil, err
		}
		prev = rec.Epoch
	}
	if prev != m.PrevEpoch {
		// Our record before the batch is not the leader's: resending from
		// the commit point is safe, everything before it is committed and
		// every later leader holds it.
		return &timber.AppendAck{Epoch: b.epoch, UpTo: min(b.commit, have), Match: false}, nil
	}
	// Compare only the positions both logs have: a stale resend hint can
	// make the batch end before our log does, and positions past the
	// batch are checked by the batches that cover them.
	for pos := first; pos < min(have, first+uint64(len(m.Records))); pos++ {
		rec, err := b.log.Get(pos)
		if err != nil {
			return nil, err
		}
		if rec.Epoch != m.Records[pos-first].Epoch {
			// This tail is a deposed leader's: drop it and store the
			// leader's rest of the batch.
			if err := b.log.TruncateFrom(pos); err != nil {
				return nil, err
			}
			have = pos
			break
		}
	}
	if first+uint64(len(m.Records)) > have {
		if err := b.log.Append(m.Records[have-first:]); err != nil {
			return nil, err
		}
	}
	return &timber.AppendAck{Epoch: b.epoch, UpTo: first + uint64(len(m.Records)), Match: true}, nil
}

// applyCommit records the leader's commit index. A Commit from another
// epoch is refused like an Append: since Commit has no reply, the
// broker's epoch rides an AppendAck, which the sender's reader will see
// as an error and answer with a reconnect. Followers do not serve reads
// yet, so the commit index is only remembered.
func (b *Broker) applyCommit(m *timber.Commit) (timber.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.Epoch != b.epoch {
		return &timber.AppendAck{Epoch: b.epoch, UpTo: 0, Match: false}, nil
	}
	if m.UpTo > b.commit {
		b.commit = m.UpTo
	}
	return nil, nil
}

// heartbeat adopts the controller's epoch — saving it to disk before
// acting on it — records the leader it names, and replies with the state
// the controller's selection compares: the broker's epoch and view of the
// leader, its log length, and the epoch of its last record (0 for an
// empty log). A lower epoch is refused outright: an epoch already acted
// on is never given up for an old heartbeat.
func (b *Broker) heartbeat(m *timber.Heartbeat) (timber.Message, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if m.Epoch > b.epoch {
		if err := b.log.SaveEpoch(m.Epoch); err != nil {
			return nil, err // unsaved, so not acted on; the controller retries
		}
		b.epoch = m.Epoch
	}
	if m.Epoch == b.epoch {
		b.hbLeader = m.Leader
	}
	var lastEpoch uint64
	if n := b.log.Len(); n > 0 {
		rec, err := b.log.Get(n - 1)
		if err != nil {
			return nil, err
		}
		lastEpoch = rec.Epoch
	}
	return &timber.Status{Epoch: b.epoch, Leader: b.hbLeader, Len: b.log.Len(), LastEpoch: lastEpoch}, nil
}
