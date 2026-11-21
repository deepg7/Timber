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
// Catch-up is self-correcting with no repair logic: the follower always
// acks its full stored count, the leader resends from wherever the
// follower reports being, and the follower skips what it already has.
// With a fixed leader there is no divergence to repair: the leader fsyncs
// before it sends, so no follower ever holds a record the leader lacks.
package broker

import (
	"fmt"
	"net"
	"time"

	"p3/timber"
)

const (
	epoch          = 1 // the leader is fixed, so the epoch never changes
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

	// Reader: forward AppendAcks; exit on any error or conn close.
	go func() {
		for {
			msg, err := timber.ReadMessage(conn)
			if err != nil {
				errs <- err
				return
			}
			ack, ok := msg.(*timber.AppendAck)
			if !ok || ack.Epoch != epoch {
				errs <- fmt.Errorf("broker: follower %d sent %T", i, msg)
				return
			}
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
		recs := b.recordsSince(acked)
		if len(recs) > 0 {
			if err := b.send(conn, fmt.Sprintf("b%d", i), &timber.Append{Epoch: epoch, Records: recs}); err != nil {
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
		if err := b.send(conn, fmt.Sprintf("b%d", i), &timber.Commit{Epoch: epoch, UpTo: b.commitNow()}); err != nil {
			return err
		}
	}
}

// recordsSince returns the records after global position from, capped at
// about 1 MB, or nil when the follower is current. Called with no lock
// held; it takes mu for the whole read.
func (b *Broker) recordsSince(from uint64) []timber.Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	total := b.log.Len()
	if from >= total {
		return nil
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
	return recs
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

// append stores what the leader pushed that we lack, then always reports
// the broker's full stored count — which is how the leader learns where a
// restarted or wiped follower really is. A batch starting past our log
// would leave a gap, so we store nothing and still ack our count. With a
// fixed leader no log diverges (the leader fsyncs before it sends), so
// there is nothing to repair.
func (b *Broker) append(m *timber.Append) (timber.Message, error) {
	if m.Epoch != epoch {
		return nil, nil // fenced: an old leader's Appends are ignored, no reply
	}
	b.mu.Lock()
	have := b.log.Len()
	if n := len(m.Records); n > 0 {
		first := m.Records[0].GlobalPos
		skip := uint64(0)
		if first < have {
			skip = have - first
		}
		if first <= have && skip < uint64(n) {
			if err := b.log.Append(m.Records[skip:]); err != nil {
				b.mu.Unlock()
				return nil, err // storage latched the error; close the connection
			}
		}
	}
	n := b.log.Len()
	b.mu.Unlock()
	return &timber.AppendAck{Epoch: epoch, UpTo: n}, nil
}

// applyCommit records the leader's commit index. Followers do not serve
// reads, so for now this is only remembered.
func (b *Broker) applyCommit(m *timber.Commit) (timber.Message, error) {
	if m.Epoch != epoch {
		return nil, nil // fenced, no reply
	}
	b.mu.Lock()
	if m.UpTo > b.commit {
		b.commit = m.UpTo
	}
	b.mu.Unlock()
	return nil, nil
}
