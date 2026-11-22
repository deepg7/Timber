package client

import (
	"context"
	"fmt"
	"net"
	"slices"
	"sync"
	"time"

	"p3/faultnet"
	"p3/timber"
)

// retryDelay is the pause between failed attempts, so a client whose
// brokers are all down does not spin.
const retryDelay = 50 * time.Millisecond

// caller sends requests to the leader, one at a time over one connection,
// and handles everything that can go wrong on the way: redirects, brokers
// that are down or silent, and cancellation. A Client's publishes and each
// Reader have their own caller, so a parked read never holds up a publish.
type caller struct {
	brokers  []string
	deadline time.Duration
	faults   *faultnet.Net // nil means no faults

	mu   sync.Mutex // held for a whole call, so requests never overlap on conn
	i    int        // index in brokers of the broker tried last from the list
	addr string     // the broker requests go to: brokers[i], or a redirect target
	conn net.Conn   // open connection to addr, or nil
	id   uint64     // the ID of the last request sent
}

func newCaller(brokers []string, deadline time.Duration, faults *faultnet.Net) *caller {
	return &caller{brokers: brokers, deadline: deadline, faults: faults, addr: brokers[0]}
}

// call sends req and returns the reply. It retries until a broker other
// than a NotLeader answers, ctx is done, or attempts have been failing for
// longer than the deadline. Each attempt may take up to attemptTimeout.
// beforeRetry, if not nil, runs before every attempt after the first.
func (c *caller) call(ctx context.Context, req timber.Message, attemptTimeout time.Duration, beforeRetry func()) (timber.Message, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	var failingSince time.Time // when the first failed attempt ended
	for {
		if !failingSince.IsZero() && beforeRetry != nil {
			beforeRetry()
		}
		resp, err := c.try(ctx, req, attemptTimeout)
		if err == nil {
			nl, redirect := resp.(*timber.NotLeader)
			if !redirect {
				return resp, nil
			}
			// Not the leader. Go to the leader it names, or, if it does not
			// know one yet, try the next broker. Either way this counts as
			// a failed attempt, so a redirect loop still ends.
			err = fmt.Errorf("client: %s is not the leader", c.addr)
			c.drop()
			if nl.LeaderAddr != "" {
				c.addr = nl.LeaderAddr
			} else {
				c.next()
			}
		} else {
			// The broker is down, cut off or too slow. Try the next one.
			c.drop()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			c.next()
		}

		if failingSince.IsZero() {
			failingSince = time.Now()
		}
		if time.Since(failingSince) > c.deadline {
			return nil, fmt.Errorf("client: no leader answered for %v: %w", c.deadline, err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(retryDelay):
		}
	}
}

// try makes one attempt: connect if needed, send req, and wait for the
// reply.
func (c *caller) try(ctx context.Context, req timber.Message, timeout time.Duration) (timber.Message, error) {
	if c.conn == nil {
		d := net.Dialer{Timeout: timeout}
		conn, err := d.DialContext(ctx, "tcp", c.addr)
		if err != nil {
			return nil, err
		}
		c.conn = conn
	}
	// A parked read can wait for a long time. If ctx is cancelled, closing
	// the connection makes the blocked read return at once.
	conn := c.conn
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer func() {
		// Cancelled just as the reply arrived: conn is closed, so drop it.
		if !stop() {
			c.drop()
		}
	}()

	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		return nil, err
	}
	c.id++
	if err := c.send(conn, timber.Header{ID: c.id}, req); err != nil {
		return nil, err
	}
	// A reply with another ID answers an earlier request: a copy the link
	// duplicated. Taking it would answer this request with the wrong reply.
	for {
		h, resp, err := timber.ReadFrame(conn)
		if err != nil || h.ID == c.id {
			return resp, err
		}
	}
}

// send writes req to conn, through the fault rules for the link to the
// broker when the caller has them. The link is named by the broker's place
// in the list, or by its address if a redirect named one not in the list.
func (c *caller) send(conn net.Conn, h timber.Header, req timber.Message) error {
	if c.faults == nil {
		return timber.WriteFrame(conn, h, req)
	}
	to := c.addr
	if i := slices.Index(c.brokers, c.addr); i >= 0 {
		to = fmt.Sprintf("b%d", i)
	}
	h.From = c.faults.Name()
	return c.faults.SendFrame(conn, to, h, req)
}

// next moves to the next broker in the list, wrapping around.
func (c *caller) next() {
	c.i = (c.i + 1) % len(c.brokers)
	c.addr = c.brokers[c.i]
}

// drop closes the connection. A connection that failed or was redirected
// may still deliver a late reply, so it is never reused.
func (c *caller) drop() {
	if c.conn != nil {
		c.conn.Close()
		c.conn = nil
	}
}

func (c *caller) close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.drop()
	return nil
}
