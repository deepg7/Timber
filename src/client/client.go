// Package client is the library applications use to talk to Timber.
//
// New returns a Client, which publishes records. A Client's NewReader or
// Resume returns a Reader, which reads committed records and can save
// where it is to a file.
//
// The client is given every broker's address. It finds the leader by
// following NotLeader redirects, and moves to another broker when one
// stops answering, so applications see a broker failure only as a delay.
package client

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"sync/atomic"
	"time"

	"p3/faultnet"
	"p3/timber"
)

// Options tunes a Client. A zero field takes its default.
type Options struct {
	// RequestTimeout bounds one publish attempt at one broker, including
	// the wait for the record to commit. Default 1 s.
	RequestTimeout time.Duration

	// PollTimeout must match the brokers' -poll-timeout: how long a broker
	// holds a read that has nothing to return. A read attempt gives up on
	// a broker after PollTimeout plus RequestTimeout. Default 30 s.
	PollTimeout time.Duration

	// Deadline is how long an operation keeps retrying after its first
	// failed attempt before it returns an error. Default 10 s.
	Deadline time.Duration

	// Faults, if set, carries every request, so the fault rules for the
	// links <name>->b<i> apply to them, where name is what Faults sends as
	// and b<i> is the broker's place in the address list. Requests carry
	// name too, and brokers apply the rules for b<i>-><name> to their
	// replies. The caller closes Faults after the Client.
	Faults *faultnet.Net

	// MaxRecords caps how many records one read returns. 0 lets the broker
	// choose.
	MaxRecords int

	// OnResend, if set, is called with a record's Seq just before Publish
	// sends that record again. Each resend may store another copy, so a
	// test can use this to tell allowed copies from invented ones.
	OnResend func(seq uint64)
}

func (o *Options) setDefaults() {
	if o.RequestTimeout == 0 {
		o.RequestTimeout = time.Second
	}
	if o.PollTimeout == 0 {
		o.PollTimeout = 30 * time.Second
	}
	if o.Deadline == 0 {
		o.Deadline = 10 * time.Second
	}
}

// Client publishes records and creates Readers. Publish calls on one
// Client run one at a time, over one connection.
type Client struct {
	brokers []string
	opts    Options

	// id and seq make up each published record's ID. id is new for every
	// Client, so a restarted publisher never reuses an old ID.
	id  string
	seq atomic.Uint64

	pub *caller // the connection publishes use
}

// New returns a Client for the brokers at the given addresses. It does
// not connect until the first request.
func New(brokers []string, opts Options) (*Client, error) {
	if len(brokers) == 0 {
		return nil, errors.New("client: no broker addresses")
	}
	opts.setDefaults()
	return &Client{
		brokers: brokers,
		opts:    opts,
		id:      rand.Text(),
		pub:     newCaller(brokers, opts.Deadline, opts.Faults),
	}, nil
}

// ID returns the publisher ID this Client puts in every record it
// publishes.
func (c *Client) ID() string { return c.id }

// Publish stores data as the next record in topic and returns where it was
// stored, once the record is committed. The topic is created by its first
// publish. Each Publish that passes the input checks takes the Client's
// next Seq, starting at 0, so a caller publishing one record at a time
// knows the Seq of each record it sends.
//
// If no acknowledgement arrives, Publish sends the same record again, to
// the same or another broker, until Options.Deadline passes. A retried
// record may be stored twice; both copies carry the same PublisherID and
// Seq. If Publish returns an error, the record may or may not be stored.
func (c *Client) Publish(ctx context.Context, topic string, data []byte) (timber.PublishAck, error) {
	if topic == "" {
		return timber.PublishAck{}, errors.New("client: empty topic")
	}
	if topic == timber.EpochTopic {
		return timber.PublishAck{}, fmt.Errorf("client: topic %q is reserved for the brokers", topic)
	}
	if len(data) > timber.MaxRecordSize {
		return timber.PublishAck{}, fmt.Errorf("client: record of %d bytes is over the %d-byte limit", len(data), timber.MaxRecordSize)
	}
	req := &timber.Publish{Topic: topic, Data: data, PublisherID: c.id, Seq: c.seq.Add(1) - 1}
	var beforeRetry func()
	if c.opts.OnResend != nil {
		beforeRetry = func() { c.opts.OnResend(req.Seq) }
	}
	resp, err := c.pub.call(ctx, req, c.opts.RequestTimeout, beforeRetry)
	if err != nil {
		return timber.PublishAck{}, err
	}
	ack, ok := resp.(*timber.PublishAck)
	if !ok {
		return timber.PublishAck{}, fmt.Errorf("client: publish got an unexpected %T reply", resp)
	}
	return *ack, nil
}

// NewReader returns a Reader that starts each topic in from at the given
// topic number. Starting at 0 replays a topic's whole history.
func (c *Client) NewReader(from map[string]uint64) *Reader {
	positions := maps.Clone(from)
	if positions == nil {
		positions = map[string]uint64{} // Next writes to it
	}
	return &Reader{c: c, positions: positions, read: newCaller(c.brokers, c.opts.Deadline, c.opts.Faults)}
}

// Resume returns a Reader that continues right after the records the
// Reader that saved path had returned. If path does not exist, the error
// wraps fs.ErrNotExist.
func (c *Client) Resume(path string) (*Reader, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var from map[string]uint64
	if err := json.Unmarshal(b, &from); err != nil {
		return nil, fmt.Errorf("client: positions file %s: %w", path, err)
	}
	return c.NewReader(from), nil
}

// Close closes the Client's connection. Call it after the last Publish
// returns; to stop a Publish in progress, cancel its context.
func (c *Client) Close() error { return c.pub.close() }
