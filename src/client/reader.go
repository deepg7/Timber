package client

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"

	"p3/timber"
)

// Reader reads committed records from a set of topics, in order within
// each topic. It remembers where it is in each topic, and can save that
// to a file and resume from it after a restart. A Reader is not safe for
// concurrent use.
type Reader struct {
	c *Client
	// positions[t] is the next topic number to read in topic t.
	positions map[string]uint64
	read      *caller // a Reader's own connection, separate from publishes
}

// Next returns the next committed records, waiting until at least one is
// available. The batch is in order within each topic, and the Reader moves
// past every record in it.
func (r *Reader) Next(ctx context.Context) ([]timber.Record, error) {
	for {
		req := &timber.Read{Positions: r.positions, MaxRecords: r.c.opts.MaxRecords}
		resp, err := r.read.call(ctx, req, r.c.opts.PollTimeout+r.c.opts.RequestTimeout, nil)
		if err != nil {
			return nil, err
		}
		batch, ok := resp.(*timber.ReadBatch)
		if !ok {
			return nil, fmt.Errorf("client: read got an unexpected %T reply", resp)
		}
		// An empty batch means the broker's poll timed out with nothing
		// new. Ask again.
		if len(batch.Records) == 0 {
			continue
		}
		for _, rec := range batch.Records {
			r.positions[rec.Topic] = rec.TopicNum + 1
		}
		return batch.Records, nil
	}
}

// Positions returns the next topic number the Reader will read in each
// topic.
func (r *Reader) Positions() map[string]uint64 { return maps.Clone(r.positions) }

// SavePosition saves the Reader's positions to path, on this machine, so
// Resume can continue from them after a restart. It replaces the file
// atomically: after a crash, path holds either the old positions or the
// new ones, never a mix.
func (r *Reader) SavePosition(path string) error {
	b, err := json.Marshal(r.positions)
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)

	// Write the new positions to a temporary file and fsync it, then
	// rename it over path. The rename is atomic, so path is never half
	// written.
	tmp, err := os.CreateTemp(dir, ".positions-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name()) // fails harmlessly once the rename succeeds
	if _, err := tmp.Write(b); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return err
	}

	// fsync the directory so the rename itself survives a crash.
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Close closes the Reader's connection. Call it after the last Next
// returns; to stop a Next in progress, cancel its context.
func (r *Reader) Close() error { return r.read.close() }
