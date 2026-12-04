package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"p3/client"
)

// replayTopic is the topic -fill fills and -replay reads back.
const replayTopic = "replay"

// replayLimit bounds how long the readers may take, so a topic with fewer
// records than asked for fails the run instead of waiting forever.
const replayLimit = 10 * time.Minute

const replayHeader = "brokers,readers,records,seconds,records_per_s,reader_min_records_per_s,reader_p50_records_per_s,publishers,rate,publishes,errors,publish_p50_ms,publish_p99_ms"

// fill publishes n records of size bytes to the replay topic, shared among
// the publishers, each sending as fast as it can. It reports its progress
// on stderr every tenth of the way.
func fill(ctx context.Context, brokers []string, publishers, size, n int) error {
	data := bytes.Repeat([]byte("x"), size)
	step := int64(max(n/10, 1))
	var next, done atomic.Int64
	errs := make(chan error, publishers)
	var wg sync.WaitGroup
	for range publishers {
		c, err := client.New(brokers, client.Options{})
		if err != nil {
			return err
		}
		defer c.Close()
		wg.Go(func() {
			for next.Add(1) <= int64(n) {
				if _, err := c.Publish(ctx, replayTopic, data); err != nil {
					errs <- err
					return
				}
				if d := done.Add(1); d%step == 0 {
					fmt.Fprintf(os.Stderr, "bench: filled %d of %d\n", d, n)
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	return <-errs // nil when no publisher failed
}

// replay has readers each read the replay topic from the start, up to the
// given number of records, all at once, while the publishers publish at
// rate to another topic, and returns the CSV row. The publishers stop when the
// last reader finishes. With no readers, they run for duration instead,
// which gives the publish latency without a replay. batch caps the records
// one read returns; 0 lets the broker choose.
func replay(ctx context.Context, brokers []string, readers, records, publishers, size int, rate float64, duration time.Duration, batch int) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, replayLimit)
	defer cancel()

	var rs []*client.Reader
	for range readers {
		c, err := client.New(brokers, client.Options{MaxRecords: batch})
		if err != nil {
			return "", err
		}
		defer c.Close()
		r := c.NewReader(map[string]uint64{replayTopic: 0})
		defer r.Close()
		rs = append(rs, r)
	}

	pubCtx, stopPublishing := context.WithCancel(ctx)
	defer stopPublishing()
	var mu sync.Mutex
	var latencies []time.Duration
	errs := 0
	var pubs sync.WaitGroup
	data := bytes.Repeat([]byte("x"), size)
	for range publishers {
		c, err := client.New(brokers, client.Options{})
		if err != nil {
			return "", err
		}
		defer c.Close()
		var tick <-chan time.Time
		if rate > 0 {
			t := time.NewTicker(time.Duration(float64(publishers) / rate * float64(time.Second)))
			defer t.Stop()
			tick = t.C
		}
		pubs.Go(func() {
			for pubCtx.Err() == nil {
				if tick != nil {
					select {
					case <-tick:
					case <-pubCtx.Done():
						return
					}
				}
				t0 := time.Now()
				_, err := c.Publish(pubCtx, "bench", data)
				if pubCtx.Err() != nil {
					return // cut off by the end of the run, so not counted
				}
				mu.Lock()
				if err != nil {
					errs++
				} else {
					latencies = append(latencies, time.Since(t0))
				}
				mu.Unlock()
			}
		})
	}

	start := time.Now()
	took := make([]time.Duration, readers)
	readErrs := make(chan error, readers)
	var reads sync.WaitGroup
	for i, r := range rs {
		reads.Go(func() {
			for got := 0; got < records; {
				recs, err := r.Next(ctx)
				if err != nil {
					readErrs <- err
					return
				}
				got += len(recs)
			}
			took[i] = time.Since(start)
		})
	}
	if readers == 0 {
		select {
		case <-time.After(duration):
		case <-ctx.Done():
		}
	}
	reads.Wait()
	elapsed := time.Since(start)
	stopPublishing()
	pubs.Wait()
	close(readErrs)
	if err := <-readErrs; err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return "", fmt.Errorf("the readers did not get %d records within %v; is the topic filled?", records, replayLimit)
		}
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	f := func(x float64) string { return strconv.FormatFloat(x, 'f', 1, 64) }
	replayed, total, slowest, median := 0, "", "", ""
	if readers > 0 {
		replayed = records
		slices.Sort(took)
		total = f(float64(readers*records) / elapsed.Seconds())
		slowest = f(float64(records) / took[readers-1].Seconds())
		median = f(float64(records) / took[readers/2].Seconds())
	}
	p50, p99 := "", ""
	if n := len(latencies); n > 0 {
		slices.Sort(latencies)
		ms := func(d time.Duration) string {
			return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 2, 64)
		}
		p50, p99 = ms(latencies[n/2]), ms(latencies[(n*99+99)/100-1])
	}
	return fmt.Sprintf("%d,%d,%d,%.2f,%s,%s,%s,%d,%g,%d,%d,%s,%s",
		len(brokers), readers, replayed, elapsed.Seconds(), total, slowest, median,
		publishers, rate, len(latencies), errs, p50, p99), nil
}
