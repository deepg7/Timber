// Command bench measures publish throughput and latency against a running
// Timber cluster. Each publisher has its own connection and publishes
// fixed-size records to one topic, one at a time. With -delivery, a waiting
// reader also measures how long an acknowledged record takes to reach it.
// -fill publishes a topic for the replay benchmark, and -replay has readers
// replay it from the start while the publishers run. -recovery crashes a
// broker, publishes more while it is down, restarts it, and measures how
// long the broker takes to hold an identical copy again. bench prints one
// CSV row per run; -header prints the column names, those of -replay or
// -recovery when either is set.
package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"p3/client"
)

const header = "brokers,publishers,size_bytes,rate,seconds,records,errors,records_per_s,mb_per_s,p50_ms,p99_ms,series,delivery_p50_ms,delivery_p99_ms"

func main() {
	brokers := flag.String("b", "", "comma-separated broker addresses (required)")
	publishers := flag.Int("publishers", 4, "publishers, each with its own connection")
	size := flag.Int("size", 1024, "record size in bytes")
	rate := flag.Float64("rate", 100, "records per second across all publishers; 0 publishes as fast as possible")
	duration := flag.Duration("duration", 60*time.Second, "how long to measure")
	warmup := flag.Duration("warmup", 5*time.Second, "how long to publish before measuring")
	series := flag.String("series", "", "label for the CSV series column, e.g. base or slowed")
	delivery := flag.Bool("delivery", false, "run a waiting reader and measure delivery latency")
	printHeader := flag.Bool("header", false, "print the CSV header and exit")
	fillN := flag.Int("fill", 0, "publish this many records to the replay topic, shared among the publishers, and exit")
	replayN := flag.Int("replay", 0, "replay this many records of the replay topic from the start with -readers readers, while the publishers publish at -rate")
	readers := flag.Int("readers", 1, "with -replay, readers replaying at once; 0 runs the publishers alone for -duration")
	batch := flag.Int("batch", 0, "with -replay, the most records one read returns; 0 lets the broker choose")
	recoveryN := flag.Int("recovery", 0, "fill this many records, crash the -broker-index broker, publish -missed more while it is down, restart it, and measure the catch-up to an identical copy; needs -cluster")
	missedN := flag.Int("missed", 0, "with -recovery, records published while the broker is down; default is -recovery")
	brokerIndex := flag.Int("broker-index", 1, "with -recovery, the broker to crash and restart")
	cluster := flag.String("cluster", "", "with -recovery, the cluster.sh path that kills and restarts brokers")
	refDir := flag.String("ref-dir", "", "with -recovery, the data dir to compare against; default TIMBER_ROOT/b0")
	recoverDir := flag.String("recover-dir", "", "with -recovery, the crashed broker's data dir; default TIMBER_ROOT/b1")
	flag.Parse()

	if *refDir == "" || *recoverDir == "" {
		root := os.Getenv("TIMBER_ROOT")
		if root == "" {
			root = "/tmp/timber"
		}
		if *refDir == "" {
			*refDir = root + "/b0"
		}
		if *recoverDir == "" {
			*recoverDir = root + "/b1"
		}
	}

	if *printHeader {
		switch {
		case *replayN > 0:
			fmt.Println(replayHeader)
		case *recoveryN > 0:
			fmt.Println(recoveryHeader)
		default:
			fmt.Println(header)
		}
		return
	}
	if *brokers == "" || *publishers < 1 || *size < 0 || *readers < 0 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	fail := func(err error) {
		fmt.Fprintln(os.Stderr, "bench:", err)
		stop()
		os.Exit(1)
	}
	switch {
	case *fillN > 0:
		if err := fill(ctx, strings.Split(*brokers, ","), *publishers, *size, *fillN); err != nil {
			fail(err)
		}
		return
	case *replayN > 0:
		row, err := replay(ctx, strings.Split(*brokers, ","), *readers, *replayN, *publishers, *size, *rate, *duration, *batch)
		if err != nil {
			fail(err)
		}
		fmt.Println(row)
		return
	case *recoveryN > 0:
		missed := *missedN
		if missed == 0 {
			missed = *recoveryN
		}
		if *cluster == "" {
			fail(errors.New("-recovery needs -cluster"))
		}
		row, err := recovery(ctx, strings.Split(*brokers, ","), *cluster, *refDir, *recoverDir, *brokerIndex, *recoveryN, missed, *publishers, *size)
		if err != nil {
			fail(err)
		}
		fmt.Println(row)
		return
	}
	row, partial, err := run(ctx, strings.Split(*brokers, ","), *publishers, *size, *rate, *warmup, *duration, *series, *delivery)
	if err != nil {
		fail(err)
	}
	if partial {
		fmt.Fprintln(os.Stderr, "bench: interrupted; printed the partial row")
	}
	fmt.Println(row)
}

// run publishes for warmup plus duration and returns the CSV row, and
// whether the run was cut short by cancellation. Only publishes that start
// after the warmup and finish within the duration count. An interrupted run
// still returns the row for what it measured, so a Ctrl-C mid-sweep loses
// nothing.
func run(ctx context.Context, brokers []string, publishers, size int, rate float64, warmup, duration time.Duration, series string, delivery bool) (string, bool, error) {
	start := time.Now().Add(warmup)
	end := start.Add(duration)

	var mu sync.Mutex
	var latencies, deliveries []time.Duration
	acks := map[uint64]time.Time{} // record seq → its publish was acknowledged at
	errs := 0
	var seq atomic.Uint64

	var wg sync.WaitGroup
	for range publishers {
		c, err := client.New(brokers, client.Options{})
		if err != nil {
			return "", false, err
		}
		defer c.Close()
		// With a rate, each publisher waits for its share of the ticks. A
		// publisher that falls behind skips ticks rather than catching up.
		var tick <-chan time.Time
		if rate > 0 {
			t := time.NewTicker(time.Duration(float64(publishers) / rate * float64(time.Second)))
			defer t.Stop()
			tick = t.C
		}
		wg.Go(func() {
			for ctx.Err() == nil && time.Now().Before(end) {
				if tick != nil {
					select {
					case <-tick:
					case <-ctx.Done():
						return
					}
				}
				// The data starts with bench-<seq>-, so the delivery reader
				// can match what it receives to the publish acknowledged.
				n := seq.Add(1)
				data := fmt.Appendf(nil, "bench-%d-", n)
				data = append(data, bytes.Repeat([]byte("x"), max(size-len(data), 0))...)
				t0 := time.Now()
				_, err := c.Publish(ctx, "bench", data)
				t1 := time.Now()
				if t0.Before(start) || t1.After(end) {
					continue
				}
				if err != nil {
					fmt.Fprintf(os.Stderr, "bench: publish error: %v\n", err)
				}
				mu.Lock()
				if err != nil {
					errs++
				} else {
					latencies = append(latencies, t1.Sub(t0))
					acks[n] = t1
				}
				mu.Unlock()
			}
		})
	}

	// A waiting reader turns acknowledgements into delivery latencies: for
	// each record it receives, the time since that record was acknowledged.
	if delivery {
		rc, err := client.New(brokers, client.Options{PollTimeout: 2 * time.Second})
		if err != nil {
			return "", false, err
		}
		defer rc.Close()
		r := rc.NewReader(map[string]uint64{"bench": 0})
		defer r.Close()
		wg.Go(func() {
			for ctx.Err() == nil && time.Now().Before(end) {
				recs, err := r.Next(ctx)
				if err != nil {
					return
				}
				now := time.Now()
				mu.Lock()
				for _, rec := range recs {
					if s, ok := seqOf(rec.Data); ok {
						if t, ok := acks[s]; ok {
							deliveries = append(deliveries, now.Sub(t))
						}
					}
				}
				mu.Unlock()
			}
		})
	}

	wg.Wait()
	partial := ctx.Err() != nil
	if len(latencies) == 0 {
		if partial {
			return "", true, nil
		}
		return "", false, errors.New("no publish succeeded while measuring")
	}

	slices.Sort(latencies)
	n := len(latencies)
	secs := duration.Seconds()
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	row := fmt.Sprintf("%d,%d,%d,%g,%g,%d,%d,%.1f,%.3f,%.2f,%.2f,%s",
		len(brokers), publishers, size, rate, secs, n, errs,
		float64(n)/secs, float64(n*size)/secs/1e6,
		ms(latencies[n/2]), ms(latencies[(n*99+99)/100-1]), series)
	if !delivery {
		return row + ",,", partial, nil
	}
	if len(deliveries) == 0 {
		return row + ",,", partial, nil
	}
	slices.Sort(deliveries)
	m := len(deliveries)
	return fmt.Sprintf("%s,%.2f,%.2f", row, ms(deliveries[m/2]), ms(deliveries[(m*99+99)/100-1])), partial, nil
}

// seqOf reads the bench-<seq>- prefix of a record's data.
func seqOf(data []byte) (uint64, bool) {
	s, ok := strings.CutPrefix(string(data), "bench-")
	if !ok {
		return 0, false
	}
	if i := strings.IndexByte(s, '-'); i >= 0 {
		s = s[:i]
	}
	n, err := strconv.ParseUint(s, 10, 64)
	return n, err == nil
}
