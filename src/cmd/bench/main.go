// Command bench measures publish throughput and latency against a running
// Timber cluster (benchmark B1). Each publisher has its own connection and
// publishes fixed-size records to one topic, one at a time. bench prints
// one CSV row: the settings, records/s, MB/s, and the median and 99th
// percentile publish latency. -header prints the column names.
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
	"strings"
	"sync"
	"syscall"
	"time"

	"p3/client"
)

const header = "brokers,publishers,size_bytes,rate,seconds,records,errors,records_per_s,mb_per_s,p50_ms,p99_ms"

func main() {
	brokers := flag.String("b", "", "comma-separated broker addresses (required)")
	publishers := flag.Int("publishers", 4, "publishers, each with its own connection")
	size := flag.Int("size", 1024, "record size in bytes")
	rate := flag.Float64("rate", 100, "records per second across all publishers; 0 publishes as fast as possible")
	duration := flag.Duration("duration", 60*time.Second, "how long to measure")
	warmup := flag.Duration("warmup", 5*time.Second, "how long to publish before measuring")
	printHeader := flag.Bool("header", false, "print the CSV header and exit")
	flag.Parse()

	if *printHeader {
		fmt.Println(header)
		return
	}
	if *brokers == "" || *publishers < 1 || *size < 0 {
		flag.Usage()
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	row, err := run(ctx, strings.Split(*brokers, ","), *publishers, *size, *rate, *warmup, *duration)
	if err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		stop()
		os.Exit(1)
	}
	fmt.Println(row)
}

// run publishes for warmup plus duration and returns the CSV row. Only
// publishes that start after the warmup and finish within the duration
// count.
func run(ctx context.Context, brokers []string, publishers, size int, rate float64, warmup, duration time.Duration) (string, error) {
	data := bytes.Repeat([]byte("x"), size)
	start := time.Now().Add(warmup)
	end := start.Add(duration)

	var mu sync.Mutex
	var latencies []time.Duration
	errs := 0

	var wg sync.WaitGroup
	for range publishers {
		c, err := client.New(brokers, client.Options{})
		if err != nil {
			return "", err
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
				t0 := time.Now()
				_, err := c.Publish(ctx, "bench", data)
				t1 := time.Now()
				if t0.Before(start) || t1.After(end) {
					continue
				}
				mu.Lock()
				if err != nil {
					errs++
				} else {
					latencies = append(latencies, t1.Sub(t0))
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if len(latencies) == 0 {
		return "", errors.New("no publish succeeded while measuring")
	}

	slices.Sort(latencies)
	n := len(latencies)
	secs := duration.Seconds()
	ms := func(d time.Duration) float64 { return float64(d) / float64(time.Millisecond) }
	return fmt.Sprintf("%d,%d,%d,%g,%g,%d,%d,%.1f,%.3f,%.2f,%.2f",
		len(brokers), publishers, size, rate, secs, n, errs,
		float64(n)/secs, float64(n*size)/secs/1e6,
		ms(latencies[n/2]), ms(latencies[n*99/100])), nil
}
