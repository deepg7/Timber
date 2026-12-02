package main

import (
	"context"
	"fmt"
	"os/exec"
	"slices"
	"strconv"
	"time"

	"p3/storage"
	"p3/timber"
)

const recoveryHeader = "brokers,records,missed,size_bytes,seconds,records_per_s"

// recoveryLimit bounds the catch-up wait, so a broker that never comes
// back fails the run instead of waiting forever.
const recoveryLimit = 5 * time.Minute

// recovery measures how fast a crashed broker catches up against the size
// of the log it holds. It fills the cluster with records records, waits
// until every broker has them, crashes the broker at index, publishes
// missed more while it is down, restarts it, and measures from the restart
// to the moment the broker holds an identical copy of the reference
// broker's log again. It reports the catch-up seconds and the missed
// records per second.
func recovery(ctx context.Context, brokers []string, cluster, refDir, recoverDir string, index, records, missed, publishers, size int) (string, error) {
	if err := fill(ctx, brokers, publishers, size, records); err != nil {
		return "", err
	}
	if err := waitRecords(ctx, refDir, records, recoveryLimit); err != nil {
		return "", err
	}
	if err := waitRecords(ctx, recoverDir, records, recoveryLimit); err != nil {
		return "", err
	}
	if err := runCluster(cluster, "kill", index); err != nil {
		return "", err
	}
	// The records published while the broker is down are the work its
	// catch-up must do.
	if err := fill(ctx, brokers, publishers, size, missed); err != nil {
		return "", err
	}
	total := records + missed
	if err := waitRecords(ctx, refDir, total, recoveryLimit); err != nil {
		return "", err
	}
	want, err := storage.ReadAll(refDir)
	if err != nil {
		return "", err
	}
	if err := runCluster(cluster, "restart", index); err != nil {
		return "", err
	}

	start := time.Now()
	deadline := start.Add(recoveryLimit)
	for {
		recs, err := storage.ReadAll(recoverDir)
		if err == nil && sameRecords(recs, want) {
			break
		}
		if !time.Now().Before(deadline) {
			return "", fmt.Errorf("%s did not hold an identical copy within %v", recoverDir, recoveryLimit)
		}
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	secs := time.Since(start).Seconds()
	return fmt.Sprintf("%d,%d,%d,%d,%.3f,%.1f",
		len(brokers), records, missed, size, secs, float64(missed)/secs), nil
}

// waitRecords polls a broker's data dir until it holds at least want
// records, or fails after within.
func waitRecords(ctx context.Context, dir string, want int, within time.Duration) error {
	deadline := time.Now().Add(within)
	for {
		recs, err := storage.ReadAll(dir)
		if err == nil && len(recs) >= want {
			return nil
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("%s did not reach %d records within %v", dir, want, within)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// sameRecords reports whether two logs hold identical records: the same
// positions, epochs, topics, publishers and data.
func sameRecords(a, b []timber.Record) bool {
	return slices.EqualFunc(a, b, func(x, y timber.Record) bool {
		return x.GlobalPos == y.GlobalPos && x.Epoch == y.Epoch &&
			x.Topic == y.Topic && x.TopicNum == y.TopicNum && x.Seq == y.Seq &&
			x.PublisherID == y.PublisherID && string(x.Data) == string(y.Data)
	})
}

// runCluster calls cluster.sh, which SIGKILLs a broker on kill and starts
// it again on its existing log on restart.
func runCluster(cluster, what string, index int) error {
	out, err := exec.Command(cluster, what, strconv.Itoa(index)).CombinedOutput()
	if err != nil {
		return fmt.Errorf("cluster.sh %s %d: %w: %s", what, index, err, out)
	}
	return nil
}
