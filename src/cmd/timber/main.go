// Command timber is the command-line client for a Timber cluster. It
// publishes records, reads them, and prints a broker's log from disk.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"p3/client"
	"p3/storage"
	"p3/timber"
)

const usage = `usage:
  timber publish [-b brokers] -t topic [data ...]
  timber read [-b brokers] -from topic=n,... [-follow] [-pos file]
  timber dump -data dir`

// defaultBrokers are the addresses scripts/cluster.sh gives a cluster of
// up to 5 brokers, so -b can be left out when using it.
const defaultBrokers = "127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003,127.0.0.1:7004"

// idle is how long read, without -follow, waits for a new record before
// deciding it has caught up and exiting.
const idle = time.Second

func main() {
	// Ctrl-C cancels ctx instead of killing the process, so read never
	// stops between printing a batch and saving its position.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "timber:", err)
		stop()
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	if len(args) == 0 {
		return errors.New("missing command\n" + usage)
	}
	switch args[0] {
	case "publish":
		return publish(ctx, args[1:], stdin, stdout)
	case "read":
		return read(ctx, args[1:], stdout)
	case "dump":
		return dump(args[1:], stdout)
	}
	return fmt.Errorf("unknown command %q\n%s", args[0], usage)
}

// publish publishes each data argument, or each line of stdin if there are
// none, as one record, and prints where each one was stored.
func publish(ctx context.Context, args []string, stdin io.Reader, stdout io.Writer) error {
	flags := flag.NewFlagSet("publish", flag.ExitOnError)
	brokers := flags.String("b", defaultBrokers, "comma-separated broker addresses")
	topic := flags.String("t", "", "topic to publish to (required)")
	flags.Parse(args)
	if *topic == "" {
		return errors.New("publish: -t is required")
	}

	c, err := client.New(strings.Split(*brokers, ","), client.Options{})
	if err != nil {
		return err
	}
	defer c.Close()

	send := func(data []byte) error {
		ack, err := c.Publish(ctx, *topic, data)
		if err != nil {
			return err
		}
		fmt.Fprintf(stdout, "%s#%d @%d\n", ack.Topic, ack.TopicNum, ack.GlobalPos)
		return nil
	}
	if flags.NArg() > 0 {
		for _, data := range flags.Args() {
			if err := send([]byte(data)); err != nil {
				return err
			}
		}
		return nil
	}
	sc := bufio.NewScanner(stdin)
	sc.Buffer(nil, timber.MaxRecordSize+1) // room for a full-size record and its newline
	for sc.Scan() {
		if err := send(sc.Bytes()); err != nil {
			return err
		}
	}
	return sc.Err()
}

// read prints committed records from the topics in -from, starting at the
// given topic numbers. It exits once it has caught up or, with -follow,
// keeps printing new records until Ctrl-C. With -pos, it continues from
// the positions file if there is one, and saves to it after each batch.
func read(ctx context.Context, args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("read", flag.ExitOnError)
	brokers := flags.String("b", defaultBrokers, "comma-separated broker addresses")
	from := flags.String("from", "", "topics to read and the topic number to start each at, as orders=3,payments=0")
	follow := flags.Bool("follow", false, "keep waiting for new records instead of exiting once caught up")
	pos := flags.String("pos", "", "positions file to resume from and save to; while it exists, -from is ignored")
	flags.Parse(args)

	c, err := client.New(strings.Split(*brokers, ","), client.Options{})
	if err != nil {
		return err
	}
	defer c.Close()

	r, err := newReader(c, *from, *pos)
	if err != nil {
		return err
	}
	defer r.Close()

	for {
		// Without -follow, finding nothing new for idle means we have
		// caught up.
		nextCtx, cancel := ctx, func() {}
		if !*follow {
			nextCtx, cancel = context.WithTimeout(ctx, idle)
		}
		recs, err := r.Next(nextCtx)
		cancel()
		if err != nil {
			if ctx.Err() != nil || (!*follow && errors.Is(err, context.DeadlineExceeded)) {
				return nil // Ctrl-C, or caught up
			}
			return err
		}
		for _, rec := range recs {
			fmt.Fprintln(stdout, format(rec))
		}
		if *pos != "" {
			if err := r.SavePosition(*pos); err != nil {
				return err
			}
		}
	}
}

// newReader resumes from the positions file pos if it exists, and
// otherwise starts at the topic numbers in from.
func newReader(c *client.Client, from, pos string) (*client.Reader, error) {
	if pos != "" {
		r, err := c.Resume(pos)
		if !errors.Is(err, fs.ErrNotExist) {
			return r, err
		}
	}
	start, err := parseFrom(from)
	if err != nil {
		return nil, err
	}
	if len(start) == 0 {
		return nil, errors.New("read: -from is required")
	}
	return c.NewReader(start), nil
}

// parseFrom parses "orders=3,payments=0" into a map from each topic to the
// first topic number to read.
func parseFrom(s string) (map[string]uint64, error) {
	from := map[string]uint64{}
	if s == "" {
		return from, nil
	}
	for entry := range strings.SplitSeq(s, ",") {
		topic, n, ok := strings.Cut(entry, "=")
		num, err := strconv.ParseUint(n, 10, 64)
		if !ok || topic == "" || err != nil {
			return nil, fmt.Errorf("read: bad -from entry %q, want topic=n", entry)
		}
		from[topic] = num
	}
	return from, nil
}

// dump prints the log in a broker's data directory, read from disk without
// changing it, so diff can compare two brokers' copies.
func dump(args []string, stdout io.Writer) error {
	flags := flag.NewFlagSet("dump", flag.ExitOnError)
	data := flags.String("data", "", "the broker's data directory (required)")
	flags.Parse(args)
	if *data == "" {
		return errors.New("dump: -data is required")
	}
	// ReadAll reads a missing log as empty. Check the directory exists, so
	// a mistyped path is an error instead of an empty dump.
	if _, err := os.Stat(*data); err != nil {
		return err
	}
	recs, err := storage.ReadAll(*data)
	if err != nil {
		return err
	}
	for _, rec := range recs {
		fmt.Fprintln(stdout, format(rec))
	}
	return nil
}

// format prints a record on one line: topic#n @gpos publisherID/seq "data".
// The data is quoted, so a record containing a newline still takes one
// line.
func format(r timber.Record) string {
	return fmt.Sprintf("%s#%d @%d %s/%d %q", r.Topic, r.TopicNum, r.GlobalPos, r.PublisherID, r.Seq, r.Data)
}
