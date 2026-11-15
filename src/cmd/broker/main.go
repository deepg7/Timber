// Command broker runs one Timber broker until it is killed. The leader is
// fixed by a flag in Sprint 1; epoch is always 1.
package main

import (
	"flag"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"time"

	"p3/broker"
)

func main() {
	id := flag.Int("id", -1, "this broker's index into -peers")
	peers := flag.String("peers", "", "comma-separated addresses, one per broker (index = broker id)")
	leader := flag.Int("leader", -1, "index of the leader (fixed in Sprint 1)")
	data := flag.String("data", "", "data directory for this broker's log")
	pollTimeout := flag.Duration("poll-timeout", 30*time.Second, "how long a read with nothing new waits before an empty batch")
	faults := flag.String("faults", "", "fault-rules JSON file for broker-to-broker sends; empty means no faults")
	seed := flag.Int64("seed", 1, "seed for the fault rules' random draws")
	flag.Parse()

	addrs := strings.Split(*peers, ",")
	if *id < 0 || *id >= len(addrs) || *leader < 0 || *leader >= len(addrs) || *data == "" {
		fmt.Fprintln(os.Stderr, "usage: broker -id 0 -peers 127.0.0.1:7000,127.0.0.1:7001 -leader 0 -data /tmp/timber/b0")
		os.Exit(2)
	}

	b, err := broker.New(*id, *leader, addrs, *data, *pollTimeout, *faults, *seed)
	if err != nil {
		log.Fatal(err)
	}
	ln, err := net.Listen("tcp", addrs[*id])
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("broker %d listening on %s (leader: %d)", *id, ln.Addr(), *leader)
	log.Fatal(b.Serve(ln))
}
