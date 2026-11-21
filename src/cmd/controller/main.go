// Command controller runs the Timber controller until it is killed. It
// names the leader, replaces a leader that goes quiet, and keeps its epoch
// and leader in -data.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"p3/controller"
)

func main() {
	peers := flag.String("peers", "", "comma-separated broker addresses, one per broker (index = broker id)")
	data := flag.String("data", "", "directory for the controller's saved epoch and leader")
	detect := flag.Duration("detect", time.Second, "how long the leader may go unheard before it is replaced")
	heartbeat := flag.Duration("heartbeat", 200*time.Millisecond, "time between heartbeats to each broker")
	faults := flag.String("faults", "", "fault-rules JSON file for controller-to-broker sends; empty means no faults")
	seed := flag.Int64("seed", 1, "seed for the fault rules' random draws")
	flag.Parse()

	if *peers == "" || *data == "" {
		fmt.Fprintln(os.Stderr, "usage: controller -peers 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 -data /tmp/timber/c")
		os.Exit(2)
	}

	c, err := controller.New(strings.Split(*peers, ","), *data, *detect, *heartbeat, *faults, *seed)
	if err != nil {
		log.Fatal(err)
	}
	if err := c.Run(); err != nil {
		log.Fatal(err)
	}
}
