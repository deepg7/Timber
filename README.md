# Timber

Timber is a fault-tolerant publish/subscribe log, written in Go by Deep Gandhi and Noor Buchi for CMU 15-440, Project 3.

Applications publish records to named topics and read them back in order, from any point in history. Nothing is deleted, so a new reader can replay a topic from the start. A record is acknowledged only once a majority of brokers have it on disk. When the leader fails, a controller replaces it in about 1.5 s, and no acknowledged record is lost.

Only the Go standard library is used: no messaging, storage or consensus libraries.

| | |
|---|---|
| Brokers | 3 or 5, fixed at start (a majority is 2 of 3, or 3 of 5) |
| Controller | 1, not replicated; stores no records |
| Heartbeat | every 200 ms |
| Leader replaced after | 1 s without a reply |
| Failover | median 1.5 s from a leader crash to the next acknowledged publish |
| A publish is acknowledged | once a majority has fsynced it |
| Serves clients | the leader only |

## Architecture

```mermaid
flowchart LR
    P([Publisher]) <-->|"Publish / PublishAck"| L
    R([Reader]) <-->|"Read / ReadBatch"| L
    C[["Controller"]] <-->|"Heartbeat / Status"| L
    C <-->|"Heartbeat / Status"| F1
    C <-->|"Heartbeat / Status"| F2
    L["b0 · leader"] -->|"Append, Commit"| F1["b1 · follower"]
    L -->|"Append, Commit"| F2["b2 · follower"]
```

Records flow one way: from clients to the leader, then to the followers. The controller only exchanges heartbeats with the brokers and never handles records. A client that reaches a follower gets a `NotLeader` reply naming the leader and retries there.

| Process | Packages | What it does |
|---|---|---|
| Broker | `broker/`, `storage/` | Holds a full copy of the log and takes its role from the controller's heartbeats. **As leader** it numbers each record, stores it, replicates it to the followers, moves the commit index and serves every client request. **As follower** it checks each batch from the leader against its own log before storing it. |
| Controller | `controller/` | Sends every broker a heartbeat, and replaces a leader that stops answering. It picks the new leader from a majority's reports, and saves {epoch, leader} to disk before announcing it. |
| Client library | `client/` | Is given every broker's address and finds the leader by following redirects. A publisher sends one record at a time, each with a record ID (a publisher ID plus a sequence number). A reader long-polls for committed records and keeps its own positions, which it can save to a file. |

### The log

- All topics share one log. Each record has a **global position** (`@n`, across all topics) and a **topic number** (`orders#n`, within its topic). It also carries the epoch of the leader that wrote it, and its record ID.
- On disk, each broker keeps one append-only file of records. Each record is framed as a 4-byte length, a CRC-32 checksum and the JSON record. Every append is fsynced. The in-memory indexes are rebuilt by scanning the file on start.
- A crash in the middle of a write can leave a half-written record at the end of the file. It is truncated on restart. Damage anywhere else stops the broker, because skipping records could lose committed ones.
- Each new leader writes an epoch-start record to the reserved topic `__epoch__`. Clients can neither publish to nor read that topic.

### Messages

Every message is one frame on a TCP connection: a 4-byte length, then a JSON envelope holding the message type, a header (request ID and sender) and the message itself. A connection carries one request at a time, and each reply carries its request's ID.

| Between | Messages | When |
|---|---|---|
| Controller → each broker | `Heartbeat{epoch, leader}` → `Status{epoch, leader, log length, last record's epoch}` | Every 200 ms |
| Leader → each follower | `Append{epoch, prevEpoch, records}` → `AppendAck{epoch, upTo, match}`<br>`Commit{epoch, upTo}`, with no reply | `Append` while the follower is behind: up to about 1 MB, one at a time. `Commit` when the commit index moves, and every 100 ms |
| Client → leader | `Publish` → `PublishAck` or `NotLeader`<br>`Read{positions}` → `ReadBatch` or `NotLeader` | On demand. A publish waits until its record is committed. A read waits up to 30 s for something to return |

Brokers skip a request whose ID is not above the last one they handled on that connection, and clients ignore replies to anything but their latest request. Duplicated and delayed messages are therefore harmless, and timeouts recover lost ones.

### One publish

```mermaid
sequenceDiagram
    participant P as Publisher
    participant L as Leader b0
    participant F1 as Follower b1
    participant F2 as Follower b2
    P->>L: Publish(topic, data, publisher ID, seq)
    Note over L: assigns @pos and topic#n, appends, fsyncs
    L->>F1: Append(epoch, prevEpoch, records)
    L->>F2: Append(epoch, prevEpoch, records)
    Note over F1: checks it lines up, appends, fsyncs
    F1->>L: AppendAck(upTo, match)
    Note over L: 2 of 3 hold it, so the commit index moves
    L->>P: PublishAck(topic#n, @pos)
    L-->>F1: Commit(upTo)
    L-->>F2: Commit(upTo)
    F2->>L: AppendAck (not waited for)
```

### Replication and commit

- **The follower check.** A follower stores a batch only if three things hold: the batch is from its current epoch, it starts inside the follower's log, and the record just before it has the epoch the leader names as `prevEpoch`. Otherwise the follower refuses and tells the leader where to resend from. If the batch lines up, the follower drops its own log from the first record whose epoch differs, then appends the rest and fsyncs.
- **The commit index** is the largest prefix of the log that a majority of brokers hold (the middle of the sorted per-broker counts). It only moves to a point whose last record is from the leader's own epoch. So a new leader commits nothing until its epoch-start record is on a majority, and at that point everything before it commits too.
- **Catching up and repair use the same loop.** A follower catching up after a restart, and one being repaired after a leader change, are both handled by the leader resending from the point the follower reports.

## Failure handling

### Failure model

**Tolerated:**
- Any broker crashing or freezing, up to all of them, as long as their disks survive.
- A crash in the middle of a write.
- The controller crashing or freezing at any point, including in the middle of appointing a leader.
- Publisher and reader crashes.
- Lost, delayed, duplicated or reordered messages, and partitions of any shape, including one-way partitions.

**Not tolerated:**
- Losing a broker's disk, or corruption anywhere except a half-written last record.
- A controller that never comes back. Data stays safe, but a failed leader is never replaced.
- Malicious processes.

Safety holds under every tolerated fault: no acknowledged record is lost, and everyone sees one order. Making progress needs the leader and a majority of brokers to be able to reach each other. Replacing a leader also needs the controller to reach a majority.

### Replacing a failed leader

1. **Detect.** The controller restarts a timer each time the leader's `Status` arrives. After 1 s without one, it gives up on the leader.
2. **Fence.** It saves epoch e+1, with no leader, to disk, then sends e+1 in every heartbeat. A broker that hears e+1 saves it, steps down if it was leading, and refuses `Append` and `Commit` from epoch e.
3. **Choose.** Once a majority of brokers report e+1, the controller waits one more heartbeat for the rest. It then picks the broker whose last record has the newest epoch, then the longest log, then the lowest ID.
4. **Appoint.** It saves (e+1, chosen broker) to disk, and only then names that broker in heartbeats.
5. **Take over.** The new leader appends its epoch-start record and replicates it. Followers truncate any stale records. Once the epoch-start record is on a majority, everything up to it commits, and waiting publishes are acknowledged.
6. **Clients.** A request to the dead leader fails. The client tries the next broker, follows `NotLeader` to the new leader, and resends the same request, with the same publisher ID and sequence number.

Why this cannot lose a committed record: a committed record is on a majority, the new leader is chosen from a majority, and any two majorities share a broker. A log ending in a newer epoch holds everything a log ending in an older one has committed. So the broker the controller picks holds every committed record.

### What happens when things fail

Data is safe in every row.

| Failure | 3 brokers | 5 brokers |
|---|---|---|
| A follower crashes | Keeps serving; it catches up on restart | Same |
| The leader crashes, or freezes for over 1 s | Pauses about 1.5 s, then a new leader serves | Same |
| The leader freezes for under 1 s | Short stall; it is not replaced | Same |
| The controller crashes | Keeps serving; it reloads its saved state on restart | Same |
| Two followers fail | Writes stop until one returns; committed records can still be read | Keeps serving |
| The leader and a follower fail | Stops until a broker returns. The one survivor may be missing committed records, so it is never made leader | Pauses about 1.5 s |
| The leader and the controller fail | Stops until the controller returns | Same |
| A minority of followers is cut off | Keeps serving | Same |
| The leader is cut off from everyone | Replaced | Same |
| The controller is cut off from a healthy leader only | Replaced anyway (safe, but not needed) | Same |
| The leader is cut off from its followers, but the controller still hears it | Writes stall until the partition heals (not handled) | Same |

## Guarantees

| Property | Promise |
|---|---|
| Agreement | Everyone who sees `orders#7`, or `@42`, sees the same record there. |
| Order without gaps | A reader gets each topic's records in order, with no gaps: #n+1 right after #n. |
| Durability | An acknowledged record stays at the position its acknowledgement reported, in every read and in every broker's log. |
| No vanishing records | Once any reader has received a record, it never disappears or changes. |
| Real-time order | If A was acknowledged before B was published, A comes before B. |
| No invented records | Every stored record was published by a client. A second copy exists only if the client resent it, and it has the same record ID. |
| Resume without gaps | A restarted reader continues right after its saved positions. |
| Delivery time | At normal load with no faults, a waiting reader gets a record within 100 ms of its acknowledgement, at the 99th percentile. |
| Recovery time | After a leader crash, publishes are acknowledged again within the detection timeout plus 5 s. |

A publish that returns an error has an **unknown** outcome: the record may have been stored zero or more times. Publishing is at-least-once. Every retry carries the same record ID, so consumers can drop copies.

## Using Timber

### Go client

```go
import (
	"context"
	"log"

	"p3/client"
)

func main() {
	ctx := context.Background() // nothing cancels these calls; see below for other choices

	// Every broker's address. client.Options{} takes the defaults.
	c, err := client.New([]string{"127.0.0.1:7000", "127.0.0.1:7001", "127.0.0.1:7002"}, client.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer c.Close()

	ack, err := c.Publish(ctx, "orders", []byte("order 42")) // returns once committed
	if err != nil {
		log.Fatal(err) // the outcome is unknown: the record may or may not be stored
	}
	log.Printf("stored as orders#%d at @%d", ack.TopicNum, ack.GlobalPos)

	r := c.NewReader(map[string]uint64{"orders": 0}) // from orders#0; or c.Resume("orders.pos") after a restart
	defer r.Close()
	recs, err := r.Next(ctx) // waits until at least one record is committed
	if err != nil {
		log.Fatal(err)
	}
	for _, rec := range recs {
		log.Printf("%s#%d: %s", rec.Topic, rec.TopicNum, rec.Data)
	}
	if err := r.SavePosition("orders.pos"); err != nil { // written atomically
		log.Fatal(err)
	}
}
```

Every call that talks to the cluster takes a `context.Context` from Go's standard library. It lets the caller stop the call:

- `context.Background()` never cancels, so the call runs until it succeeds or the client gives up.
- `context.WithTimeout` or `context.WithCancel` bound or stop the call. It then returns the context's error. For a `Next` waiting on the leader, cancelling closes the connection, so it returns at once.
- Separately from the context, a call gives up after `Options.Deadline` (10 s by default) of failed attempts.
- A publish that was cancelled has an unknown outcome, like any other publish error.

### Running a cluster

You need Go 1.27.1 or later (as `src/go.mod` requires), plus Node.js and npm for the demo dashboard only. Commands in this section run from the repository root.

```sh
src/scripts/cluster.sh start 3     # build, then start 3 brokers (any N, e.g. 1 or 5) and the controller on empty logs
src/scripts/cluster.sh stop        # stop everything, keeping the logs
src/scripts/cluster.sh resume      # start everything again on the existing logs
src/scripts/cluster.sh kill 0      # crash broker 0 (SIGKILL); if it led, the controller replaces it
src/scripts/cluster.sh restart 0   # start broker 0 again on its log; it rejoins as a follower and catches up
src/scripts/cluster.sh kill c      # crash the controller
src/scripts/cluster.sh restart c   # start it again on its saved epoch and leader
grep 'leader is' /tmp/timber/c.out | tail -1   # which broker leads now (broker 0 on a new cluster)
```

- Broker i listens on `127.0.0.1:(7000+i)`.
- Everything lives in `$TIMBER_ROOT`, which defaults to `/tmp/timber`:
  - each broker's log in `b<i>/`, and the controller's saved state in `c/`;
  - the binaries the scripts run, in `bin/` (you don't need them directly);
  - each process's output and PID in `b<i>.out`, `b<i>.pid`, `c.out` and `c.pid`. Set `TIMBER_LOG_DIR` to put the `.out` files elsewhere.
- `start` deletes `$TIMBER_ROOT` first. Use `resume` to keep the data.

### The command-line client

```sh
timber() { go -C src run ./cmd/timber "$@"; }      # run the client from source; Go caches the build after the first use
timber publish -t orders hello world               # two records, "hello" and "world"; prints each one's orders#n @position
seq 1 100 | timber publish -t orders               # with no data arguments, one record per line of stdin
timber read -from orders=0                         # print orders from #0, and exit once caught up
timber read -from orders=5,payments=0 -follow      # two topics, in global order within each batch; keep waiting (Ctrl-C to stop)
timber read -from orders=0 -pos /tmp/orders.pos    # save positions after each batch; run it again to continue from them
timber dump -data /tmp/timber/b1                   # print broker 1's log straight from its data directory, epoch-start records included
```

- `go -C src` runs the program from `src/`, so give file arguments (`-pos`, `-data`) as absolute paths.
- `read` and `dump` print one record per line, as `topic#n @position publisherID/seq "data"`.
- `-b` takes a comma-separated list of broker addresses. The default is ports 7000 to 7004 on localhost.
- While the `-pos` file exists, `read` ignores `-from` and continues from the saved positions.

### Injecting faults by hand

Every broker and the controller reread `$TIMBER_ROOT/rules.json` every 100 ms. Each rule applies to messages sent on one link, named `b<i>` for broker i and `c` for the controller. Cutting a link both ways needs two rules. See `src/faultnet/rules.example.json` for the format.

```sh
R=/tmp/timber/rules.json
echo '{"b0->b1":{"block":true},"b1->b0":{"block":true}}' > $R   # cut b0 and b1 apart, both ways
echo '{"c->b0":{"block":true},"b0->c":{"block":true}}' > $R     # cut the controller off from b0, which gets replaced if it leads
echo '{"b0->b2":{"drop":0.2,"delay":"5ms","jitter":"10ms","dup":0.1}}' > $R   # a lossy, slow, duplicating link
echo '{}' > $R                                                  # heal every link
kill -STOP $(cat /tmp/timber/b0.pid)   # freeze broker 0; a frozen leader is replaced after 1 s
kill -CONT $(cat /tmp/timber/b0.pid)   # thaw it; a replaced leader steps down and follows
```

The command-line client applies no rules, so its own links can't be cut this way.

### Running the processes yourself

Run the processes directly for settings `cluster.sh` doesn't expose, such as the detection timeout. Build them first, rather than using `go run`, so signals such as `kill -9` and `kill -STOP` reach the broker itself and not a `go run` wrapper:

```sh
bin=$(mktemp -d) data=$(mktemp -d)                      # a fresh directory each for the binaries and the data
go -C src build -o "$bin/" ./cmd/broker ./cmd/controller
P=127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002
for i in 0 1 2; do "$bin/broker" -id $i -peers $P -data "$data/b$i" & done
"$bin/controller" -peers $P -data "$data/c" -detect 500ms -heartbeat 100ms &
kill $(jobs -p)                                         # stop them all
```

| Binary | Flags |
|---|---|
| `broker` | `-id`, `-peers`, `-data`; optional: `-poll-timeout` (30 s), `-faults` (a rules file), `-seed` |
| `controller` | `-peers`, `-data`; optional: `-detect` (1 s), `-heartbeat` (200 ms), `-faults`, `-seed` |

### The demo

The demo is an online shop whose services talk only through Timber topics. Checkout publishes `orders`. Payment reads `orders` and publishes `payments`. Shipping reads `payments` and publishes `shipments`. Email reads `payments` and `shipments`, and analytics replays `payments` from the start.

Each service resumes from its saved position after a crash. Payment and shipping skip orders they have already handled, which they find by rereading their own output topic. So every order is charged once and shipped once, even through failovers.

```sh
src/scripts/demo.sh                      # cluster, services and dashboard at http://localhost:8080; 1 order/s
src/scripts/demo.sh 5                    # the same, at 5 orders/s
tail -f demo/logs/*.out                  # follow every process's log
go -C src run ./cmd/shop -role analytics # replay payments from #0 and print the total revenue
src/scripts/demo-stop.sh                 # stop it all, keeping logs and saved positions
```

- From the dashboard you can:
  - crash and restart the leader and each service;
  - stop the order stream and let the services drain;
  - run a final check that every order was charged and shipped exactly once.
- `demo.sh` starts a fresh cluster in `$TIMBER_ROOT`, deleting what was there. It exits and leaves everything running.
- The first run installs the dashboard's npm packages.

## Testing

```sh
cd src
go vet ./...
go test -race -short ./...                    # what CI runs: 3 brokers, short faults
go test -timeout 30m ./...                    # the full run: 3 and 5 brokers
go test $(go list ./... | grep -v /harness)   # unit tests only, without the cluster tests
go test -list . ./harness                     # list the cluster tests
go test -run TestLeaderKill -v ./harness      # one cluster test, with its log
TIMBER_SEED=7 go test -run TestLeaderKill -v ./harness                     # rerun a test with a given seed
TIMBER_DURATION=3m go test -run TestRandomFaults -v -timeout 0 ./harness   # a longer random mix of faults
scripts/scenarios.sh all 10                   # every cluster test over seeds 1 to 10
scripts/scenarios.sh TestLeaderKill 100       # one test over seeds 1 to 100
TIMBER_DURATION=3m scripts/scenarios.sh TestRandomFaults 20
```

- **Timeouts.** The full run takes close to Go's default 10-minute test timeout, so the command above raises it.
- **Ports.** The cluster tests use ports from 7000. Stop any `cluster.sh` cluster first, or set `TIMBER_PORT_BASE`.
- **Failed runs.** A failed cluster test keeps its run directory (process logs, data and fault schedule). The test log prints its path, under `timber-run-*` in the temp directory.

- **Real processes.** The harness (`src/harness`) runs every broker and the controller as a separate process. It can kill them, freeze and thaw them (`SIGSTOP`/`SIGCONT`), restart them, and leave a half-written record at the end of a stopped broker's log.
- **Link faults.** Block, drop, delay, jitter and duplicate rules apply per link. The links covered are broker to broker, controller to broker, and client to broker.
- **Checking the results.** Clients record every operation in a history. At the end, every fault heals and all broker logs must become identical. The checker (`src/checker`) then tests the history and the final logs against every property in the guarantees table.
- **Reproducible runs.** Every random choice comes from one seed, so a failing run replays exactly. A failed run keeps its process logs, data and fault schedule.
- **Environment variables:**

  | Variable | Effect |
  |---|---|
  | `TIMBER_SEED` | Sets the seed |
  | `TIMBER_DURATION` | Sets how long the random-fault test runs |
  | `TIMBER_CRASHES` | Sets how many crashes the failover benchmark measures |
  | `TIMBER_PORT_BASE` | Moves the harness's ports, which start at 7000 by default |

`scenarios.sh` writes one CSV row per run to `docs/data/sweep-*.csv`. The recorded sweeps ran every cluster test over 10 seeds, the random mix of faults over 20, and the leader-change tests over 100. The only failure came from a wrong assumption in one test, which was then fixed.

## Benchmarks

| Script | Measures |
|---|---|
| `src/scripts/bench.sh` | Throughput and latency on 1, 3 and 5 brokers and with 1 to 16 publishers. One run slows one follower's links |
| `src/scripts/replay.sh` | 1 to 16 readers replaying 100,000 records while publishers run |
| `src/scripts/recovery.sh` | How long a restarted broker takes to catch up on 1k, 10k and 100k missed records |
| `go test -run TestFailoverWindow -v ./harness` | The failover window for each detection timeout, run from `src/` |

```sh
cd src
scripts/bench.sh > bench.csv                  # 30 s per setting; prints its CSV
scripts/bench.sh 10s                          # 10 s per setting
RUNS=5 scripts/bench.sh                       # every setting 5 times, for medians
scripts/replay.sh                             # the first run fills the topic (about 15 minutes); later runs reuse it
RECORDS=10000 scripts/replay.sh               # a smaller topic, for a quick try
RUNS=3 scripts/replay.sh                      # every reader count 3 times
scripts/recovery.sh                           # 1k, 10k and 100k missed records
RECORDS="1000 10000" scripts/recovery.sh      # skip the slow 100k size
go test -run TestFailoverWindow -v ./harness                                # 10 crashes per detection timeout
TIMBER_CRASHES=100 go test -run TestFailoverWindow -v -timeout 0 ./harness  # the full sweep, as recorded
```

- **Where results go.**
  - `bench.sh` prints CSV.
  - `replay.sh` and `recovery.sh` also save theirs to `docs/data/`; set `OUT=file` to change where.
  - The failover test prints one CSV row per detection timeout in its log.
- **Run one at a time.** Each script starts its own cluster on ports 7000 and up, so don't run two at once, or alongside another cluster.
  - `bench.sh` uses `/tmp/timber` and deletes what was there.
  - `replay.sh` and `recovery.sh` use `/tmp/timber-replay` and `/tmp/timber-recovery`.
- **Measuring your own cluster.** Run the benchmark driver directly. `-rate 0` publishes as fast as possible, and `-size` sets the record size:

  ```sh
  go -C src run ./cmd/bench -header
  go -C src run ./cmd/bench -b 127.0.0.1:7000,127.0.0.1:7001,127.0.0.1:7002 -publishers 4 -rate 100 -duration 30s -delivery
  ```

All processes ran on one machine sharing one disk, with 0.5 ms of delay added to every broker-to-broker message. Normal load was 3 brokers, 4 publishers, 1 KB records and 100 records/s in total.

- **Failover.** The window is the detection timeout plus about 0.6 s. The median windows were 0.74 s, 1.02 s, 1.49 s and 2.54 s for detection timeouts of 250 ms, 500 ms, 1 s and 2 s.
- **Replication cost.** At maximum throughput, 1, 3 and 5 brokers handled 251, 148 and 115 records/s. Record size barely mattered, so the cost is per record: an fsync on each broker plus a round trip. This early run was taken before the controller and the link delay were added.
- **Delivery.** A waiting reader received each record within 1.83 ms of its acknowledgement (p99), up to 16 publishers.
- **Replay.** Total replay throughput was 5.8K, 11.5K, 22.0K, 35.5K and 32.3K records/s with 1, 2, 4, 8 and 16 readers. At 16 readers the leader is saturated and publish p99 rises to 519 ms, because only the leader serves reads.
- **Catch-up.** A restarted broker caught up on missed records at about 23,000 records/s: 100,000 missed records took 4.3 s.

The raw CSVs are in `docs/data/`.

## Repository layout

```
.
├── src/                    Go module "p3"
│   ├── timber/             wire protocol: message types and length-prefixed JSON framing
│   ├── storage/            a broker's on-disk log, its saved epoch, and atomic file writes
│   ├── broker/             the broker: leader and follower roles, replication, client requests
│   ├── controller/         the controller: heartbeats, failure detection, leader choice
│   ├── client/             client library: publish, read, leader discovery, retries
│   ├── faultnet/           per-link fault rules: block, drop, delay, jitter, duplicate
│   ├── history/            the record of client operations made during a test run
│   ├── checker/            checks a history and the final logs against the guarantees
│   ├── harness/            runs real clusters under faults; all the fault tests
│   ├── cmd/
│   │   ├── broker/         broker binary
│   │   ├── controller/     controller binary
│   │   ├── timber/         command-line client: publish, read, dump
│   │   ├── bench/          benchmark driver
│   │   └── shop/           demo backend; web/ holds the React dashboard
│   └── scripts/            cluster, demo, benchmark and seed-sweep scripts
├── docs/                   progress summaries; data/ holds benchmark and sweep results
├── demo/logs/              process logs from demo runs (not committed)
├── .github/workflows/      CI: go vet and go test -race -short
└── AI_DISCLOSURE.md
```

## Known limitations

- The controller is a single point of failure for failover, but not for data.
- The controller judges the leader only by heartbeat replies. It never replaces a leader that it can hear but whose followers cannot, so writes stall until that partition heals. It also replaces a healthy leader it merely cannot hear.
- Every publish is fsynced on its own, which caps one broker at about 250 records/s. Group commit would be the first fix.
- The leader sends each follower one `Append` at a time.
- Only the leader serves reads, so heavy replay competes with publishing.
- The benchmarks ran every process on one machine, sharing one disk.
