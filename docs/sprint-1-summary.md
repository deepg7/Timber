# P3 Sprint 1 Summary

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 1 |
|---|---|
| **Partner 1** | Noor Buchi, nbuchi |
| **Partner 2** | Deep Gandhi, deepg |
| **Commit summarized** | `b19777882f67f4c9c994853f84d1afd91bb7db59` |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| Publish and waiting reads on 3 and 5 brokers, per-topic numbers, acks only after commit, redirects to the leader | Done |
| Crash recovery: a torn last record is dropped, and a crashed follower catches up to an identical copy | Done |
| Client library and CLI: publish, read, replay from any position, save and resume positions | Done |
| Test tooling: kill, restart, freeze, per-link fault rules, run recordings, checker for S1, S2, S4 | Done |
| Benchmark metrics chosen and benchmark code started | Done |
| Automated checks on every pull request | Done |

*For any goal not done, say briefly why and what you will do about it.*
N/A

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

Timber runs as 3 or 5 broker processes with a fixed leader for Sprint 1. The leader numbers each record, writes it to disk, then pushes it to the followers. No follower ever holds a record the leader lacks and no log repair is needed yet (planned for sprint 2). Each follower stores what it receives and replies with how many records it holds. This reply drives both normal replication and catch-up after a restart. The leader always sends a follower everything after the count it last reported. A follower that restarts reports a smaller count, and the leader resends the missing records in batches until the follower is caught up. A publish is acknowledged and becomes readable once a majority of brokers hold it. If a crash leaves a record half-written on disk, the broker detects it on restart through the record's checksum and drops it. The client follows redirects to the leader broker, moves on when a broker stops answering, and keeps a retried publish's record ID so duplicates can be identified.

The specification is unchanged. Sprint 1 has two scope limits. If the fixed leader crashes, writes stop until it restarts. Current fault testing covers only links between brokers. Sprint 2 adds the controller, which detects a failed leader, starts a new epoch saved to disk, and appoints the most up-to-date broker as the new leader. Brokers ignore messages from older epochs. A replaced leader can no longer commit records. Followers then delete records that differ from the new leader's log and copy what they lack.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

Each test uses one harness, which runs inside the test and starts every broker as its own process on the same machine. The harness controls the whole cluster. It can kill, restart, pause, and resume any broker. It can also change the fault rules all brokers use, this allows modification of drop, delay, reorder or duplicate messages rates at runtime. The test's publishers and readers also run inside the test as clients of the cluster and record every operation. Each test's random choices come from a fixed seed. A failing run can be repeated with the same faults. After the run is complete, the checker tests the recording and every broker's log against S1, S2 and S4 properties, and requires identical logs. Seven tests use this approach, one with no faults and one each for the following types of faults: torn write, every broker crashing, minority of followers crashing, frozen follower, cut-off minority, and lossy links. Each test runs with 3 and 5 brokers.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

To run the benchmark, run `scripts/bench.sh [duration per run]`, for example `scripts/bench.sh 10s`. Default run is 30s per variation.

**We measure the following metrics:**

- Records published (commited) per second
- Throughput in MB/s
- p50 publish latency (ms) measured from the client
- p90 publish latency (ms) measured from the client
- Number of errors encountered during the run

**We vary the following parameters:**

- Number of brokers in the cluster (1, 3, 5)
- Size of individual records in the run (100 B, 1 KB, 10 KB)

**For a 30 second duration per run, the data is shown in the table below:**

| **Brokers** | **Record size** | **rec/s** |**MB/s** | **p50 (ms)** | **p99 (ms)** | **Errors** |
|---|---|---:|---:|---:|---:|---:|
| 1 | 100 B | 253.1 | 0.025 | 15.97 | 17.97 | 0 |
| 1 | 1 KB | 251.2 | 0.257 | 15.98 | 19.68 | 0 |
| 1 | 10 KB | 250.8 | 2.568 | 15.98 | 19.33 | 0 |
| 3 | 100 B | 151.3 | 0.015 | 26.45 | 37.85 | 0 |
| 3 | 1 KB | 147.8 | 0.151 | 26.24 | 38.90 | 0 |
| 3 | 10 KB | 146.4 | 1.499 | 26.33 | 39.78 | 0 |
| 5 | 100 B | 117.0 | 0.012 | 33.23 | 49.65 | 0 |
| 5 | 1 KB | 115.3 | 0.118 | 33.44 | 49.85 | 0 |
| 5 | 10 KB | 116.1 | 1.189 | 33.57 | 50.93 | 0 |

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

Not started. It will be the online shop from the proposal and we'll start working on it in Sprint 2.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Noor | CI, durable storage and crash recovery, checker, client library and CLI, workload and the Sprint 1 fault tests, benchmarks |
| Deep | Wire protocol, message layer with fault rules, broker publish and read, replication and catch-up, process harness |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Controller and leader replacement, with clients reaching the new leader | Noor |
| Checker for S3, S5, S6, S7 and L1 | Noor |
| Repair of a rejoining broker's copy | Deep |
| Remaining failure scenarios, passing with 3 and 5 brokers | Deep |
| B1 benchmark with leader replacement and more injected faults | Deep |
| Demo started and able to show a crash | Noor |

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

We have no major concerns. The main risk is the Sprint 2 schedule, since leader replacement and repair are the trickiest parts of the project. If time runs short, we will prioritize leader replacement and the checker and keep the demo application small. We have no questions at this time.
