# P3 Sprint 2 Summary

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Noor Buchi, nbuchi |
| **Partner 2** | Deep Gandhi, deepg |
| **Commit summarized** | `6982edeb8bd65a6a0e4b9e460132bc2d89d69998` |

## 1. Sprint goals and status

*Summarize your goals and their status for the sprint that just ended.*

| **Goal** | **Status** |
|---|---|
| Controller and leader replacement, with clients reaching the new leader | Done |
| Checker for no vanishing records, real-time order, no invented records, resume without gaps, and both time limits | Done |
| Repair of a rejoining broker's copy | Done |
| Remaining failure scenarios, passing with 3 and 5 brokers | Done |
| Replication benchmark with a slowed follower, publisher sweep, and failover benchmark | Done |
| Demo started and able to show a crash with recovery | Done |

*For any goal not done, say briefly why and what you will do about it.*
N/A

## 2. Core component (Goal 1)

*In 1-2 paragraphs, explain the current status of your core component. Some things you should highlight are the following:*

- *What design decisions did you make, and why?*
- *Did you make any changes to your specification from your proposal? If so, why?*
- *How do you plan on implementing the remaining parts of your core component?*

Timber now replaces a failed leader. A controller process sends every broker a heartbeat every 200 ms with the current epoch and leader, and each broker replies with its log length and the epoch of its last record. If the leader does not reply within the detection timeout (1 s by default), the controller saves a new epoch to disk and announces it. Brokers save the new epoch before acting on it and refuse messages from older epochs, so the old leader can no longer commit records. Once a majority report the new epoch, the controller appoints the broker whose last record has the newest epoch, then the longest log. Every acknowledged record is on a majority and any two majorities share a broker, so the new leader holds every acknowledged record. It writes an epoch-start record to a reserved topic, holds client requests until that record is on a majority, and only commits records from its own epoch. Followers check each batch against the record before it, delete records that differ from the leader's log, and copy what they lack. Clients follow the redirect to the new leader and resend a failed publish with the same publisher ID and sequence number.

We kept the single controller from the proposal instead of elections among the brokers. It is smaller, and failure detection lives in one process we can measure. The cost is that a failed leader is not replaced while the controller is down. The specification is unchanged. The controller now also appoints the first leader, so the broker's fixed-leader flag is gone. Every message carries a request ID, so a duplicated or delayed message is never handled twice, and fault rules apply to every link, including the controller's and the clients'. The core component is complete for the stated failure model.

## 3. Correctness testing (Goal 2)

*In 1-2 paragraphs, explain the progress of your correctness testing. How have you begun to implement correctness tests, and how have you verified that your tests capture relevant aspects of your specification?*

The harness now runs the controller as one more process that can be killed, restarted, paused and resumed like a broker, and fault rules can cut or degrade any link. Faults can follow a seeded schedule, and `scripts/scenarios.sh` reruns a test over many seeds.

**The checker now covers every property.** Sprint 1 covered agreement, order without gaps and durability. Sprint 2 adds:

- No vanishing records
- Real-time order
- No invented records, with duplicates allowed only from retries
- Resume without gaps
- Both time limits: delivery to a waiting reader, and recovery after a leader failure

Each check has unit tests with recordings that break it.

**New fault tests:**

- Leader crash or freeze, and new leaders crashing during take-over
- Controller crash or freeze: alone, with the leader, and while appointing a leader
- Leader cut off from its followers, in each direction
- Controller cut off from the leader, from every broker, or with the leader on the minority side
- Client cut off from the leader, and lossy links everywhere
- Publisher crash mid-publish, and reader crash before it saves its position
- A seeded random mix of all of these

**Each test:**

- Runs with 3 and 5 brokers (the publisher and reader crashes with 3)
- Checks the recording against every property
- Requires identical logs at the end
- Checks that its fault actually happened, such as a resend or a new leader

**To verify the tests catch bugs, we broke the code on purpose.** Each of these made a test fail:

- A client that ignores redirects
- A resend with a new sequence number
- A follower that skips the epoch check
- A wrong commit index
- A broker that handles a duplicated request twice

The tests also caught real bugs, such as the controller replacing a leader it had just appointed.

## 4. Performance evaluation (Goal 2)

*Which metrics do you measure, and which parameters do you vary (for example load, cluster size, or fault rate)? What is the status of your benchmark code? For Sprint 2, include preliminary results as a small table or graph. Also tell us how to run the benchmarks.*

To run the replication benchmark and the publisher sweep, run `scripts/bench.sh [duration per run]`. Default run is 30s per variation. To run the failover benchmark, run `TIMBER_CRASHES=100 go test -run TestFailoverWindow -v -timeout 0 ./harness` from `src`.

**New metrics this sprint:**

- p50 and p99 delivery latency (ms), from a publish's acknowledgement until a waiting reader receives it
- Failover window (ms), from a leader crash to the first acknowledgement after it, split into detection, appointment and first commit

**New parameters this sprint:**

- One follower's links slowed by 5 ms per message (the slowed series)
- Number of publishers (1 to 16) at 3 brokers, 1 KB records and 100 records/s in total
- Detection timeout (250 ms, 500 ms, 1 s, 2 s), with 100 leader crashes each

**Replication on 3 brokers, base against slowed, 30 seconds per run:**

| **Record size** | **rec/s base** | **rec/s slowed** | **p99 base (ms)** | **p99 slowed (ms)** |
|---|---:|---:|---:|---:|
| 100 B | 97.3 | 98.7 | 55.14 | 51.18 |
| 1 KB | 95.5 | 96.9 | 53.71 | 52.33 |
| 10 KB | 89.8 | 88.9 | 59.68 | 59.76 |

- **Record size:** bytes of data in each record.
- **rec/s:** records acknowledged per second, with 4 publishers sending as fast as they can.
- **p99:** publish latency at the 99th percentile, from sending a publish to its acknowledgement.
- **base / slowed:** in the base series every broker-to-broker message is delayed 0.5 ms. In the slowed series, the links between the leader and one follower are delayed 5 ms instead.

**Publisher sweep, 30 seconds per run:**

| **Publishers** | **rec/s** | **Publish p50 (ms)** | **Publish p99 (ms)** | **Delivery p99 (ms)** |
|---:|---:|---:|---:|---:|
| 1 | 49.2 | 20.28 | 24.46 | 0.32 |
| 2 | 75.9 | 26.33 | 35.29 | 0.56 |
| 4 | 95.8 | 41.80 | 54.04 | 0.96 |
| 8 | 99.7 | 72.86 | 79.82 | 1.23 |
| 16 | 99.2 | 131.84 | 152.42 | 1.83 |

- **Publishers:** clients publishing at once, each with its own connection, sharing a target of 100 records/s.
- **rec/s:** records acknowledged per second.
- **Publish p50 / p99:** median and 99th-percentile time from sending a publish to its acknowledgement.
- **Delivery p99:** 99th-percentile time from a publish's acknowledgement until a reader waiting on the topic receives the record.

**Failover window over 100 crashes per setting (ms):**

| **Detection timeout** | **Min** | **Median** | **Max** | **Detection** | **Appointment** | **First commit** |
|---|---:|---:|---:|---:|---:|---:|
| 250 ms | 513 | 738 | 1094 | 143 | 375 | 251 |
| 500 ms | 871 | 1016 | 1354 | 378 | 380 | 260 |
| 1 s | 1287 | 1488 | 1707 | 866 | 377 | 230 |
| 2 s | 2289 | 2544 | 2770 | 1930 | 385 | 247 |

- **Detection timeout:** how long the controller goes without hearing from the leader before replacing it.
- **Min / Median / Max:** the failover window, from the leader crash to the first publish acknowledged after it.
- **Detection:** from the crash until the controller starts a new epoch.
- **Appointment:** from the new epoch until the controller saves the new leader.
- **First commit:** from the appointment until a publish is acknowledged.
- The last three columns are medians.

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

The demo is the online shop from the proposal. Checkout, payment, shipping, email and analytics run as separate processes that talk only through Timber topics. Payment and shipping rebuild the orders they already handled from their own output topic, so an order delivered again after a crash is never charged or shipped twice. Analytics replays the payments from the start and rebuilds revenue with duplicate charges removed. `scripts/demo.sh` starts the cluster and the services, and a web dashboard drives the presentation. It shows orders flowing through each stage with the current leader and epoch, and has buttons to crash the leader, crash and restart the payment service, cut links, and stop the stream and drain. When the leader is crashed, orders pause and resume on the new leader. The final check passes only if every order was charged once and shipped once. To stop the demo you need to run `scripts/demo-stop.sh`.

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|
| Noor | Controller and leader replacement, take-over, request IDs and client and controller link faults, checker for the remaining properties, leader-change, partition and random-mix fault tests, failover benchmark |
| Deep | Epochs and repair on the follower side, seeded fault schedules with the publisher and reader crash tests, slowed series and publisher sweep, online-shop demo and dashboard |

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|
| Replay benchmark: 1 to 16 readers replaying 100,000 records from the start | Noor |
| Recovery benchmark: restart and catch-up time against log size | Deep |
| Every fault test swept over many seeds, and random-mix runs of several minutes | Noor |
| Demo: crash and restart the controller from the dashboard | Deep |
| Demo: partition any pair of brokers, or a broker from the controller, from the dashboard | Deep |
| Demo: crash and restart the shipping service from the dashboard | Deep |
| Demo: minor dashboard UI changes | Deep |
| Demo rehearsal and preparation | Both |
| Final report, presentation, and README | Both |

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*

We have no major concerns. The main risk is time, since the final sprint includes the Thanksgiving break.

**NOTE:** There was 1 Pull request where we setup React for the Demo which is ~3000 line change but ~1700 of it was just package-lock.json so please excuse that PR for the size check!
