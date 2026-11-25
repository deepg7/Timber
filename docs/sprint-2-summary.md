# P3 Sprint 2 Summary

Use this template for both sprint summaries. For each sprint, commit a single summary to your GitHub repo and mark all partners. Please keep your submission under two pages.

| **Sprint** | 2 |
|---|---|
| **Partner 1** | Noor Buchi, nbuchi |
| **Partner 2** | Deep Gandhi, deepg |
| **Commit summarized** | `[commit hash after the final merge]` |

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

## 5. Demonstration application (Goal 3)

*What is its status? Which features of your component will it show, and how will it show fault tolerance during your presentation? It is fine if this has not started at Sprint 1.*

## 6. Who did what

*Summarize each partner's main contributions this sprint.*

| **Partner** | **Main contributions this sprint** |
|---|---|

## 7. Goals for the next sprint

*List concrete goals that we can check in your next submission, with an owner for each. For the Sprint 2 summary, cover what you will finish before your presentation and final artifacts, and what you will cut if time runs short.*

| **Goal** | **Owner** |
|---|---|

## 8. Risks and questions for course staff

*What could stop you from meeting your goals? Is there anything you would like our feedback on?*
