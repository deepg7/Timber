# Benchmarks

All numbers from runs on December 3, 2026, on one machine, brokers on localhost.
Every broker-to-broker message carries 0.5 ms of added delay standing in for the
network, except the recovery benchmark, which runs at full speed.

Raw CSVs live in `docs/data/`. Rerun with `src/scripts/bench.sh` (30s per run),
`src/scripts/replay.sh`, and `src/scripts/recovery.sh`.

## 1. Throughput and latency

Four publishers write as fast as possible (rate 0) to 1, 3 and 5 brokers, with
100 B, 1 KB and 10 KB records. The `slowed` series delays one follower's links
by 5 ms per message on 3 brokers — publish latency should follow the two fast
followers, not the slow one.

| brokers | series | size_bytes | records | records_per_s | mb_per_s | p50_ms | p99_ms |
|--------:|--------|-----------:|--------:|--------------:|---------:|-------:|-------:|
| 1 | base   | 100   | 7765 | 258.8 | 0.026 | 15.93 | 16.81 |
| 1 | base   | 1024  | 7756 | 258.5 | 0.265 | 15.92 | 17.12 |
| 1 | base   | 10240 | 7707 | 256.9 | 2.631 | 15.95 | 18.52 |
| 3 | base   | 100   | 4790 | 159.7 | 0.016 | 24.19 | 36.97 |
| 3 | base   | 1024  | 4634 | 154.5 | 0.158 | 25.03 | 39.68 |
| 3 | base   | 10240 | 4720 | 157.3 | 1.611 | 24.65 | 37.22 |
| 3 | slowed | 100   | 4407 | 146.9 | 0.015 | 27.81 | 39.60 |
| 3 | slowed | 1024  | 4075 | 135.8 | 0.139 | 28.00 | 50.16 |
| 3 | slowed | 10240 | 3804 | 126.8 | 1.298 | 28.80 | 60.94 |
| 5 | base   | 100   | 3171 | 105.7 | 0.011 | 36.47 | 55.12 |
| 5 | base   | 1024  | 3112 | 103.7 | 0.106 | 36.64 | 56.17 |
| 5 | base   | 10240 | 3253 | 108.4 | 1.110 | 35.13 | 68.16 |

Errors were 0 in every run. Publishes that started before the warmup or ended
after the window are not counted.

| column | meaning |
|--------|---------|
| brokers | brokers in the cluster |
| series | `base` = default link delay; `slowed` = one follower's links delayed 5 ms per message on top |
| size_bytes | record size in bytes |
| records | publishes acknowledged while measuring (30 s window) |
| records_per_s | records / seconds — throughput |
| mb_per_s | acknowledged payload megabytes per second |
| p50_ms | median publish latency, publish call to acknowledgement, in ms |
| p99_ms | 99th-percentile publish latency in ms |

## 2. Publisher sweep with delivery latency

1 to 16 publishers share a fixed target of 100 records/s (3 brokers, 1 KB
records), with one waiting reader. The delivery columns are how long an
acknowledged record takes to reach that reader.

| publishers | records | records_per_s | p50_ms | p99_ms | delivery_p50_ms | delivery_p99_ms |
|-----------:|--------:|--------------:|-------:|-------:|----------------:|----------------:|
| 1  | 2448 | 81.6  | 11.94 | 25.68 | 0.09 | 0.15 |
| 2  | 2820 | 94.0  | 12.64 | 41.07 | 0.05 | 0.13 |
| 4  | 2984 | 99.5  | 21.53 | 32.51 | 0.05 | 0.15 |
| 8  | 3000 | 100.0 | 37.99 | 48.62 | 0.06 | 0.25 |
| 16 | 2992 | 99.7  | 59.11 | 87.71 | 0.13 | 0.54 |

Fixed across the table: 3 brokers, 1024-byte records, rate 100 records/s
total, 30 s window, 0 errors. Throughput saturates the 100 records/s target
from 4 publishers on; more publishers only raises per-publish latency, and
delivery stays sub-millisecond.

| column | meaning |
|--------|---------|
| publishers | concurrent publishing clients, each with its own connection |
| records | publishes acknowledged while measuring |
| records_per_s | acknowledged records per second (target is 100) |
| p50_ms / p99_ms | median / 99th-percentile publish latency in ms |
| delivery_p50_ms | median time from a record's acknowledgement to the waiting reader receiving it |
| delivery_p99_ms | 99th percentile of that delivery time |

## 3. Replay

Sixteen publishers filled a topic with 100,000 1 KB records. Then 1 to 16
readers replay it from the start, all at once, while 4 publishers keep
publishing to another topic at 100 records/s. The `readers = 0` row is the
no-replay baseline for publish latency.

| readers | records | seconds | records_per_s | reader_min_records_per_s | reader_p50_records_per_s | publishes | publish_p50_ms | publish_p99_ms |
|--------:|--------:|--------:|--------------:|-------------------------:|-------------------------:|----------:|---------------:|---------------:|
| 0  | —      | 30.00 | —        | —        | —        | 2970 | 21.78 | 56.91 |
| 1  | 100000 | 4.00  | 25016.3  | 25016.4  | 25016.4  | 389  | 24.40 | 67.85 |
| 2  | 100000 | 3.20  | 62532.9  | 31266.5  | 31266.5  | 316  | 24.87 | 65.79 |
| 4  | 100000 | 6.27  | 63835.2  | 15958.8  | 15974.6  | 553  | 31.46 | 80.30 |
| 8  | 100000 | 7.92  | 101068.6 | 12633.6  | 12636.7  | 788  | 36.86 | 47.99 |
| 16 | 100000 | 15.26 | 104853.7 | 6553.4   | 6564.8   | 929  | 62.70 | 120.21 |

Fixed across the table: 3 brokers, 1024-byte records, publishers at rate 100,
0 publish errors, 0 replay errors. Aggregate replay reaches ~105k records/s;
publish latency roughly doubles at 16 readers.

| column | meaning |
|--------|---------|
| readers | readers replaying the topic from the start at the same time; `0` = baseline run with publishers only, for 30 s |
| records | records each reader replayed |
| seconds | from replay start until the last reader finishes (publishers stop then) |
| records_per_s | total across readers: readers × records / seconds |
| reader_min_records_per_s | the slowest single reader's rate |
| reader_p50_records_per_s | the median reader's rate |
| publishes | publishes acknowledged while the replay ran |
| publish_p50_ms / publish_p99_ms | median / 99th-percentile publish latency while readers replay — the cost of replay to live traffic |

## 4. Recovery

Three brokers. For each log size N: fill the log with N records, wait until
every broker holds them, crash one broker, publish N more while it is down,
restart it, and measure from the restart to the moment the restarted broker
holds an identical copy of the leader's log — same positions, epochs, topics,
publishers and data. No artificial link delay; the catch-up runs at full
machine speed.

| records | missed | size_bytes | seconds | records_per_s |
|--------:|-------:|-----------:|--------:|--------------:|
| 1000   | 1000   | 1024 | 0.156 | 6399.4  |
| 10000  | 10000  | 1024 | 0.452 | 22120.1 |
| 100000 | 100000 | 1024 | 4.578 | 21844.7 |

| column | meaning |
|--------|---------|
| records | records in the log before the crash |
| missed | records published while the broker was down — the work its catch-up must do |
| size_bytes | record size in bytes |
| seconds | wall-clock from the restart command until the broker's on-disk log is identical to the leader's again (includes process boot and the recovery scan) |
| records_per_s | missed ÷ seconds — how fast the broker copied the records it missed while down |

## Environment

- macOS dev machine, all brokers and clients on localhost via `src/scripts/cluster.sh`
- Throughput and replay runs add 0.5 ms of delay per broker-to-broker message
  (`rules.json`); the slowed series adds 5 ms on one follower's links; recovery
  runs with no added delay
- Replay and recovery clusters use separate data roots
  (`/tmp/timber-replay`, `/tmp/timber-recovery`), so a refilled topic or a
  rerun starts from the same state
