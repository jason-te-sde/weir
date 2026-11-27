# Benchmarks

This page fixes the measurement protocol before anything is measured, then (in a later commit)
lists what was measured. A number here always comes with the machine and the configuration that
produced it.

## What is measured, and the configuration it is measured in

weir is measured as it is tested: the correctness configuration. The Python operators run with
`python.fn-execution.bundle.size: 1`, which makes every element a round trip to the Python worker.
That setting is the workaround for a PyFlink defect that lost events on restore (timers registered
in a bundle flushed at a checkpoint barrier were missing from the checkpoint); the details are in
[ADR 0010](design/0010-python-timers-and-checkpoints.md). ADR 0010 puts the cost at about three times, which is an inference from
one pair of whole-run times (seed 3, one kill: 468 s against 155 s, in [ADR 0010](design/0010-python-timers-and-checkpoints.md)), not a measured property of the operators; the benchmarks do not change the setting. The
throughput numbers are therefore low, and low for a known reason: they are the cost of not losing
events, not the ceiling of the design.

Everything else is the job as shipped: parallelism 2 unless a benchmark varies it, RocksDB with
incremental checkpoints, a 2000 ms checkpoint interval unless a benchmark varies it, exactly-once
Kafka sinks, allowed lateness 2000 ms. Each benchmark starts from freshly created topics and a
freshly submitted job.

## Machine

| Label | Host | Container runtime | Notes |
| --- | --- | --- | --- |
| `m2-docker-8cpu-8g` | Apple M2, 16 GB | Docker Desktop VM: 8 CPUs, 7.75 GiB | One Kafka broker (heap 768 MB), one JobManager, one TaskManager (process memory 3072 MB, 4 slots), all on the same VM. Nothing else heavy runs during a measurement; the host's load average is recorded before each benchmark. |
| `gha-ubuntu-4cpu` | GitHub-hosted `ubuntu-latest` runner | Docker on the runner | Run by hand through the `bench` workflow (`workflow_dispatch` only); a shared runner is noisy, so its numbers are indicative only. |

Results are written to `bench/results/<machine>/<benchmark>.json` as
`{benchmark, machine, config, results, weir_commit, started_at}`. They carry no host name or path.

## Protocol

The producer, the host consumers and the harness run on the host, on the same clock as each other.
Throughout, an *event* is an authorization or a settlement; heartbeats are not events.

### B1: throughput

- **Input.** `weir bench throughput` generates a seeded scenario with `accounts=20000` and no
  anomalies except the normal disorder (no late events, duplicates, rejected records, ghost
  settlements or scripted cases), keeps the first N events by arrival time, and adds the generator's
  heartbeats. The event time spans 21.6 s per 1,000 events, which fixes the density. The
  settlement window is 2 h, as in the test scenarios. The mix is whatever the first N arrivals
  contain; the result file records the number of expected decisions.
- **N = 50,000 events.** See below.
- **Run.** The whole input is produced into `weir.events` (4 partitions) first, then the job is
  submitted and reads from the earliest offset. Parallelism 1, 2 and 4, three runs each.
- **Time.** From the job state RUNNING (polled once a second) to the moment a `read_committed`
  consumer has counted as many committed decisions as there are authorizations in the input. The
  rate is N divided by that time. The report gives the median and the range of the three runs.
  After the count is reached the run waits 6 s and fails if the committed count is not exactly the
  expected one.
  The time includes the job's start-up (from RUNNING until the first decision), so with 50,000
  events instead of the planned 1,000,000 that start-up is spread over 20 times fewer events; a
  longer run would show a somewhat higher rate. The size of that effect was not measured.

**Why N is 50,000 and not 1,000,000.** The plan was 1,000,000 events. Since ADR 0010 the job is
slow, so the size was fixed from a pilot, before measuring: one run at parallelism 1 with 50,000
events and no anomalies took 444 s, 112.6 events/s. At that rate a parallelism-1 run takes about
10 minutes at roughly 67,000 events, and 1,000,000 events would take about 2.5 hours per run and
more than a day for the nine runs. N is the smaller of 1,000,000 and the events a parallelism-1
run drains in about 10 minutes, rounded down to a multiple of 50,000: 50,000. The pilot only sized
N; it is not a result and is not reported as one.

### B2: end-to-end latency

- **Load.** A steady producer at a fixed rate, with the arrival time of each event equal to the
  wall clock at the moment it is produced and its event time a little before it (0 to 1.5 s), so no
  event is late. Rate: 50% of the B1 parallelism-2 median (`--from-throughput`). Each authorization
  is followed, with probability 0.8, by a settlement 1 to 10 s later. 20,000 accounts. Every
  partition also gets a heartbeat every 200 ms, so every source subtask's watermark advances.
- **Run.** Submit the job at the checkpoint interval under test (`WEIR_CHECKPOINT_MS`), start the
  load, discard the first 60 s as warm-up, measure the next 300 s of arrivals, then stop the events
  and keep the heartbeats going for up to 120 s while the last decisions drain.
- **Consumers.** Two host consumers read `weir.decisions` from the beginning, one
  `read_committed` and one `read_uncommitted`, and record the wall clock at which each decision
  arrives. Latency is that receive time minus the arrival time of the authorization the decision
  belongs to. The first receipt of a decision counts. The decision topic's `LogAppendTime` is not
  used: a transactional record is stamped when it is appended, before the commit, so both kinds of
  reader would see the same value and the cost of the checkpoint would be invisible.
- **Report.** n, p50, p95, p99 and max for each consumer at each checkpoint interval, 1000 ms and
  5000 ms, plus the number of measured authorizations a consumer never received.
- **Expected.** Both consumers see the allowed lateness L (2 s) plus processing, because a decision
  is made only when the watermark passes the event time. The `read_committed` consumer sees nothing
  until the checkpoint after the decision completes and the sink commits its transaction, so its
  latency is about L plus half the checkpoint interval plus processing. That difference is the cost
  of exactly-once, and showing it is the purpose of this benchmark.

### B3: checkpoints

- **State.** For each of 10,000 and 100,000 accounts the job first receives one authorization per
  account, produced at 1.5 times the B2 rate (below the job's capacity), and the benchmark waits
  until all their decisions are committed. Without the fill, a 3-minute run at the B2 rate would
  touch only some of the accounts and the account count would not show in the state. The fill was
  first written as a burst; see "Protocol amendment" for why it is paced.
- **Load.** Then the B2 load at the same rate for 180 s, over the same accounts, at the default
  2000 ms checkpoint interval and parallelism 2.
- **Report.** From the Flink REST API, polled every 3 s and merged by checkpoint id (Flink lists
  only the latest few): for the completed checkpoints triggered during the 180 s, the count, and
  the median and maximum of the end-to-end duration, the full state size and the checkpointed
  (incremental) size, plus the number of failed checkpoints.

### B4: recovery

- **Load.** The B2 load at the same rate, default checkpoint interval, parallelism 2. 60 s of
  warm-up.
- **Kills.** Ten times: `docker kill` the TaskManager, start it again after 3 s (the harness's
  usual pause, so 3 s of every figure is that pause), wait until the job has restored and a
  decision for an input that arrived after the kill has been committed, then run 30 s more
  before the next kill.
- **Report.** Two clocks per kill, from the instant before the kill command, measured by a
  `read_committed` host consumer: `first_committed_s`, to the first committed decision received
  after the kill whatever input it belongs to (this includes decisions whose transactions the
  restore committed), and `first_fresh_s`, to the first committed decision for an input that
  arrived after the kill. The median and the maximum of each.

## Procedure

Every benchmark is started from `weir bench <benchmark>` on an otherwise idle machine, with the stack
brought up by `docker compose up -d --build --wait` and torn down by `docker compose down -v`
afterwards. Every run (each B1 run, each B2 interval, each B3 account count, B4) starts on a new
TaskManager process. The load average (`uptime`) is recorded before each benchmark. Nothing is re-run to get
a better number.

## Protocol amendment

B3's fill was first written to be produced as fast as the producer goes, and the first attempt at
100,000 accounts failed with it. The job ran for 1,219 s; 100,000 decisions were written to
`weir.decisions` and only 13,177 were ever committed (a `read_uncommitted` reader saw 100,000, none
twice). The sink committer logged `InvalidTxnStateException` (the transaction was aborted) when it
committed. The harness stopped the run after 600 s without progress. The 10,000-account fill of
the same attempt completed (74 s) but was discarded with it.

Inference, not tested separately: the burst made the first watermark that passed it fire about
100,000 timers at once, the account operator was busy for longer than the sinks' transaction
timeout (`transaction.timeout.ms` = 300000), no checkpoint completed in that time, and the broker
aborted the open transactions. What is established is the aborted-transaction error and the
default checkpoint timeout of 10 minutes, which is longer than the 5-minute transaction timeout:
a checkpoint can complete after the broker has aborted its transactions, and the committer drops
the records of an aborted transaction without failing. The job now sets a 120 s checkpoint
timeout, tolerates no failed checkpoint, and refuses to start unless the checkpoint interval plus
the checkpoint timeout is at most half the transaction timeout
([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)).

The burst was run once more under the new settings, for at most 20 minutes (not part of B3 and not
in a results file). In 1,203 s 25,889 of the 100,000 decisions were committed, and the same 25,889
were visible to a `read_uncommitted` reader, so nothing was left uncommitted. The job had 600
completed checkpoints, 1 failed, 0 restores, and the logs held no `InvalidTxnStateException`; it
was still draining when the run was stopped. In the first attempt 100,000 decisions had been
written within about the same time (1,219 s), against 25,889 in the re-run. That difference was not
investigated.

The fill for B3 is paced at 1.5 times the B2 rate, and that is how B3 was measured.

### Which commit was measured

The results below are from commit `eb13537`, after ADR 0011 (the checkpoint timeout settings), with
the protocol unchanged. An earlier full measurement, commit `336b303`, predates the checkpoint
timeout settings and remains in git history; each section below compares the two. Between the two
the harness changed (it records restarts and failed checkpoints, and starts every run on a new
TaskManager process), and the job changed only by the checkpoint timeout settings and the guard.

## Results

Machine `m2-docker-8cpu-8g` (Apple M2, 16 GB host; Docker Desktop VM with 8 CPUs and 7.75 GiB),
one broker, one JobManager, one TaskManager with 4 slots. Configuration: the correctness
configuration above (`python.fn-execution.bundle.size: 1`, [ADR 0010](design/0010-python-timers-and-checkpoints.md)),
RocksDB with incremental checkpoints, exactly-once sinks, allowed lateness 2 s, checkpoint timeout
120 s, and the values given with each table. The raw data is in `bench/results/m2-docker-8cpu-8g/`;
every file records the commit it ran at (`eb13537`). Load average before each benchmark, from
`uptime` (1, 5 and 15 minutes): B1 3.76 4.46 4.41; B2 6.80 6.03 5.13; B3 3.25 3.51 4.03;
B4 3.98 4.68 4.51. B2, B3 and B4 started straight after the previous benchmark, so their
1-minute figures include that benchmark's own tail; the Docker VM and the desktop app account for a
load of 2 to 3 when idle.

Every run of B1 to B3 had 0 restarts and 0 restores; B4 had 10 restores, one per kill. Each result
file records, per job, the restart count, the restores, and the completed and failed checkpoints.
The failed checkpoints of B1 to B3 (1 to 4 per job, counted by Flink) did not appear in the
checkpoint history the harness polls, so their reasons were not recorded. They did not fail the
job although `tolerable-failed-checkpoints` is 0, so some failure reasons are not counted against
the tolerance; which ones was not checked.

### B1: throughput (50,000 events, parallelism 1, 2, 4)

Configuration: 50,000 events (29,904 authorizations, so 29,904 decisions), 20,000 accounts,
checkpoint interval 2000 ms, three runs per parallelism, preloaded, timed from RUNNING to the last
decision committed.

| Parallelism | Runs (events/s) | Median events/s | Range events/s | Median decisions/s | Earlier median (`336b303`) |
| --- | --- | --- | --- | --- | --- |
| 1 | 110.8, 110.1, 110.2 | 110.2 | 110.1 to 110.8 | 65.9 | 110.8 |
| 2 | 211.7, 212.6, 212.2 | 212.2 | 211.7 to 212.6 | 126.9 | 216.2 |
| 4 | 312.3, 322.1, 324.1 | 322.1 | 312.3 to 324.1 | 192.6 | 329.4 |

A run takes 451 to 454 s at parallelism 1, 235 to 236 s at 2 and 154 to 160 s at 4. The new medians
are 0.5%, 1.9% and 2.2% below the earlier ones; the ranges of the two measurements do not overlap
at parallelism 2 and 4. Throughput roughly doubles from 1 to 2 and rises by half from 2 to 4. The
cause of the sub-linear step was not investigated; the TaskManager has 4 slots on a VM with 8 CPUs
that the broker, the Python workers, RocksDB and the harness share. The jobs completed 160 to 226
checkpoints per run at parallelism 1, 78 at 2 and 9 or 10 at 4 (the interval is 2 s).

**Why the numbers are low.** These are a few hundred events per second, not thousands. ADR 0010
attributes this to one element per Python bundle (every event a gRPC round trip to the Python
worker, in the validate, account and recon operators), in exchange for not losing events on
restore, and inferred the cost at about three times from one pair of whole-run times (468 s against
155 s, one scenario, one kill). This document does not measure the design with PyFlink's default
bundles.

### B2: end-to-end latency (rate 106.1 events/s, 300 s, parallelism 2)

Configuration: the rate is 50% of the B1 parallelism-2 median (212.2 events/s), 20,000 accounts,
event time 0 to 1.5 s before arrival, allowed lateness L = 2000 ms, 60 s warm-up discarded, the
authorizations that arrived in the next 300 s measured (17,695 and 17,674 of them), every one of
which both consumers received. Latency is the host consumer's receive time minus the arrival
time, in ms. The earlier measurement used a rate of 108.1 events/s (its B1 median was 216.2).

| Checkpoint interval | Consumer | n | p50 | p95 | p99 | max | Earlier p50 / p99 |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1000 ms | read_committed | 17,695 | 2,063 | 2,930 | 3,154 | 3,455 | 2,060 / 3,142 |
| 1000 ms | read_uncommitted | 17,695 | 1,511 | 2,182 | 2,271 | 2,406 | 1,510 / 2,272 |
| 5000 ms | read_committed | 17,674 | 4,061 | 6,428 | 6,927 | 7,257 | 4,030 / 6,936 |
| 5000 ms | read_uncommitted | 17,674 | 1,503 | 2,181 | 2,269 | 2,426 | 1,499 / 2,273 |

**What the table shows.** The uncommitted latency does not depend on the checkpoint interval:
p50 about 1.5 s and p99 about 2.27 s at both. The committed latency is dominated by the checkpoint
interval. At 5 s, read_committed p50 is 4.06 s, 2.56 s above read_uncommitted, close to half the
interval (2.5 s); a decision becomes visible only when the checkpoint after it completes and the
sink commits its transaction, which is consistent with waiting half an interval on average, and at
most one interval plus the commit. At 1 s the p50 gap is 0.55 s. The p99 of read_committed is
4.66 s above the uncommitted p99 at 5 s and 0.88 s at 1 s. The expected result, committed latency
of about L plus half the interval plus processing, holds. The two measurements agree to within
1% at p50 and 0.4% at p99. Checkpoints in the job's
life, warm-up and drain included: 357 completed and 4 failed at 1 s, 72 completed and 1 failed at
5 s, 0 restarts in both (earlier: 361 and 2, 74 and 0).

### B3: checkpoints (rate 106.1 events/s for 180 s, interval 2000 ms, parallelism 2)

Configuration: one authorization per account first, produced at 159.1 events/s (1.5 times the B2
rate; see the protocol amendment) and committed, then 180 s of the B2 load over the same accounts.
90 completed checkpoints in each window, none failed in it. Sizes in bytes; "state" is the full
state of the checkpoint and "checkpointed" the data the incremental checkpoint wrote.

| Accounts | Fill time | Duration median | Duration max | State median | State max | Checkpointed median | Checkpointed max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 66 s | 115.5 ms | 310 ms | 3,023,586.5 | 4,172,548 | 352,111.5 | 3,944,380 |
| 100,000 | 632 s | 130.5 ms | 1,852 ms | 17,503,085.5 | 18,701,156 | 803,313 | 18,413,615 |

Earlier measurement (`336b303`): durations 113.5 ms median and 210 ms max at 10,000 accounts, 137 ms
and 233 ms at 100,000; state medians 3,030,150 and 17,506,916; checkpointed medians 349,573 and
843,507, checkpointed maxima 3,972,912 and 11,783,326; fill 66 s and 620 s. The medians agree. The
largest differences are at 100,000 accounts: one checkpoint of 1,852 ms (earlier maximum 233 ms)
and a checkpointed maximum of 18.4 MB (earlier 11.8 MB); neither was investigated. Job totals:
121 completed and 2 failed checkpoints at 10,000 accounts, 405 and 3 at 100,000, 0 restarts.

The state grows with the number of accounts, by about 5.8 times for 10 times the accounts, while
the median checkpoint duration barely moves (115.5 to 130.5 ms). That the incremental checkpoint
writes only what changed is the likely reason; it was not tested. These are checkpoints of a job at
50% of its capacity; durations under backlog are much longer (ADR 0010 saw an aligned checkpoint
take 79 s under backpressure).

### B4: recovery (10 kills during steady load, rate 106.1 events/s, parallelism 2)

Configuration: 20,000 accounts, interval 2000 ms, 60 s warm-up, then ten times: `docker kill` of
the TaskManager, a restart of the container 3 s later, recovery, and 30 s of steady operation.
Every kill was followed by a restore from a checkpoint (10 restores in all). Seconds from the
instant before the kill command; each figure includes the 3 s pause before the container is
started.

| Clock | Median | Max | The ten kills (s) | Earlier median / max |
| --- | --- | --- | --- | --- |
| First committed decision received after the kill | 26.2 s | 29.6 s | 29.5, 20.6, 20.0, 0.0, 29.6, 28.3, 0.0, 26.1, 28.7, 26.4 | 26.3 / 31.2 |
| First committed decision for an input that arrived after the kill | 29.5 s | 33.0 s | 29.5, 30.0, 33.0, 28.1, 29.6, 28.3, 29.0, 30.9, 28.7, 31.4 | 29.7 / 41.7 |

The first clock can be satisfied by a decision whose transaction the restore committed, or by one
received just after the kill command; in two kills it rounds to 0.0 s. The second is the time until
the job is processing new input again. Recovery takes about half a minute. The 3 s pause and the 2 s
restart delay are configured; how the rest divides (the TaskManager starting and registering, the
Python workers starting, the state restore, the catch-up of the events produced during the outage)
was not measured. The job's checkpoint counter shows 190 completed and 68 failed; the harness saw
the reasons of 36 of the failed ones (30 "Trigger checkpoint failure." and 6 "Checkpoint Coordinator
is suspending."). The restart-count metric (`numRestarts`) read 0 although the job restored 10
times, so the 10 restores are the figure used.

### Comparison with the earlier measurement

B1 to B4 were measured twice: at `336b303`, before the checkpoint timeout settings, and at `eb13537`
after them. Medians are within 2.2% for B1, within 1% for B2 at p50 and 0.4% at p99, within 5% for B3 median durations
(115.5 against 113.5 ms and 130.5 against 137 ms, with one larger maximum at 100,000 accounts), and within 1% for B4 medians with a smaller maximum for the
second clock (33.0 against 41.7 s). B1 to B3 had 0 restarts at `eb13537`. The earlier result files
did not record restarts for B1 to B3, so the two measurements cannot be compared on restarts there;
B4 had 10 restores, one per kill, at `eb13537` and the earlier B4 files show 10 as well.

### What the measurements do not cover

- Only the shipped correctness configuration was measured. Throughput and latency with default
  Python bundles are not reported, because that configuration loses events on restore.
- B1 is 50,000 events, not 1,000,000 (see the protocol); a run lasts under eight minutes.
- Every figure is from one machine, one broker and one TaskManager. The `bench` workflow runs
  the same commands on a shared GitHub runner by hand; no result from it is listed here.
- A burst bigger than the job could absorb used to lose output silently (see the protocol
  amendment); the job now bounds the checkpoint timeout, but how it behaves under a 100,000-event
  burst was only observed for 20 minutes, in which 25,889 decisions were committed. The benchmarks
  in this document are all paced below capacity.
- During the first measurements the TaskManager exited on its own four times while a job was being
  cancelled (a fatal error in the exception handler of a task being cancelled), which cost two of
  three attempts at B1 (the first attempt's completed runs, from its log, were 112.4 to 112.6
  events/s at parallelism 1 and 216.7 to 218.4 at parallelism 2; they are not used). The harness
  starts a TaskManager that is missing and waits for one that stays before a run.
- During the re-measurement at `eb13537`, B1 parallelism 4 run 2 (a TaskManager that had run seven
  jobs in a row) never produced a decision: the job restarted 140 times with an `OutOfMemoryError:
  Direct buffer memory` in the Kafka source and 2 of 149 checkpoints completed. The measurement was
  stopped and repeated with every run on a new TaskManager process. Whether the checkpoint settings
  play a part was not tested; the first measurement ran nine jobs in a row on one TaskManager
  without this error.
