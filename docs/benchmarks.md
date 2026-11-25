# Benchmarks

This page fixes the measurement protocol before anything is measured, then (in a later commit)
lists what was measured. A number here always comes with the machine and the configuration that
produced it.

## What is measured, and the configuration it is measured in

weir is measured as it is tested: the correctness configuration. The Python operators run with
`python.fn-execution.bundle.size: 1`, which makes every element a round trip to the Python worker.
That setting is the workaround for a PyFlink defect that lost events on restore (timers registered
in a bundle flushed at a checkpoint barrier were missing from the checkpoint); the details are in
[ADR 0010](design/0010-python-timers-and-checkpoints.md). It makes the Python operators roughly
three times slower than with PyFlink's default bundles, and the benchmarks do not change it. The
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
afterwards. The load average (`uptime`) is recorded before each benchmark. Nothing is re-run to get
a better number.

## Protocol amendment

B3's fill was first written to be produced as fast as the producer goes, and the first attempt at
100,000 accounts failed with it: the first watermark that passed the burst fired about 100,000
timers at once, the account operator was busy with them for longer than the sinks' transaction
timeout (`transaction.timeout.ms` = 300000), and no checkpoint completed in that time. Only 13,177
of the 100,000 decisions were ever committed (100,000 were written, none read twice); the harness
stopped the run after 600 s without progress. The sink committer logged `InvalidTxnStateException`
(the transaction was aborted) when it finally tried to commit. The 10,000-account fill of the
same attempt completed (74 s) but was discarded with it.

The burst exposed a defect of the job, not a limit of the benchmark: Flink's default checkpoint
timeout (10 minutes) is longer than the sinks' transaction timeout (5 minutes), so a checkpoint
could complete after the broker had aborted its transactions, and the committer drops the records
of an aborted transaction without failing. The job now sets a 120 s checkpoint timeout, tolerates
no failed checkpoint, and refuses to start unless the checkpoint interval plus the checkpoint
timeout is at most half the transaction timeout
([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)).

The burst was run once more under the new settings, for at most 20 minutes (not part of B3 and not
in a results file). In 1,203 s 25,889 of the 100,000 decisions were committed, and the same 25,889
were visible to a `read_uncommitted` reader, so nothing was written and left uncommitted. The job
had 600 completed checkpoints, 1 failed, 0 restarts, and the logs held no
`InvalidTxnStateException`; it was still draining when the run was stopped. The B3 fill is paced
at 1.5 times the B2 rate, which keeps a watermark's worth of timers small, and that is how B3 was
measured.

B1, B2, B4 and the paced B3 were measured before the checkpoint timeout settings were added. Their
checkpoints took about 100 ms (B3 medians 113.5 and 137 ms, maxima 210 and 233 ms), far below
either timeout, so the change does not affect them.

## Results

Machine `m2-docker-8cpu-8g` (Apple M2, 16 GB host; Docker Desktop VM with 8 CPUs and 7.75 GiB),
one broker, one JobManager, one TaskManager with 4 slots. Configuration: the correctness
configuration above (`python.fn-execution.bundle.size: 1`, [ADR 0010](design/0010-python-timers-and-checkpoints.md)),
RocksDB with incremental checkpoints, exactly-once sinks, allowed lateness 2 s, and the values
given with each table. The raw data is in `bench/results/m2-docker-8cpu-8g/`; each file records the
commit it ran at (`9d626ba` for B1 and B2, `b4a9c0e` for B3 and B4; the commits in between changed
only the harness that surrounds a run). Load average before each benchmark, from `uptime`
(1, 5 and 15 minutes): B1 3.07 4.61 4.49; B2 6.02 5.75 4.93; B3 2.01 2.25 3.00;
B4 4.58 5.24 4.77. B2 and B4 started straight after the previous benchmark, so their 1-minute
figure is mostly that benchmark's own tail; the Docker VM and the desktop app account for a load
of 2 to 3 when idle.

### B1: throughput (50,000 events, parallelism 1, 2, 4)

Configuration: 50,000 events (29,904 authorizations, so 29,904 decisions), 20,000 accounts,
checkpoint interval 2000 ms, three runs per parallelism, preloaded, timed from RUNNING to the last
decision committed.

| Parallelism | Runs (events/s) | Median events/s | Range events/s | Median decisions/s |
| --- | --- | --- | --- | --- |
| 1 | 110.5, 110.8, 111.3 | 110.8 | 110.5 to 111.3 | 66.3 |
| 2 | 216.2, 217.7, 215.9 | 216.2 | 215.9 to 217.7 | 129.3 |
| 4 | 329.4, 327.5, 340.2 | 329.4 | 327.5 to 340.2 | 197.0 |

A run takes 449 to 453 s at parallelism 1, 230 to 232 s at 2 and 147 to 153 s at 4. Throughput
roughly doubles from 1 to 2 and rises by half from 2 to 4; the TaskManager has 4 slots on 8
shared CPUs, and the Python workers, the RocksDB threads, the broker and the harness share them.

**Why the numbers are low.** These are a few hundred events per second, not thousands, and the
cause is known: with one element per Python bundle every event is a gRPC round trip to the Python
worker, in the validate, account and recon operators, in exchange for not losing events on
restore (ADR 0010 measured the cost at about three times). The numbers are the price of the
correctness configuration on this machine, and say little about the design with PyFlink's default
bundles, which this document does not measure.

### B2: end-to-end latency (rate 108.1 events/s, 300 s, parallelism 2)

Configuration: the rate is 50% of the B1 parallelism-2 median (216.2 events/s), 20,000 accounts,
event time 0 to 1.5 s before arrival, allowed lateness L = 2000 ms, 60 s warm-up discarded, the
authorizations that arrived in the next 300 s measured (17,995 and 18,019 of them), every one of
which both consumers received. Latency is the host consumer's receive time minus the arrival
time, in ms.

| Checkpoint interval | Consumer | n | p50 | p95 | p99 | max |
| --- | --- | --- | --- | --- | --- | --- |
| 1000 ms | read_committed | 17,995 | 2,060 | 2,914 | 3,142 | 3,427 |
| 1000 ms | read_uncommitted | 17,995 | 1,510 | 2,177 | 2,272 | 2,405 |
| 5000 ms | read_committed | 18,019 | 4,030 | 6,432 | 6,936 | 7,359 |
| 5000 ms | read_uncommitted | 18,019 | 1,499 | 2,181 | 2,273 | 2,428 |

**What the table shows.** The uncommitted latency does not depend on the checkpoint interval:
p50 1.5 s and p99 2.27 s at both. A decision waits for the watermark to pass its event time, which
is L = 2 s minus the event's own lag (0 to 1.5 s), plus processing. The committed latency is
dominated by the checkpoint interval. At 5 s, read_committed p50 is 4.03 s, 2.53 s above
read_uncommitted at the same moment, which is half the interval (2.5 s): a decision becomes
visible only when the checkpoint after it completes and the sink commits its transaction, so on
average it waits half an interval, and at most one interval plus the commit. At 1 s the gap is
0.55 s at p50. The p99 of read_committed is 4.7 s above the uncommitted p99 at 5 s and 0.9 s at
1 s. The expected result, committed latency of about L plus half the interval plus processing,
holds. The price of the shorter interval is more checkpoints: 361 completed (2 failed) over the
job's life at 1 s against 74 completed (0 failed) at 5 s; these counts include the warm-up and
the drain.

### B3: checkpoints (rate 108.1 events/s for 180 s, interval 2000 ms, parallelism 2)

Configuration: one authorization per account first, produced at 162.2 events/s (see the protocol
amendment) and committed, then 180 s of the B2 load over the same accounts. 90 completed
checkpoints in each case, none failed. Sizes in bytes; "state" is the full state of the
checkpoint and "checkpointed" the data the incremental checkpoint wrote.

| Accounts | Fill time | Duration median | Duration max | State size median | State size max | Checkpointed median | Checkpointed max |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | 66 s | 113.5 ms | 210 ms | 3,030,150 | 4,211,224 | 349,573 | 3,972,912 |
| 100,000 | 620 s | 137 ms | 233 ms | 17,506,916 | 18,704,791 | 843,507 | 11,783,326 |

The state grows with the number of accounts (about 5.8 times for 10 times the accounts: an account's
state is one block that holds its recent events), while the checkpoint duration barely moves,
113.5 to 137 ms at the median, because the incremental checkpoint writes only what changed.
These are checkpoints of a job at 50% of its capacity; durations under backlog are much longer
(ADR 0010 saw an aligned checkpoint take 79 s under backpressure).

### B4: recovery (10 kills during steady load, rate 108.1 events/s, parallelism 2)

Configuration: 20,000 accounts, interval 2000 ms, 60 s warm-up, then ten times: `docker kill` of
the TaskManager, a restart of the container 3 s later, recovery, and 30 s of steady operation.
Every kill was followed by a restore from a checkpoint (10 restores in all). Seconds from the
instant before the kill command; each figure includes the 3 s pause before the container is
started.

| Clock | Median | Max | The ten kills (s) |
| --- | --- | --- | --- |
| First committed decision received after the kill | 26.3 s | 31.2 s | 29.6, 27.3, 29.9, 31.2, 19.3, 16.8, 28.7, 21.7, 25.4, 15.4 |
| First committed decision for an input that arrived after the kill | 29.7 s | 41.7 s | 29.6, 27.3, 29.9, 31.3, 41.7, 24.6, 28.7, 34.1, 31.4, 27.9 |

The first clock can be satisfied by a decision whose transaction the restore committed, so it
can be shorter; the second is the time until the job is processing new input again. Recovery
takes about half a minute: the 3 s pause, the restart delay of 2 s, the TaskManager starting and
registering, the Python workers starting, the restore of the state, and the catch-up of the events
produced during the outage.

### What the measurements do not cover

- Only the shipped correctness configuration was measured. Throughput and latency with default
  Python bundles are not reported, because that configuration loses events on restore.
- B1 is 50,000 events, not 1,000,000 (see the protocol); a run lasts under eight minutes.
- Every figure is from one machine, one broker and one TaskManager. The `bench` workflow runs
  the same commands on a shared GitHub runner by hand; no result from it is listed here.
- A burst bigger than the job can absorb used to lose output silently (see the protocol
  amendment); the job now bounds the checkpoint timeout, but how it behaves under a 100,000-event
  burst was only observed for 20 minutes, in which 25,889 decisions were committed. The benchmarks
  in this document are all paced below capacity.
- During the benchmarks the TaskManager exited on its own four times while a job was being
  cancelled (a fatal error in the exception handler of a task being cancelled), which cost two of
  three attempts at B1 (the first attempt's completed runs, from its log, were 112.4 to 112.6
  events/s at parallelism 1 and 216.7 to 218.4 at parallelism 2, within 2% of the reported medians;
  they are not used). The harness now starts a TaskManager that is missing and waits for one that stays
  before a run.
