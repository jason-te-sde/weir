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
  until all their decisions are committed. The first attempt produced the fill as fast as the
  producer goes; see "Protocol amendment" below for why that is not used. Without that, a 3-minute run at the B2 rate would touch only some of the accounts
  and the account count would not show in the state.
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

Every benchmark is started from `weir bench …` on an otherwise idle machine, with the stack
brought up by `docker compose up -d --build --wait` and torn down by `docker compose down -v`
afterwards. The load average (`uptime`) is recorded before each benchmark. Nothing is re-run to get
a better number.

## Protocol amendment

B3's fill was first written to be produced as fast as the producer goes, and the first attempt at
100,000 accounts failed with it: the first watermark that passed the burst fired about 100,000
timers at once, the account operator was busy with them for longer than the sinks' transaction
timeout (`transaction.timeout.ms` = 300000), no checkpoint completed in that time, and the broker
aborted the open transactions. Only 13,177 of the 100,000 decisions were ever committed
(100,000 were written, none read twice); the run was stopped by the harness after 600 s without
progress. The 10,000-account fill of the same attempt completed (74 s) but was discarded with
it. The fill is now paced at 1.5 times the B2 rate, which keeps a watermark's worth of timers
small. The failure itself is a limit of the job and is listed with the results.
