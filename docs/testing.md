# Testing

How the suite is organised, which tests enforce each guarantee, and what is not covered.

## The four guarantees

| Guarantee | Tests | CI job |
| --- | --- | --- |
| 1. Exactly-once output, with the TaskManager killed mid-run | `tests/integration/test_crash.py` (seed 3, three kills, committed output equal to the reference, at least three restores from a checkpoint); the weekly soak repeats the run with ten kills on a new seed (first run, seed 46209133861 on the GitHub runner: all four outputs equal to the reference after ten restores from a checkpoint) | `integration`, `weekly` |
| 2. Event-time results are deterministic and equal a pure reference | `tests/integration/test_flink_vs_reference.py` (seeds 1 and 2, no `behind_watermark`, no uncommitted duplicates without kills); `tests/unit/test_reference.py` (interleaving across partitions does not matter); the property tests of the core under `tests/unit` | `integration`, `unit` |
| 3. Stream and batch agree; every difference is explained | `tests/integration/test_stream_vs_batch.py` (archive, PySpark backfill, zero mismatches without late events, zero unexplained differences with them); `tests/spark/test_backfill_small.py` and `tests/unit/test_reconcile.py` | `integration` (the PySpark tests run in the tools image inside this job), `unit` |
| 4. The suite can turn red: injected flaws are caught | `tests/integration/test_flaws.py` (six flaws), `tests/unit/test_flaws_core.py` | `flaws` (one matrix cell per flaw), `unit` |

The flaws are chosen with `WEIR_FLAW`: `at_least_once_sink` (caught by the crash comparison),
`arrival_order`, `no_tiebreak`, `forward_late`, `window_off_by_one` and `dedup_after_late` (caught
by the comparison with the reference). A flaw test passes only if the comparison reports records
the reference never produced, so a run that merely stopped short does not count as a catch.

Other tests that guard behaviour the guarantees depend on:

- `tests/integration/test_job_guards.py`: the job refuses a source parallelism above the
  partitions, a transaction timeout above the broker's maximum, and a checkpoint interval that
  outlives the transactions.
- `tests/unit/test_kafka_io.py`: records enter Kafka through one function, which refuses an arrival
  time that decreases within a partition, the promise the lateness proof rests on.
- `tests/integration/conftest.py`: every integration test first makes sure a TaskManager is
  registered, because one has been seen to exit while a job was cancelled.
- `tests/integration/test_tombstone.py`: null, empty and non-UTF-8 values do not stall a partition.
- `tests/integration/test_alerts.py`: the bridge crashes between publishing and committing offsets,
  and the stored alerts still equal the expected set exactly.
- `tests/unit/test_purity.py`: `weir.core` imports only the standard library and itself.
- `tests/unit/test_scenario.py`: seeded scenarios are byte-for-byte reproducible and contain every
  anomaly.
- `tests/unit/test_quickstart.py`: the README quickstart is exactly what `scripts/demo.sh` and the
  `clean-clone` job run.

## How a scenario is compared

`weir.gen.scenario` generates a seeded scenario: normal traffic for 400 accounts over six hours,
settlements with delays and errors, duplicates (identical and conflicting), disorder, late events,
rejected records of each reason, settlements with no authorization, scripted boundary cases (equal
timestamps, exact 1-hour and 24-hour spacing, a hard-cap amount, an amount spike), and one hot
account with 2,000 authorizations inside an hour. Seed 1 has 47,955 records. Each partition ends
with a far-ahead flush heartbeat so that every timer fires.

The harness (`weir.harness.scenario_run`) cancels any job, makes sure a TaskManager is registered
(cancelling a job can make the TaskManager exit, [lessons](lessons.md); the harness starts it
again), recreates the topics, submits the job,
produces the scenario, waits until the committed outputs have settled, reads all four output topics
with `read_committed`, and compares each as a sorted multiset of bytes with the output of
`weir.reference.runtime.run` on the same input. The report names the first differing records. It
also counts the records of `weir.late` with reason `behind_watermark` (which must be zero) and the
decisions that appear more than once in a `read_uncommitted` read, which are the records of
transactions the restore aborted. That count is reported, not asserted: it depends on when the
kills fall, and it can be zero. The point of reading it is to show that the committed read is clean
because of the transactions, not because nothing went wrong. In one crash run (seed 3, three kills)
it was 3,952.

The scenarios use a settlement window of 2 hours instead of the default 72.

### Kills

`kill_points` draws, from the seed, `K` strictly increasing counts of committed decisions strictly
between a tenth and nine tenths of the expected number. When the committed count reaches the next
point the harness runs `docker kill` on the TaskManager, starts it again after 3 seconds, and waits
until the job has restored from a checkpoint before arming the next point.

**The harness sends the final heartbeats again after every restore.** Watermarks are not part of a
checkpoint, and after a restore a source subtask whose partitions were already read to the end
emits no watermark until it reads a new record. In production the next heartbeat provides one; a
replayed scenario has no next heartbeat. So whenever the job's count of restores from a checkpoint
(`counts.restored` in the Flink REST API) grows, whatever caused the restore, the harness sends each
partition's last record again, which is by construction a final heartbeat. That covers the kills
above and a failover the job caused itself, such as a checkpoint that expired on a slow machine.
One watcher (`RestoreResender`) owns this and is polled while the harness waits for kill points and
for the outputs. A heartbeat produces no output and comes after the original final heartbeat, so it
cannot move a watermark back, and it cannot change any output. A run without restores sends none.

`restored` counts only restores from a checkpoint. A restart before the first checkpoint completes
re-reads from the start, including the original final heartbeat, so it needs no re-send. The
watcher is polled only after production has ended (see Pacing), so a restore during production is
seen on the first poll after it and gets one extra, harmless re-send.

### Pacing

Every seeded replay is paced, not only the quickstart demo's: `run_scenario` produces the scenario
in arrival order at 30 records per second (`REPLAY_RATE`; `weir run --rate` changes it, and
`produce_rate=None` sends it all at once, which the unit tests use). Left to arrive all at once,
the Kafka source reads the four partitions unevenly; the combined watermark follows the slowest, the
operators buffer the others' events, and each watermark advance fires a burst of timers that a
checkpoint barrier cannot overtake. Checkpoints outlasted the 120 s timeout on the 4-vCPU CI runner
and the job restarted from the previous one (tolerable failed checkpoints is 0), and the restore
made the burst larger
([ADR 0012](design/0012-paced-replays.md), [lessons](lessons.md)). Pacing cannot change the
results by construction: a record's Kafka timestamp is its arrival time, not the time it was sent,
and per-partition order is kept. Every run's comparison with the reference checks it.

Production runs in a worker thread beside the kill phase, so kills land while records still
arrive. The final-heartbeat re-send is gated: it is polled only once production has finished,
because a heartbeat sent earlier would move a partition's watermark past records not yet produced.
`timeout_s` counts from the end of production, and the kill phase's deadline adds the time the
replay takes. A failing run stops and joins the producer before the error propagates.

A 48,000-record scenario takes about 27 minutes to replay at that rate (49,000 records at 30 per
second), so CI runs the `integration` job as a matrix of parallel legs, each with a 90-minute limit:
`three-kills` (`test_crash.py`), `seed-1` and `seed-2` (one parametrized case each of
`test_flink_vs_reference.py`), `stream-vs-batch` (the PySpark tests in the tools image and
`test_stream_vs_batch.py`) and `rest` (every other file under `tests/integration`). Only `rest`
exports the image cache. Each `flaws` leg is one paced run, with kills for `at_least_once_sink`, and
keeps its own 150-minute limit. On the 4-vCPU GitHub runner each paced test took 28 to 32 minutes
(the green run on `c94115e`: `three-kills` 29:29, `seed-1` 28:42, `seed-2` 30:23,
`test_stream_vs_batch.py` 29:56, the six flaw tests 27:48 to 32:04; `rest` took 12:40), and the
whole CI run about 34 minutes of wall time.

The quickstart demo was measured on a reader's-size machine: with the TaskManager limited to 0.8
CPU, where the unpaced demo reproduced the failure above, the paced demo matched the reference with
no expired checkpoint (the longest checkpoint took 20 s); at 0.6 CPU it also matched, with a
longest checkpoint of 106 s of the 120 s timeout. Each was one run on one Docker VM, and the paced
demo took about twelve minutes there, unlimited and limited. A slower machine may take longer; the
`clean-clone` CI job is the check on a runner.

## What the tests do not cover

- **Tombstones in the running job.** A Kafka record with a null value is dropped by the connector
  in Java before the Python code runs; the job keeps running, and the only trace is in the Kafka
  consumer metrics. `null_value` is covered by the decoder's unit tests. See
  [lessons](lessons.md).
- **Broker failures and replication.** There is one broker. Only the TaskManager is killed.
- **JobManager failures and high availability.** The JobManager is never killed.
- **Savepoint upgrades and state schema evolution.** A new job version is not started from an old
  state.
- **Network partitions.**
- **Real AWS.** SNS and SQS are simulated by moto, so limits, throttling, retention and latency of
  the real services are not tested.
- **Alert volume.** The alerts test uses a five-account scenario (`ScenarioSpec(1, accounts=5)`):
  moto's SQS send time grows with the depth of the queue, and the full scenario's 27,000 alerts take
  about half an hour to publish. The property under test, that a crash between publish and offset
  commit neither loses nor duplicates stored alerts, does not depend on volume. The test crashes
  the bridge after 50 publishes; with about 3,700 expected alerts, 21 real duplicates reached the
  queue and the stored set was exact. No throughput of the alert path is claimed.
- **Long-tail disorder beyond the generator's distribution.** The semantics are covered by unit
  tests; there is no end-to-end test for it.
- **Default PyFlink bundles.** That configuration loses events on restore
  ([ADR 0010](design/0010-python-timers-and-checkpoints.md)) and is not tested or benchmarked.
- **Recovery of a burst larger than the job can absorb.** After
  [ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md) a stall ends in a restart
  rather than silent loss. The CI runner showed that restart before replays were paced, and the
  restored job fell further behind each time ([ADR 0012](design/0012-paced-replays.md)), so
  recovery from such a burst is not claimed. The re-run of the burst that first lost output
  committed 25,889 of 100,000 decisions in 20 minutes and lost none of them (see
  docs/benchmarks.md).
- **Benchmarks on shared CI runners.** The `bench` workflow exists and was never run.

## Running it

```
scripts/preflight.sh                  # lint, types, version pins, unit tests (seconds)
scripts/preflight.sh --integration    # also the stack, tests/spark and tests/integration (serial, so well over an hour)
scripts/preflight.sh --flaws          # also the six flaw checks
scripts/preflight.sh --clean-clone    # also a fresh clone running the quickstart
scripts/preflight.sh --all            # everything CI runs
```

Integration tests need `WEIR_INTEGRATION=1` and a running stack (`docker compose up -d --build
--wait`); `preflight.sh` does that. Stop the stack afterwards with `docker compose down -v`; the
integration suite leaves a TaskManager with several jobs' worth of state and the machine is
better off without it.
