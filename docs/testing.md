# Testing

How the suite is organised, which tests enforce each guarantee, and what is not covered.

## The four guarantees

| Guarantee | Tests | CI job |
| --- | --- | --- |
| 1. Exactly-once output, with the TaskManager killed mid-run | `tests/integration/test_crash.py` (seed 3, three kills, committed output equal to the reference, at least three restores from a checkpoint); a ten-kill version of the same run is configured as the weekly soak, which has not run yet (see below) | `integration` |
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
watcher starts after the scenario is produced, so a restore during production is seen on the first
poll after it and gets one extra, harmless re-send.

### Pacing

The integration tests produce the whole scenario at once, on a machine sized for it. The quickstart
demo runs on a reader's machine, which may be much smaller, so `weir demo` produces its scenario
in arrival order at 30 records per second (`DEMO_PRODUCE_RATE`; `run_scenario(produce_rate=...)`,
`produce(rate=...)`). Left to arrive all at once, a 4-vCPU CI runner fell behind, an aligned
checkpoint outlasted the 120 s checkpoint timeout and the job restarted from the previous one
(tolerable failed checkpoints is 0). Pacing cannot change the results: a record's Kafka timestamp
is its arrival time, not the time it was sent, and per-partition order is kept. The comparison with
the reference is the proof, and the demo runs it. With the TaskManager limited to 0.8 CPU, where
the unpaced demo reproduced that failure, the paced demo matched the reference with no expired
checkpoint (the longest checkpoint took 20 s); at 0.6 CPU it also matched, with a longest
checkpoint of 106 s of the 120 s timeout. Each was one run on one Docker VM, and the paced demo
took about twelve minutes there, unlimited and limited. A slower machine may take longer; the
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
  rather than silent loss, but that failover path was not observed. The re-run of the burst that
  first lost output committed 25,889 of 100,000 decisions in 20 minutes and lost none of them (see
  docs/benchmarks.md).
- **Benchmarks on shared CI runners.** The `bench` workflow exists and was never run.
- **The `clean-clone` and `weekly` workflows on GitHub.** The clean-clone stage has run locally
  through `scripts/preflight.sh --all`, on a fresh clone. The weekly soak is configured but not yet
  run: its command, `weir run --kills 10 --timeout 3000`, was not run with ten kills, and the crash
  test is the same run with three. Neither workflow has run on GitHub's runners. A workflow test
  (`tests/unit/test_ci_config.py`) pins the soak's command and its job limit.

## Running it

```
scripts/preflight.sh                  # lint, types, version pins, unit tests (seconds)
scripts/preflight.sh --integration    # also the stack, tests/spark and tests/integration (about 40 minutes)
scripts/preflight.sh --flaws          # also the six flaw checks
scripts/preflight.sh --clean-clone    # also a fresh clone running the quickstart
scripts/preflight.sh --all            # everything CI runs
```

Integration tests need `WEIR_INTEGRATION=1` and a running stack (`docker compose up -d --build
--wait`); `preflight.sh` does that. Stop the stack afterwards with `docker compose down -v`; the
integration suite leaves a TaskManager with several jobs' worth of state and the machine is
better off without it.
