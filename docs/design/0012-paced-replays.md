# 0012: Seeded replays are paced and run while the kills happen

## Context

The integration and flaw tests used to produce a 48,000-record scenario at once. The Kafka source
then reads the four partitions very unevenly. On a local machine with the TaskManager capped at
1 CPU, the skew reached 50 percentage points of each partition read (for example 100, 86, 100 and
67 % at one moment). The combined watermark follows the slowest partition, so the account and
reconciliation operators buffer the events of the fast partitions, and every advance of the
watermark fires a large batch of event-time timers inside `processWatermark`. A checkpoint barrier
cannot overtake that call. Checkpoints grew to 109 s locally and went past the 120 s timeout on the
4-vCPU GitHub runner. Tolerable failed checkpoints is 0 ([ADR 0011](0011-checkpoint-timeout-below-transaction-timeout.md)),
so the job failed over. A restore does not bring watermarks back (they are not checkpointed), so
the restore produced a still larger burst: a livelock. CI run 46160591694 failed three integration
tests and the `at_least_once_sink` flaw job this way.

The quickstart demo is already paced at 30 records per second and passed on the same runner (the
`clean-clone` job). Paced input is also the arrival pattern the job is built for.

## Decision

- Every seeded replay is produced in arrival order at 30 records per second
  (`weir.harness.scenario_run.REPLAY_RATE`; `weir run --rate` changes it, `None` in code sends the
  scenario all at once and is kept for unit tests).
- Production runs in a worker thread beside the kill phase, so kills land while records are still
  arriving, as they would in production. A failure in the kill phase stops the producer and joins
  it before the error propagates, so a failed test leaves no producer writing into the next
  test's topics.
- The final-heartbeat re-send after a restore waits until production has ended. A heartbeat
  appended during production would move a partition's watermark to the end of the scenario ahead
  of records not yet produced, and the results would change. Restores during production need no
  re-send, because every partition keeps receiving records (at least a heartbeat every 60 s of
  scenario time, about 5 s of wall time at this rate).
- `timeout_s` counts from the end of production; the kill phase's deadline adds the time the replay
  takes.

## Consequences

- Pacing cannot change the results, by construction: a record's Kafka timestamp is its arrival
  time, not the time it was sent, and per-partition order is kept. Every run's comparison with the
  reference checks it.
- A 48,000-record scenario takes about 27 minutes to replay (49,000 records at 30 per second;
  arithmetic, not a measurement). CI runs the integration tests as parallel legs for that reason.
- An all-at-once catch-up of a 6-hour backlog on a machine as slow as the CI runner is a known limit
  of the job as configured (tolerable failures 0, ADR 0011).

## Rejected alternatives

- **Watermark alignment** across source splits. It was tried and measured: with a maximum drift of
  120 s and an update interval of 1 s the split watermarks were still 12,000 s of event time apart,
  the skew of the partitions read was 89, 26, 26 and 39 %, checkpoints still grew to 50 s, and an
  alignment event lost to a killed TaskManager forced extra failovers.
- **`with_idleness`**: see [ADR 0002](0002-heartbeats-not-idleness.md).
- **Tolerable checkpoint failures above 0.** It would let the job carry on with transactions about
  to expire, which the guard of ADR 0011 exists to prevent.
- **Unaligned checkpoints and buffer debloating.** Both shrink the in-flight buffers. The barrier
  here waits behind timers firing inside the operator, not behind buffered records.
