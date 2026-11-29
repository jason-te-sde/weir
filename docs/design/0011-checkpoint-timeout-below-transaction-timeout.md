# 0011: The checkpoint timeout stays below the sinks' transaction timeout

## Context

Each sink transaction lives from the barrier of checkpoint n-1 until checkpoint n completes and
the committer commits it: about one checkpoint interval plus one checkpoint's duration. The sinks
use `transaction.timeout.ms` = 300000, and Flink's default `execution.checkpointing.timeout` is
10 minutes, so a checkpoint could complete after the broker had aborted its transactions. The Kafka
committer treats `InvalidTxnStateException` as a failure with a known reason: it logs it and drops
the committable. The records are lost and the job carries on.

The benchmarks showed it. A 100,000-account fill produced as one burst committed 13,177 of the
100,000 decisions it wrote, and the committer logged `InvalidTxnStateException` when it finally
tried to commit (docs/benchmarks.md). That the burst kept the account operator busy for longer
than five minutes, so that no checkpoint completed in that time, is an inference from the timings;
it was not tested separately.

## Decision

- `execution.checkpointing.timeout: 120000 ms` and
  `execution.checkpointing.tolerable-failed-checkpoints: 0` (`weir.flink.settings`). A checkpoint
  that does not finish in two minutes fails. With the tolerance at 0, a failure of a kind that
  Flink counts against it fails the job, which restarts from the last good checkpoint and replays,
  instead of carrying on with transactions about to expire. Not every failed checkpoint is of that
  kind: the benchmark runs had 1 to 4 failed checkpoints per job and no restart
  (docs/benchmarks.md), and which failure reasons Flink counts was not checked here.
- The job refuses to start unless `interval + checkpoint timeout <= transaction timeout / 2`
  (`weir.flink.guards.check_checkpoint_within_transaction`). The error names the three values and
  the variables that set them, `WEIR_CHECKPOINT_MS` and `WEIR_TXN_TIMEOUT_MS`. The half leaves room
  for a restart and the commit. The defaults pass (2000 + 120000 <= 150000).

## Consequence

- Exactly-once no longer depends on a checkpoint happening to be fast: a stall ends in a restart,
  not in silent loss. A burst the job cannot absorb shows as repeated failover and lag.
- A larger checkpoint interval or a smaller transaction timeout needs the other raised or lowered
  to match; the guard says so at submit time.
