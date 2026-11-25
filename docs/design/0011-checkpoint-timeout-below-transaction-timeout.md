# 0011: The checkpoint timeout stays below the sinks' transaction timeout

## Context

Each sink transaction lives from the barrier of checkpoint n-1 until checkpoint n completes and
the committer commits it: about one checkpoint interval plus one checkpoint's duration. The sinks
use `transaction.timeout.ms` = 300000, and Flink's default `execution.checkpointing.timeout` is
10 minutes, so a checkpoint could complete after the broker had aborted its transactions. The Kafka
committer treats `InvalidTxnStateException` as a failure with a known reason: it logs it and drops
the committable. The records are lost and the job carries on.

The benchmarks showed it. A 100,000-account fill produced as one burst made the first watermark that
passed it fire about 100,000 timers at once; the account operator was busy for longer than five
minutes and completed no checkpoint. Of the 100,000 decisions written, 13,177 were ever committed;
the committer logged `InvalidTxnStateException` when it finally tried (docs/benchmarks.md).

## Decision

- `execution.checkpointing.timeout: 120000 ms` and
  `execution.checkpointing.tolerable-failed-checkpoints: 0` (`weir.flink.settings`). A checkpoint
  that does not finish in two minutes fails, and a failed checkpoint fails the job, which restarts
  from the last good checkpoint and replays, instead of carrying on with transactions about to expire.
- The job refuses to start unless `interval + checkpoint timeout <= transaction timeout / 2`
  (`weir.flink.guards.check_checkpoint_within_transaction`). The error names the three values and
  the variables that set them, `WEIR_CHECKPOINT_MS` and `WEIR_TXN_TIMEOUT_MS`. The half leaves room
  for a restart and the commit. The defaults pass (2000 + 120000 <= 150000).

## Consequence

- Exactly-once no longer depends on a checkpoint happening to be fast: a stall ends in a restart,
  not in silent loss. A burst the job cannot absorb shows as repeated failover and lag.
- A larger checkpoint interval or a smaller transaction timeout needs the other raised or lowered
  to match; the guard says so at submit time.
