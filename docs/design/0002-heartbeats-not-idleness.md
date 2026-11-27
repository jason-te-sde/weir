# 0002: Heartbeats advance watermarks, not idleness detection

## Context

A watermark only advances when records arrive. A source subtask with no partition keeps its
watermark at `Long.MIN_VALUE` for ever (docs/lessons.md, fact 2), and a quiet partition holds the
combined watermark back, so event-time timers (the reconciliation deadlines, the processing timers
of pending events) do not fire. Flink's answer is `with_idleness`: after some time without
records, mark the subtask idle and ignore it. That timeout is measured in processing time.

## Decision

- The ingest layer sends a heartbeat to every partition at a regular interval (the generator: every
  60 s of the simulated clock) and a final, far-ahead flush heartbeat per partition at the end of a
  bounded run. A heartbeat is a record with `type: heartbeat`, a schema version and an arrival
  timestamp.
- Validation drops heartbeats. They produce no output on any topic.
- The job does not use `with_idleness`. It refuses to start if the source parallelism is above the
  partition count of `weir.events` (`weir.flink.guards`, `check_source_parallelism`), which is how fact 2 is
  prevented.

## Consequences

- A quiet partition still has a moving watermark, and the result does not depend on when the
  idleness timer happened to fire.
- The producer side owns a duty: every partition must get heartbeats. A stalled watermark in
  production usually means a stopped heartbeat producer (docs/operations.md).
- A bounded replay must end with a flush heartbeat that is far enough ahead to fire every timer,
  including the settlement deadlines. Kafka rejects a record timestamp more than one hour ahead of
  the broker clock (`log.message.timestamp.after.max.ms`), so the generator raises before
  producing if the flush would be too far ahead.
- After a restore, a source subtask whose partitions were already read to the end emits no
  watermark until it reads a record. The kill harness therefore sends each partition's final
  heartbeat again after a restart (docs/testing.md).

## Rejected alternatives

- **`with_idleness`.** Processing-time based, so the moment a partition is declared idle, and
  with it the watermark and the results, depend on timing. Cost: reproducibility, which is the point
  of the project.
- **Rely on traffic.** Fine for a busy topic, wrong for the rest: one idle partition stops
  everything behind it.
- **Emit watermarks from a Python periodic generator.** Not available: PyFlink does not take a
  Python watermark generator for a source (fact 1).
