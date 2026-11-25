# 0006: The batch side reads an archive and shares no logic with the stream

## Context

The claim is that the stream and an independent recomputation agree. A comparison between two
runs of the same code only shows that the code agrees with itself.

## Decision

- `weir archive` writes every topic to Parquet (one file per topic: partition, offset, timestamp,
  value), reading with `read_committed` isolation.
- `weir backfill` recomputes decisions and reconciliation from the archived `weir.events` in
  PySpark with its own implementation: dedup is a window function, features are a self-join over
  the 1-hour and 24-hour windows, the rules are a `CASE`, reconciliation is the closed form of the
  settlement rules. There is no state machine and no timer. Only decoding (`weir.core.decode`) and
  record formatting (`weir.core.records`) are shared, so that a record's bytes mean the same thing on
  both sides.
- Two comparisons: with late events excluded the batch must equal the stream exactly; with all
  events included, every difference must be explained by a late event (the exact rule is in
  docs/semantics.md) and the number of unexplained differences must be zero.
- The record timestamps in the archive are the arrival times, so the batch applies the same
  lateness rule as the stream, and the two late sets must be byte-equal.

## Consequences

- Agreement is evidence: two implementations, one specification.
- A fixed file as input makes a backfill repeatable and independent of the broker.
- Cost: two implementations to keep equal. The backfill collects its result to the driver, so it
  does not scale beyond data that fits one machine; it is a check, not a production batch job.
- Cost: the comparison with late events included needs an explanation rule, which has to be exact
  to be evidence (docs/semantics.md).

## Rejected alternatives

- **Spark UDFs that call `weir.core`.** Easy, and proves nothing.
- **Spark reading Kafka directly.** Adds the connector and the transaction-isolation settings to
  the batch side, and the input would then be whatever the topic holds at that moment rather than a
  file that can be re-run.
