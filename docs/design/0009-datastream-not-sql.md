# 0009: DataStream with keyed process functions, not Flink SQL

## Context

The windows, rules and reconciliation could be written in Flink SQL or the Table API. The project
is also about stateful stream processing, and about being able to prove what the state does.

## Decision

- Two `KeyedProcessFunction`s over the DataStream API (account and reconciliation), one stateless
  `ProcessFunction` for validation, and Kafka sources and sinks built in code.
- All business logic sits in pure functions in `weir.core`. The Flink classes are adapters:
  decode the state, call the function, store the state, register the timers.
- State, timers, side outputs and the exactly-once sinks are explicit in the code.

## Consequences

- The same pure functions run in the reference runtime and in Flink, so the reference is a
  meaningful oracle (ADR 0003).
- Event-time ordering rules (process by `(event_time, event_id)`, tie-breaks, deadlines) are
  ordinary code that can be unit-tested and property-tested without a cluster.
- The failure modes that showed up are DataStream-level ones: timers and checkpoints (ADR 0010),
  watermarks that are not checkpointed (ADR 0001), side-output type information
  (docs/lessons.md).
- Cost: more code than SQL for the same features, and the optimizer does none of the work.

## Rejected alternatives

- **Flink SQL or Table API with windowed aggregates.** Concise, but the window semantics (a
  window that excludes the current event, a sort order inside a timestamp, a 24-hour lookback
  that counts only events that precede it) would be inside the planner, and the pure-function
  reference would no longer be the same program.
- **Another engine.** The brief was Flink; nothing here argues against it.
