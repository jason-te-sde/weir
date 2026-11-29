# 0001: Lateness is defined by the data, and watermarks come from arrival time

## Context

An event-time pipeline has to decide which events are late. The usual answer is "an event is late
when it arrives behind the watermark". Flink emits watermarks on a processing-time timer and does
not put them in a checkpoint: after a restore they start again from the minimum. So "behind the
watermark" depends on timing and on whether the job crashed. The same input, replayed after a
kill, could classify a different set of events as late, and the outputs would differ from run to
run. A pipeline whose result is meant to be reproduced byte for byte, and compared with a
reference and a batch recomputation, cannot have that.

A second fact shapes the choice (docs/lessons.md, fact 1): PyFlink's `from_source` silently
ignores a Python `TimestampAssigner`. The watermark strategy that works is the built-in one, on
the Kafka record timestamp.

## Decision

- The ingest layer stamps every record with its arrival time as the Kafka record timestamp. Within
  a partition arrival times never decrease. The event time is in the payload (`event_time`).
- An event is late if and only if `arrival_time - event_time > L`, with `L` the allowed lateness
  (2000 ms by default, `WEIR_ALLOWED_LATENESS_MS`). This looks at the record alone, so it does not
  depend on timing or crashes. Late events go to `weir.late`, take no part in features or
  reconciliation, and are the only thing the batch recomputation may disagree on.
- The watermark is `for_bounded_out_of_orderness(L)` over the record timestamps, that is, per
  partition `max(arrival_time) - L - 1`. It comes from the arrival clock of the ingest layer, so a
  wrong `event_time` inside a payload cannot move it.
- An event judged on time is never behind the watermark when the operator sees it (the proof is in
  docs/semantics.md). The operators still check, route such an event to `weir.late` with reason
  `behind_watermark`, and the integration tests assert that the count is zero.

## Consequences

- Results are deterministic, including across kills: the same bytes in, the same bytes out.
- The end-to-end latency floor is `L`: an event is processed when the arrival clock has moved `L`
  past its event time. docs/benchmarks.md measures it.
- The design trusts the ingest clock and its per-partition monotonicity. The test harness
  checks monotonicity where it writes records to Kafka (`kafka_io.produce`) and refuses a
  violation, naming the partition, the offset and both times; the job does not check it, and a real
  ingest layer must keep the promise.
- A clock that is wrong in the past makes an event late, which is visible in `weir.late`. A clock
  that is wrong in the future is rejected at validation (`implausible_event_time`, more than 5
  minutes ahead of arrival).

## Rejected alternatives

- **Late means behind the watermark.** The textbook rule. Cost: late sets that change with timing
  and with every restore, which makes byte-for-byte comparison impossible, and a crash test that
  fails at random.
- **Phased replay: wait until the watermark is in place before sending late events.** Hides the
  problem in the test driver. Cost: it does not help after a restore (the watermark starts from the
  minimum again), and production data does not arrive in phases.
- **Store a lateness floor in the checkpoint.** PyFlink's `KeyedProcessFunction` has no operator
  state; keyed state would miss the first event of every new key, and a broadcast stream has an
  ordering problem of its own. Cost: complexity that still does not make the rule a function of
  the record.
- **Event-time watermarks taken from the payload.** One bad clock could push the watermark into the
  future and make every later event late. It is also not available: see fact 1.
