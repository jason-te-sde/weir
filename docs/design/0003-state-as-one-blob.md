# 0003: Each key's state is one canonical JSON blob

## Context

The account operator keeps, per `account_id`, the event ids it has seen (for dedup), the on-time
events waiting for their timer, and the last 24 hours of authorizations (for features). The
reconciliation operator keeps, per `auth_id`, the authorization, whether it is settled, its
deadline, and any settlements that arrived first. Flink offers `ValueState`, `ListState`,
`MapState` and others.

## Decision

- Each operator keeps one `ValueState[bytes]` per key. The bytes are the state encoded as canonical
  JSON (`weir.core.codec`: sorted keys, no spaces).
- The same encoding is used by the pure core, the reference runtime and the Flink adapter. The
  adapter does three things: decode the blob, call the pure function, write the new blob and
  register the timers it asked for. The reference runtime does the same with a dictionary.
- A round trip `decode(encode(s)) == s` and the canonical form are property-tested.

## Consequences

- The Flink operator and the reference run exactly the same state transitions on exactly the same
  bytes, which is what makes "byte for byte equal to the reference" a meaningful test.
- Typical accounts have a small history in a 24-hour window, so reading and writing the whole
  blob is cheap and the code is simple.
- **The cost is the hot account.** Every event of a key reads and rewrites the key's whole blob,
  so a key with N events in its window costs O(N) per event, O(N squared) bytes over the window. The
  scenario contains one such account (2,000 authorizations inside one hour, card testing) and
  the stream matches the reference on it; the cost of that account was not measured separately.
  Nothing in the job bounds the size of a blob, so a much hotter key would slow the operator that
  owns it, and with it that key's partition.
- The state grows with the number of accounts, and the checkpoint size with it
  (docs/benchmarks.md, B3).

## Rejected alternatives

- **`MapState` or `ListState` keyed by event time.** The history becomes many small entries; an
  event touches only the entries it needs, so the cost per event stops growing with the size of the
  window. This is the way out if hot keys matter. Cost: a second encoding that the reference
  runtime would have to imitate or the byte-level comparison loses its meaning; many more state
  accesses per event, each of which is a call from the Python worker into the Java state backend
  (whether that is cheaper than one larger read under one-element bundles was not measured); and
  the sorted-history logic would move out of a pure function into state access patterns.
- **Several `ValueState`s per operator** (one for `seen`, one for `pending`, one for `history`).
  Smaller writes, but three encodings to keep in step and no gain on the dominant cost, the
  history.
