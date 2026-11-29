# 0004: JSON with a schema version, not Avro

## Context

Events are authorizations, settlements and heartbeats. Something has to define the wire format
and reject what does not fit.

## Decision

- UTF-8 JSON objects with a `type` and a `schema_version` (currently 1).
- Strict decoding in `weir.core.decode`: duplicate keys, non-finite numbers, booleans where
  integers belong, and unknown types or versions are all rejected, with a reason from a fixed list
  (`null_value`, `not_utf8`, `malformed_json`, `not_an_object`, `unknown_type`,
  `unsupported_schema_version`, `missing_field`, `wrong_type`, `bad_amount`, `unsupported_currency`,
  `implausible_event_time`; deduplication adds `duplicate`). Rejected records go to `weir.dlq`.
- All outputs are canonical JSON, so outputs can be compared as byte strings.

## Consequences

- No schema registry, no extra service, and a reader can read any topic with a console consumer.
- Rejecting an unknown `schema_version` demonstrates the part of schema evolution the project needs.
- Canonical bytes make the comparison with the reference and with the batch side exact, with no
  floating-point values anywhere (amounts are integers in minor units).
- Cost: bigger messages than Avro, no compatibility checking between versions, and no code
  generation. A second schema version would need a decoder change and a plan for the topics'
  existing records.

## Rejected alternatives

- **Avro with a schema registry.** One more service to run and to fail, to buy format evolution
  that a single-version project does not use. Cost of rejecting it: the limits above.
- **Protobuf.** The same trade, with a build step.
- **JSON without a version.** Cheapest, but then there is nothing to reject and nowhere to put
  the first change.
