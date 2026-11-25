# 0007: The alert bridge is at-least-once, and the consumer is idempotent

## Context

Review and decline decisions and every reconciliation outcome other than `matched` become alerts
on an SNS topic, delivered to an SQS queue. SNS cannot take part in a Kafka transaction, so
exactly-once from `weir.decisions` to SNS is not available.

## Decision

- The bridge reads `weir.decisions` and `weir.recon` with `read_committed` isolation and publishes
  in batches of 10 (the SNS batch limit). It commits the Kafka offsets only after a whole poll's
  alerts are published. A crash between the two replays the poll, so duplicates are possible and
  lost alerts are not.
- Every alert carries `alert_id`, the first 32 hex digits of the SHA-256 of the topic name, a
  newline and the record bytes. The same record always gets the same id.
- The consumer stores an alert in SQLite with `INSERT OR IGNORE` on `alert_id`, commits, and only
  then deletes the SQS message. A redelivered or duplicated alert is stored once.
- A test crashes the bridge after the 50th publish and before the offset commit, restarts it, and
  asserts that the stored set equals the expected set exactly.

## Consequences

- Delivery to the queue can contain duplicates; the stored set does not.
- A crash in the consumer between store and delete delivers the message again; the primary key
  absorbs it.
- A message that is not valid alert JSON stops the drain: there is no dead-letter queue for the
  consumer.
- The id depends on the record's bytes, so changing an output format changes the ids of all alerts
  that follow.

## Rejected alternatives

- **Exactly-once to SNS.** Not possible without a transactional outbox, which would be another
  system to build and to fail.
- **Offsets committed before publishing.** At-most-once: a crash loses alerts silently.
- **Deduplicate in the bridge.** The bridge would need durable memory of what it published, which
  is the problem the idempotent consumer already solves at the edge.
