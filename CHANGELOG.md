# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

First release.

### Added

- A pure core (`weir.core`, standard library only): strict decoding with eleven rejection reasons,
  per-account deduplication, a data-defined lateness rule, 1-hour and 24-hour features, four rules,
  and an authorization-to-settlement reconciliation state machine with deadlines and orphan
  handling. Outputs are canonical JSON.
- A PyFlink job over Kafka with watermarks derived from arrival time, heartbeats per partition,
  RocksDB state with incremental checkpoints, and four exactly-once Kafka sinks (decisions,
  reconciliation, late events, dead letters). Start-up guards refuse a source parallelism above the
  partition count, a transaction timeout above the broker's maximum, and a checkpoint that could
  outlive its transactions.
- An in-memory reference runtime and a seeded scenario generator with every anomaly the pipeline
  handles, including one hot account.
- A kill harness that stops the TaskManager during a run and compares the committed output with
  the reference; six injected flaws, each of which the comparison must catch.
- An archive to Parquet and a PySpark backfill, written independently of the stream code, with a
  stream-versus-batch report and an exact explanation rule for differences caused by late events.
- An SNS-to-SQS alert bridge (at-least-once, offsets committed after publishing) and an idempotent
  SQLite consumer, tested against moto with a crash between publishing and the offset commit.
- Benchmarks for throughput, end-to-end latency (committed and uncommitted), checkpoint cost and
  recovery time, with the protocol fixed before measuring (`docs/benchmarks.md`).
- `weir demo`, the quickstart: a small scenario through the running stack, summarised.
- Documentation: architecture, semantics, operations, testing, benchmarks, lessons, and twelve
  design records.
- CI: lint, unit tests on Python 3.12 and 3.13, integration, a matrix of injected flaws, a
  clean-clone run of the quickstart, and a weekly ten-kill soak workflow.

### Fixed

- Seeded scenario replays (`weir run`, the integration and flaw tests) are produced at 30 records
  per second in arrival order, while the kills happen, instead of all at once; `weir run --rate`
  sets the rate. The final-heartbeat re-send starts once production has ended, and a failing run
  stops its producer before the error propagates. The results do not depend on the rate.
- The TaskManager service restarts when it exits with an error, such as the Beam reference-count
  exit during a failover cancel.
- The read_uncommitted end check of the harness reads on when a partition's end event comes below
  the high watermark fetched afterwards, and accepts a trailing gap of control records after one
  recheck, instead of raising.
- The CI `integration` job runs as parallel legs.
