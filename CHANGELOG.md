# Changelog

All notable changes are listed here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

## [Unreleased]

### Added

- A kill-and-compare soak on three DigitalOcean machines, with the broker, the Flink cluster and
  the harness on separate hosts and a protocol committed before the runs
  (`docs/multihost-soak.md`). After the fix below, three seeds pass with ten TaskManager kills
  each, all four outputs equal to the reference.

### Fixed

- The checkpoint taken when a replay ended could outlast the 120 s timeout: the final flush
  heartbeat fired one account cleanup timer per event, about 40,000, ahead of the checkpoint
  barrier. Cleanup timers are now rounded up to an hourly grid, at most one per account and hour,
  and the outputs are unchanged (`docs/design/0013-cleanup-timers-on-an-hourly-grid.md`). Re-run
  on three machines, the checkpoint at the end of production completes in 5.5 to 7.3 s instead of
  about two minutes, and the seed that failed passes (`docs/multihost-soak.md`, attempt 3).

### Changed

- The README is shorter and plainer. Nothing it said is lost: the details it dropped were already
  in `docs/benchmarks.md`, `docs/testing.md` and `docs/multihost-soak.md`.
- The tools image (PySpark backfill) runs on Java 25 instead of 17; Spark 4.3 supports 17, 21 and
  25. Dependabot no longer proposes major updates of that JRE.
- GitHub Actions moved to their Node 24 majors (checkout, setup-uv, setup-buildx, build-push,
  upload-artifact); boto3 1.44.13 and hypothesis 6.170.23 in the lockfile.

## [0.1.0] - 2026-11-28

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
- Paced replays: every seeded scenario (`weir run`, the integration and flaw tests, the weekly
  soak) is produced in arrival order at 30 records per second while the kills happen, which keeps
  the four partitions read evenly and checkpoints short (ADR 0012). `weir run --rate` sets the
  rate; the results do not depend on it.
- Compose restarts the TaskManager when it exits with an error, such as Beam's reference-count
  exit during a failover cancel.
- CI: lint, unit tests on Python 3.12 and 3.13, the integration tests as parallel legs, a matrix
  of injected flaws, a clean-clone run of the quickstart, and a weekly ten-kill soak workflow.

[Unreleased]: https://github.com/jason-te-sde/weir/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/jason-te-sde/weir/releases/tag/v0.1.0
