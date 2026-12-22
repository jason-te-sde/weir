# weir

[![ci](https://github.com/jason-te-sde/weir/actions/workflows/ci.yml/badge.svg)](https://github.com/jason-te-sde/weir/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

weir computes real-time risk features and reconciliation for payment events with Kafka and Apache
Flink (PyFlink). Its output is exactly-once and deterministic: byte for byte equal to a pure-Python
reference, also after the TaskManager is killed, and in agreement with an independent PySpark
recomputation.

weir reads authorization and settlement events from Kafka, computes per-account 1-hour and 24-hour
features, applies four rules to decide `approve`, `review` or `decline`, and reconciles each
authorization with its settlement by event-time timers. Bad records go to a dead-letter topic, late
ones to a topic of their own, and alerts go out through SNS and SQS. All business logic is a set of
pure functions in `weir.core`, standard library only; the Flink job is a thin adapter around them,
and the reference runtime runs the same functions in memory.

weir is post-authorization monitoring. It is not the synchronous authorization path: a decision here
is a monitoring result, not an approval to charge.

## Features

- Per-account 1-hour and 24-hour features in event time, with deduplication and a data-defined
  lateness rule.
- Four decision rules, and an authorization-to-settlement reconciliation with deadlines and orphan
  handling.
- Exactly-once output through four transactional Kafka sinks, with RocksDB incremental checkpoints.
- Strict decoding with eleven rejection reasons, a dead-letter topic and a late-event topic.
- Alerts through SNS and SQS (a local simulator, moto, in the Docker stack).
- A PySpark backfill, written independently of the stream code, that recomputes the features and
  the reconciliation from an archive.
- Start-up guards that refuse a source parallelism above the partition count, a transaction timeout
  above the broker's maximum, and a checkpoint that could outlive its transactions.

## Quickstart

You need Docker, with several GB of memory for its VM: the TaskManager has a 3,072 MB process size
and the Kafka broker a 768 MB heap. From a clone of this repository:

```bash
docker compose up -d --build --wait
docker compose run --rm tools weir demo
```

The first command builds the images and starts Kafka, a Flink JobManager and TaskManager, and the
SNS/SQS simulator. The second replays a seeded scenario (100 accounts over 30 minutes, with
duplicates, late events, bad records and scripted edge cases) at 30 records per second, which takes
about twelve minutes, and prints what came out. It submits the job through the host's Docker socket;
see [SECURITY.md](SECURITY.md). With seed 7 it ends like this on every run:

```text
committed records per output topic:
  weir.decisions: 7998 records
  weir.recon: 8363 records
  weir.late: 198 records
  weir.dlq: 186 records
5 sample decisions:
  decline  acct-0027  event evt-0003096  amount 37.01 USD  rules merchant_fanout,velocity  count_1h 7
  review  acct-0033  event evt-0003879  amount 109.26 USD  rules velocity  count_1h 5
  approve  acct-0027  event evt-0003218  amount 10.79 USD  rules none  count_1h 0
  ...
the stream's output matches the reference byte for byte; 0 on-time events fell behind the watermark
```

Stop everything with `docker compose down -v`. `scripts/demo.sh` runs the two commands above.

## Correctness

Each guarantee has a test that fails without it, and a CI job that runs that test.

| Guarantee | Test | CI job |
| --- | --- | --- |
| Exactly-once output: with the TaskManager killed several times mid-run, what a `read_committed` consumer sees equals the reference, with no event missing and none twice. A weekly soak repeats it with ten kills on a new seed. | [`test_crash.py`](tests/integration/test_crash.py) | [`integration`](.github/workflows/ci.yml), [`weekly`](.github/workflows/weekly.yml) |
| Deterministic event-time results: out-of-order, duplicate, late and malformed input produce the same bytes on every run, equal to the reference. An event judged on time is never behind the watermark ([proof](docs/semantics.md#why-an-on-time-event-is-never-behind-the-watermark)). | [`test_flink_vs_reference.py`](tests/integration/test_flink_vs_reference.py), [`test_reference.py`](tests/unit/test_reference.py) | [`integration`](.github/workflows/ci.yml), [`unit`](.github/workflows/ci.yml) |
| Stream and batch agree: the PySpark recomputation finds no difference without late events, and every difference with them is explained by a late event. | [`test_stream_vs_batch.py`](tests/integration/test_stream_vs_batch.py), [`test_backfill_small.py`](tests/spark/test_backfill_small.py) | [`integration`](.github/workflows/ci.yml) |
| The suite can turn red: six injected flaws (an at-least-once sink, arrival-order processing, no tie-break, forwarding late events, a window off by one, deduplication after the lateness check) are each caught. | [`test_flaws.py`](tests/integration/test_flaws.py) | [`flaws`](.github/workflows/ci.yml), one job per flaw |

The same kill-and-compare test ran on three DigitalOcean machines, with the broker, the Flink
cluster and the harness on separate hosts: three seeds with ten TaskManager kills each, and all four
outputs equal to the reference in every run ([three-machine soak](docs/multihost-soak.md)). The
quick start itself runs in the [`clean-clone`](.github/workflows/ci.yml) job.

## Performance

Measured on an Apple M2 (Docker VM with 8 CPUs and 7.75 GiB): one broker, one JobManager, one
TaskManager with 4 slots, parallelism 2, RocksDB with incremental checkpoints, exactly-once sinks,
and one element per Python bundle, the setting that keeps restores correct
([ADR 0010](docs/design/0010-python-timers-and-checkpoints.md)).

| What | Result |
| --- | --- |
| End-to-end latency, 1 s checkpoint interval, 106.1 events/s | `read_committed` p50 2,063 ms, p99 3,154 ms |
| End-to-end latency, 5 s checkpoint interval | `read_committed` p50 4,061 ms, p99 6,927 ms; `read_uncommitted` p50 1,503 ms |
| Checkpoint duration, median, 2 s interval | 115.5 ms at 10,000 accounts; 130.5 ms at 100,000 accounts |
| Recovery after a TaskManager kill, median of 10 | 29.5 s to the first decision for an input that arrived after the kill |
| Throughput at parallelism 1, 2 and 4 (median events/s) | 110.2, 212.2 and 322.1 |

On the three machines, the checkpoint taken when production ends took 112.6 s and 114.7 s, and
expired at the 120 s timeout in the third seed. Rounding the per-event cleanup timers up to an
hourly grid ([ADR 0013](docs/design/0013-cleanup-timers-on-an-hourly-grid.md)) cut it to 5.5 to
7.3 s with the outputs unchanged. The protocol, every run and the raw files are in
[docs/benchmarks.md](docs/benchmarks.md) and [docs/multihost-soak.md](docs/multihost-soak.md).

## Documentation

- [Architecture](docs/architecture.md): the data flow, the layers, the commands
- [Semantics](docs/semantics.md): decoding, deduplication, lateness and the proof, features, rules,
  reconciliation, output schemas
- [Operations](docs/operations.md): lag, checkpoints, a stalled watermark, dead-letter spikes,
  transaction timeouts, restart loops
- [Testing](docs/testing.md), [benchmarks](docs/benchmarks.md),
  [three-machine soak](docs/multihost-soak.md), [lessons](docs/lessons.md)
- [Design records](docs/design): why each choice was made and what it cost
- [Contributing](CONTRIBUTING.md), [security](SECURITY.md), [changelog](CHANGELOG.md)

## Limitations

- One Kafka broker. Only the TaskManager is killed: no JobManager failures, savepoint upgrades or
  network partitions are tested.
- SNS and SQS are simulated.
- The Kafka connector drops a record with a null value before the job sees it.
- Throughput is a few hundred events per second, the cost of one element per Python bundle.

What was left out on purpose, with the cost of each, is in [ADR 0008](docs/design/0008-scope.md).

## License

MIT. See [LICENSE](LICENSE).
