# weir

Real-time risk features and reconciliation for payment events: Kafka and Apache Flink (PyFlink)
with event-time correctness and exactly-once output, checked against a pure-Python reference and a
PySpark backfill.

weir takes authorization and settlement events from Kafka, computes per-account 1-hour and 24-hour
features, applies four rules to decide `approve`, `review` or `decline`, reconciles each
authorization with its settlement by event-time timers, sends bad data to a dead-letter topic and
late data to its own, and raises alerts through SNS and SQS. The same results come out every time:
on a clean run and after the TaskManager is killed mid-stream, byte for byte equal to a pure-Python
reference, and in agreement with an independent PySpark recomputation.

## What it is, and what it is not

- **It is** post-authorization monitoring: a near-real-time feature and reconciliation pipeline
  over payment events that have already been decided.
- **It is not** the synchronous authorization path. It does not answer a card terminal, and a
  decision here is a monitoring result, not an approval to charge.
- All business logic is a set of pure functions in `weir.core`, standard library only. The Flink
  job is a thin adapter around them, and the reference runtime runs the same functions in memory.

## Quickstart

Docker is the only requirement, and the stack needs several GB of memory: the TaskManager has a
3072 MB process size and the Kafka broker a 768 MB heap, and every measurement in this repository
ran on a Docker VM with 7.75 GiB. The second command runs in a container that mounts the host's Docker socket, to submit
the job; see [SECURITY.md](SECURITY.md). From a clone of this repository:

```bash
docker compose up -d --build --wait
docker compose run --rm tools weir demo
```

The first command builds the images and starts Kafka, a Flink JobManager and TaskManager, and a
local SNS/SQS simulator (moto). The second replays a small seeded scenario (100 accounts spread
over 30 minutes, with duplicates, late events, bad records and a few scripted edge cases) through the running job and
prints what came out. The scenario is replayed at 30 records per second, so the run takes about twelve minutes (measured
on one Docker VM, with the TaskManager unlimited and limited to 0.8 and 0.6 CPU). It ends like this (seed 7, so the counts are
the same on every run):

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

## What is guaranteed, and where it is tested

Each guarantee has a test that would fail without it, and a CI job that runs that test.

| Guarantee | Test | CI job |
| --- | --- | --- |
| **Exactly-once output.** The TaskManager is killed several times mid-run; what a `read_committed` consumer sees equals the reference exactly, with no event missing and none twice. The same run reads the uncommitted records too, to show the rolled-back duplicates the transactions hid. A weekly soak repeats it with ten kills on a new seed, and a manual run on three machines, with a network between the job, the broker and the harness, passed three seeds with ten kills each ([three-machine soak](docs/multihost-soak.md)). | [`test_crash.py`](tests/integration/test_crash.py) | [`integration`](.github/workflows/ci.yml), [`weekly`](.github/workflows/weekly.yml) |
| **Deterministic event-time results.** Out-of-order, duplicate, late and malformed input produces the same bytes on every run, equal to a pure-Python reference. An event judged on time is never behind the watermark ([proof](docs/semantics.md#why-an-on-time-event-is-never-behind-the-watermark)), and the tests count that it never is. | [`test_flink_vs_reference.py`](tests/integration/test_flink_vs_reference.py), [`test_reference.py`](tests/unit/test_reference.py) | [`integration`](.github/workflows/ci.yml), [`unit`](.github/workflows/ci.yml) |
| **Stream and batch agree.** A PySpark job, written independently of the stream code, recomputes the features and the reconciliation from an archive: no differences without late events, and every difference with them is explained by a late event. | [`test_stream_vs_batch.py`](tests/integration/test_stream_vs_batch.py), [`test_backfill_small.py`](tests/spark/test_backfill_small.py) | [`integration`](.github/workflows/ci.yml) |
| **The suite can turn red.** Six injected flaws (an at-least-once sink, arrival-order processing, no tie-break, forwarding late events, a window off by one, deduplication after the lateness check) are each caught. | [`test_flaws.py`](tests/integration/test_flaws.py) | [`flaws`](.github/workflows/ci.yml), one cell per flaw |

The quickstart itself is run by the [`clean-clone`](.github/workflows/ci.yml) job on a fresh clone.
The per-test detail, and the test of the alert bridge, are in [docs/testing.md](docs/testing.md).

## Measured numbers

Machine `m2-docker-8cpu-8g` (Apple M2, 16 GB host; Docker Desktop VM with 8 CPUs and 7.75 GiB),
one broker, one JobManager, one TaskManager with 4 slots; parallelism 2 unless stated; RocksDB
with incremental checkpoints and exactly-once sinks, allowed lateness 2 s; commit `eb13537`. Measured in the
correctness configuration (one element per Python bundle, [ADR 0010](docs/design/0010-python-timers-and-checkpoints.md)).
The protocol, every run and the raw files are in [docs/benchmarks.md](docs/benchmarks.md).

| What | Result |
| --- | --- |
| End-to-end latency, checkpoint interval 1000 ms, rate 106.1 events/s | `read_committed` p50 2,063 ms, p99 3,154 ms; `read_uncommitted` p50 1,511 ms, p99 2,271 ms |
| End-to-end latency, checkpoint interval 5000 ms | `read_committed` p50 4,061 ms, p99 6,927 ms; `read_uncommitted` p50 1,503 ms, p99 2,269 ms |
| What exactly-once costs in latency | at a 5 s interval `read_committed` p50 is 2.56 s above `read_uncommitted`, close to half the interval |
| Checkpoint duration, median, 2000 ms interval | 115.5 ms at 10,000 accounts; 130.5 ms at 100,000 accounts |
| Recovery after a TaskManager kill, median of 10 kills | 26.2 s to the first committed decision; 29.5 s to the first decision for an input that arrived after the kill (each includes a 3 s pause before the restart) |
| Throughput scaling, parallelism 1, 2, 4 | roughly doubles from 1 to 2 and rises by half from 2 to 4 (events per second per run are in the [benchmarks](docs/benchmarks.md)) |

## What is not covered

One broker and only the TaskManager is killed; no JobManager failures, savepoint upgrades or
network partitions; SNS and SQS are simulated; a Kafka record with a null value is dropped by the
connector before the job sees it. The full list is in [docs/testing.md](docs/testing.md), and
what was left out on purpose, with the cost of each, is in
[ADR 0008](docs/design/0008-scope.md).

## Documentation

- [Architecture](docs/architecture.md): the data flow, the layers, the commands
- [Semantics](docs/semantics.md): decoding, deduplication, lateness and the proof, features, rules, reconciliation, output schemas
- [Operations](docs/operations.md): lag, checkpoints, a stalled watermark, dead-letter spikes, transaction timeouts, restart loops
- [Testing](docs/testing.md), [Benchmarks](docs/benchmarks.md), [Lessons](docs/lessons.md)
- [Design records](docs/design): why each choice was made and what it cost
- [Contributing](CONTRIBUTING.md), [Security](SECURITY.md), [Changelog](CHANGELOG.md)

## License

MIT, see [LICENSE](LICENSE).
