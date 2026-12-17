# Architecture

weir watches payment events after an authorization has been decided elsewhere. It computes
per-account risk features, applies rules, reconciles authorizations against settlements, and
routes bad and late data to their own topics. It is not in the synchronous authorization path: a
decision here is a near-real-time monitoring result, not an answer to a card terminal.

## Data flow

```
ingest (generator, or a producer)
   |  Kafka record timestamp = arrival time, one partition per account hash
   v
weir.events  (4 partitions)
   |
   |  Flink job (PyFlink), parallelism 2, checkpoint every 2 s, RocksDB, exactly-once sinks
   |
   |  source: per-partition watermarks from arrival time, allowed lateness 2 s
   |    v
   |  validate (stateless)  --------------------------------------> side output: dlq
   |    v   heartbeats are dropped here
   |  key_by account_id
   |    v
   |  account (KeyedProcessFunction) ---> decisions
   |    |                         `-----> side output: late, dlq (duplicates)
   |    v   on-time events, forwarded in event-time order
   |  key_by auth_id
   |    v
   |  recon (KeyedProcessFunction) -----> recon
   |                              `-----> side output: late (behind_watermark), dlq
   v
four Kafka sinks, EXACTLY_ONCE: weir.decisions, weir.recon, weir.late, weir.dlq

weir.* --(read_committed)--> weir archive (Parquet) --> PySpark backfill --> reconciliation report
weir.decisions + weir.recon --> weir bridge --> SNS topic --> SQS queue --> weir alerts drain (SQLite)
```

## Layers

The import direction is enforced: `weir.core` may import only the standard library and itself
(`tests/unit/test_purity.py` walks the syntax trees).

| Package | Responsibility | Depends on |
| --- | --- | --- |
| `weir.core` | event model, decoding and validation, account and reconciliation state machines, rules, canonical JSON, configuration | standard library |
| `weir.flink` | the job graph and the adapters around the state machines; the settings and start-up guards | core, PyFlink (Flink image only) |
| `weir.reference` | an in-memory runtime that runs the same core: per-key ordering and timers, giving the expected output | core |
| `weir.gen` | the seeded scenario generator and ingest stamping | core |
| `weir.harness` | Kafka reads and writes, the Flink REST client, job control, kill injection, output comparison | core, gen, reference, confluent-kafka |
| `weir.batch` | the archive and the PySpark backfill and comparison | core (decoding and record formats only), reference (the `Outputs` type), PySpark, Arrow |
| `weir.alerts` | the Kafka-to-SNS bridge and the idempotent SQS consumer | reference (the `Outputs` type), boto3, confluent-kafka |
| `weir.bench` | the benchmark drivers | harness |
| `weir.demo`, `weir.cli` | the `weir` command | all of the above |

A Flink operator does three things: decode the key's state blob, call the pure function
(`account.on_event`, `account.on_timer`, `recon.on_event`, `recon.on_timer`), then write the new
blob and register the timers the step asked for. A step returns its new state, the records to
emit with their destination, and the timers to set.

## The Flink job

- Parallelism 2 by default; the source parallelism may not exceed the 4 partitions (the job
  refuses to start otherwise).
- Python operators run with one element per bundle, and every timer is registered when an event
  arrives ([ADR 0010](design/0010-python-timers-and-checkpoints.md)). The account's cleanup timers
  are rounded up to an hourly grid, so a watermark advance never has more than one per account and
  hour to fire ([ADR 0013](design/0013-cleanup-timers-on-an-hourly-grid.md)).
- RocksDB with incremental checkpoints to a shared volume (`file:///checkpoints`), interval 2000
  ms, timeout 120 s, no tolerated failed checkpoints
  ([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)). Restart strategy:
  fixed delay, 1000 attempts, 2 s.
- Four Kafka sinks, all `EXACTLY_ONCE`, transactional id prefixes `weir-decisions`, `weir-recon`,
  `weir-late` and `weir-dlq`, `transaction.timeout.ms` 300000. A consumer sees a record only after
  the checkpoint that contains it completes, which costs about half a checkpoint interval of
  latency (docs/benchmarks.md, B2).
- The start-up guards refuse a job whose source parallelism exceeds the partitions, whose
  transaction timeout exceeds the broker's maximum, or whose checkpoint interval plus timeout
  exceeds half the transaction timeout. A refusal is a Python `SystemExit`, so `flink run` exits
  non-zero and `weir job submit` prints the reason.

## The stack

`compose.yaml` starts one Kafka broker (KRaft, 4 partitions per topic, infinite retention), a Flink
JobManager and a TaskManager (4 slots) built from `docker/flink/Dockerfile`, and moto. The `tools`
service (profile `tools`) is the image with PySpark, a Docker client and the `weir` command; the
repository is mounted into it. Versions are pinned in one file, `docker/versions.env`, and
`scripts/check_versions.py` checks the Dockerfiles, the compose file and the lockfile against it.

| Address | Where |
| --- | --- |
| Kafka | `127.0.0.1:19092` from the host, `kafka:9092` from containers (`WEIR_BOOTSTRAP`) |
| Flink REST | `http://127.0.0.1:8081` (`WEIR_FLINK_REST`) |
| moto | `http://127.0.0.1:5050` from the host, `http://moto:5000` from containers (`WEIR_MOTO_ENDPOINT`) |

## Commands

| Command | What it does |
| --- | --- |
| `weir topics reset` | delete and recreate the five topics, empty |
| `weir status` | the Flink cluster and its jobs |
| `weir job submit` / `weir job cancel` | submit the job (printing its id) / cancel every active job |
| `weir demo` | the quickstart: replay a 100-account, 30-minute scenario and summarise the outputs |
| `weir run --seed N [--kills K] [--timeout S] [--env NAME=VALUE]` | replay a seeded scenario, optionally killing the TaskManager `K` times, and compare with the reference. `--timeout` is the budget of each wait (default 1200 s plus 120 s per kill). `--env` is passed to the job; `WEIR_ALLOWED_LATENESS_MS` also reaches the reference, and `WEIR_FLAW` never does, since the flaw is what is being detected |
| `weir archive --out DIR` | write every topic to Parquet |
| `weir backfill --archive DIR --out FILE` | recompute in PySpark and compare with the stream. PySpark is only in the tools image (`docker compose --profile tools run --rm tools weir backfill ...`). It reads the settle window from `WEIR_SETTLE_WINDOW_MS`, default 72 hours; the harness scenarios run with 2 hours, so backfill an archive of one with `-e WEIR_SETTLE_WINDOW_MS=7200000`, or the reconciliation reports differences that are not defects |
| `weir bridge` | publish alerts from the output topics to SNS |
| `weir alerts setup` / `drain` / `list` | create the topic and queue; store queued alerts in SQLite; print them |
| `weir bench throughput\|latency\|checkpoints\|recovery` | the benchmarks ([docs/benchmarks.md](benchmarks.md)) |

`weir demo`, `weir run` and `weir job` use the Docker client to submit the job and, for kills, to
stop and start the TaskManager.

## Where each claim lives

[docs/semantics.md](semantics.md) states the rules; [docs/testing.md](testing.md) maps each
guarantee to its tests and CI job; [docs/design](design) holds the decisions and what each cost.
