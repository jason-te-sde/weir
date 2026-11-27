# Operations

What to look at when something is wrong. Each entry gives the symptom, how to confirm it, and what
to do. Commands assume the compose stack in the repository directory; replace `<jid>` with the job
id from `weir status`.

Useful first looks:

```
weir status                                   # the cluster and its jobs
docker compose ps                             # container health
curl -s localhost:8081/jobs/<jid>/exceptions  # why the job last restarted
```

## Consumer lag

**Symptom.** Decisions arrive late, or `weir.decisions` stops growing while `weir.events` does.

**Confirm.** The Flink source commits its offsets under the group `weir` when a checkpoint
completes, so the lag is visible to Kafka:

```
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group weir
```

The `LAG` column is per partition. A lag that grows steadily means the job is slower than the input:
the shipped configuration processes a few hundred events per second per job (docs/benchmarks.md, B1),
so compare the arrival rate with that. A lag on a single partition points at a hot key
([ADR 0003](design/0003-state-as-one-blob.md)).

**Do.** If the rate is above capacity, raise the parallelism (up to the partition count, 4:
`weir job submit --parallelism 4`) or reduce the input. If one partition lags, find the hot account.
Committed output trails the input by up to one checkpoint interval even when nothing is wrong
(docs/benchmarks.md, B2).

## Failing checkpoints

**Symptom.** The job restarts repeatedly, or committed output stops growing.

**Confirm.**

```
curl -s localhost:8081/jobs/<jid>/checkpoints
```

Look at `counts` (`failed`, `restored`, `in_progress`) and at `latest.failed`.
`tolerable-failed-checkpoints` is 0, so a failed checkpoint of a kind that Flink counts against the
tolerance fails the job, which restarts from the last good checkpoint;
`curl -s localhost:8081/jobs/<jid>/exceptions` shows the reason. Some failure reasons are not
counted: the benchmark runs had 1 to 4 failed checkpoints per job without a restart
([docs/benchmarks.md](benchmarks.md)), so a nonzero `failed` count does not by itself mean a
failover. A checkpoint that takes longer than 120 s is failed on purpose
([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)).

**Do.** Slow checkpoints under backlog come from backpressure: an aligned checkpoint took up to 79 s
in testing. Reduce the input rate or let the backlog drain. If checkpoints fail with a storage
error, check that the `checkpoints` volume is mounted and writable by the `flink` user.

## A stalled watermark

**Symptom.** Events are accepted but no decisions appear, or reconciliation outcomes
(`unsettled`, `orphan_settlement`) never come out. Event-time timers fire only when the watermark
passes them.

**Confirm.** Read the watermark of the account operator:

```
curl -s localhost:8081/jobs/<jid> | python3 -c 'import sys,json; [print(v["id"], v["name"][:30]) for v in json.load(sys.stdin)["vertices"]]'
curl -s localhost:8081/jobs/<jid>/vertices/<account-vertex-id>/watermarks
```

A value of `-9223372036854775808` is `Long.MIN_VALUE`: that subtask has not seen a watermark. There
are two usual causes:

- **Missing heartbeats.** A partition that receives no records holds the watermark back, and the
  producer is supposed to send heartbeats to every partition
  ([ADR 0002](design/0002-heartbeats-not-idleness.md)). Check the latest record on each partition:
  `docker compose exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 --topic weir.events`
  shows the end offsets, and a partition whose end offset does not move is the candidate.
- **A partition with no reader.** A source parallelism above the partition count leaves a subtask
  without a partition. The job refuses to start in that case; if you see it anyway, check the
  partition count with `kafka-topics.sh --describe --topic weir.events`.

**Do.** Restore the heartbeat producer for the silent partition, or restart the job with a source
parallelism that does not exceed the partition count. After a restore from a checkpoint the
watermark starts again from the minimum and rises with the next records, so it can sit at the
minimum briefly; a quiet partition after a restart needs a heartbeat to leave it.

## Dead-letter spikes by reason

**Symptom.** `weir.dlq` grows faster than usual.

**Confirm.** Count by reason (the reason is the first field of each record):

```
docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic weir.dlq --from-beginning --timeout-ms 10000 \
  --isolation-level read_committed | grep -o '"reason":"[a-z_0-9]*"' | sort | uniq -c
```

What the reasons mean ([docs/semantics.md](semantics.md)):

| Reason | Usual cause |
| --- | --- |
| `duplicate` | a producer retrying; identical or conflicting copies of an `event_id` |
| `malformed_json`, `not_utf8`, `not_an_object` | a broken producer or serializer; the `raw` field shows the bytes |
| `unknown_type`, `unsupported_schema_version`, `missing_field`, `wrong_type` | a producer on a different schema version |
| `bad_amount`, `unsupported_currency` | a value outside the accepted range, or a currency other than USD |
| `implausible_event_time` | a producer clock more than 5 minutes ahead |

**Do.** Fix the producer. The `weir.late` topic has its own reasons (`late`; `behind_watermark` must
never appear) and a growth in `late` means the arrival-time minus event-time gap exceeds 2 s: a slow
or retrying producer, or a clock that is behind.

## Transaction timeout errors

**Symptom.** `InvalidTxnStateException`, `ProducerFencedException` or "transaction ... timed out" in
the logs, or output that is missing after a long stall.

**Confirm.**

```
docker compose logs taskmanager | grep -i -E "InvalidTxnState|ProducerFenced|transaction"
```

The sinks' transactions last up to 300000 ms (`WEIR_TXN_TIMEOUT_MS`) and must be committed by the
checkpoint after the one that opened them. A checkpoint that completes after the broker aborted
the transaction makes the committer drop its records.

**Do.** The job refuses to start unless the checkpoint interval plus the 120 s checkpoint timeout
fits in half the transaction timeout, so the usual cause is a changed setting (a refusal message
names the values) or a broker-side maximum (`transaction.max.timeout.ms`) below the sinks' timeout.
Restore the defaults, or raise the transaction timeout and the broker maximum together.

## A TaskManager in a restart loop

**Symptom.** The job's state alternates between RESTARTING and RUNNING, `restored` climbs.

**Confirm.**

```
curl -s localhost:8081/jobs/<jid>/exceptions
docker compose logs --tail 200 taskmanager
docker stats --no-stream
```

The exception history names the failing operator. Two causes have been seen in this project: an
`OutOfMemoryError: Direct buffer memory` in the Kafka source on a TaskManager that had already run
many jobs ([docs/lessons.md](lessons.md); the cause was not investigated), and a TaskManager that
exits while a job is cancelled.

**Do.** Restart the TaskManager (`docker compose restart taskmanager`); the job restarts from the
last checkpoint. If the exception is in a Python operator, read the traceback in the TaskManager log: a start-up guard refusal appears
as a `SystemExit` at submission, not here. The fixed-delay strategy retries 1000 times at 2 s, so a
persistent fault loops for about half an hour before the job fails for good.
