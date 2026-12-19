# Lessons

Things that were found by running the system, in the order a reader is most likely to hit them. Each
entry says what was observed, what it cost, and what the repository does about it. Where the cause
was not established, it says so.

## Found before the design was fixed (a feasibility spike)

1. **PyFlink's `from_source` ignores a Python `TimestampAssigner`.** The watermark that the source
   actually uses comes from the Kafka record timestamp. The design follows: the record timestamp is
   the arrival time, stamped at ingest, and the event time is read from the payload
   ([ADR 0001](design/0001-arrival-time-watermarks.md)). Watermarks are never produced by Python.
2. **A source subtask without a partition holds its watermark at `Long.MIN_VALUE`.** In the spike, one
   partition and parallelism 2 produced no output at all, because no timer ever fired downstream.
   Hence: source parallelism may not exceed the partition count (the job refuses to start), and every
   partition gets heartbeats ([ADR 0002](design/0002-heartbeats-not-idleness.md)).
3. **The Flink client calls `python` from the PATH, and a symlink to a venv's interpreter loses the
   venv.** (`pyvenv.cfg` is not found.) Set `python.client.executable` and `python.executable`
   explicitly to the venv's interpreter, and submit with `-pyclientexec` and `-pyexec`
   (`weir.flink.settings`).
4. **The official Flink image runs as the user `flink`.** Installing packages needs `USER root`
   first, and a switch back at the end. A named volume mounted at `/checkpoints` takes the
   directory's ownership from the image, so the directory is created and chowned in the Dockerfile.
5. **Exactly-once holds under kills.** In the spike, 300,000 input events and two `docker kill`s of
   the TaskManager (two restores from a checkpoint) gave 320,002 records in a `read_committed` read
   with no duplicates, and 337,952 in a `read_uncommitted` read with 17,950 duplicate ids: the
   records of rolled-back transactions. The committed read is clean because of the transactions.
   The crash test reports the uncommitted duplicates for the same reason.
6. **`transaction.timeout.ms` must not exceed the broker's `transaction.max.timeout.ms`** (15
   minutes by default), and must be well above the checkpoint duration plus the longest restart, or
   Kafka expires an open transaction and the records are lost. The sinks use 300000 ms. The job
   checks the first condition at start-up, and since [ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)
   the second as well, for the checkpoint timeout.

## Found while building

### PyFlink can take a checkpoint that holds an event without its timer

After a kill, events were lost: never decided, never replayed. The cause is how PyFlink 2.2 applies
the timers a Python function registers. They reach the Java operator on a gRPC thread and are
applied through the task mailbox, and the checkpoint barrier flushes the open bundle and takes the
snapshot before that mail runs. A checkpoint could therefore hold an event in the account's
`pending` state without the timer that would process it. Four of five single-kill runs lost events
with the default bundles; none of ten did with one element per bundle. The fix, and its cost (about
three times lower throughput, inferred from one pair of whole-run times), are in [ADR 0010](design/0010-python-timers-and-checkpoints.md). A
second effect of one-element bundles: a timer registered from `on_timer` at or behind the watermark
fires only at the next watermark, so every timer is now registered when the event arrives, and the
Flink adapters refuse an `on_timer` that returns one. Re-run the crash test on any Flink or PyFlink
upgrade: the fix rests on runtime details that no contract documents.

### Watermarks are not checkpointed

A restored job starts from the minimum watermark, and a source subtask whose partitions were already
read to the end emits no watermark until it reads another record. Two consequences. First, lateness
cannot be decided by the watermark without making results depend on crashes, so it is decided by the
data ([ADR 0001](design/0001-arrival-time-watermarks.md)). Second, a replayed bounded scenario has
no next heartbeat to start the watermark again, so the harness sends each partition's final
heartbeat again after every restore, whatever caused it ([docs/testing.md](testing.md)).

### A checkpoint can outlive the transactions it commits

Flink's default checkpoint timeout is 10 minutes and the sinks' transactions last 5. A checkpoint
could complete after the broker had aborted its transactions, and the Kafka committer logs
`InvalidTxnStateException` and drops the records. A 100,000-account fill produced as one burst
committed 13,177 of the 100,000 decisions it wrote. The job now sets a checkpoint timeout of 120 s,
tolerates no failed checkpoint, and refuses to start unless the interval plus the timeout is at most
half the transaction timeout ([ADR 0011](design/0011-checkpoint-timeout-below-transaction-timeout.md)).
Why the burst stalled the way it did is an inference, and the re-run under the new settings did not
exercise the failover path (docs/benchmarks.md, protocol amendment).

### The Kafka connector drops tombstones before Python sees them

`set_value_only_deserializer` wraps the value schema in a deserializer whose default skips a null
result, so a record with a null value is dropped in Java. A probe job saw 12 records consumed (the
Kafka consumer metric) and 8 emitted: the nulls were lost, empty and non-UTF-8 values arrived and
went to `weir.dlq` as `malformed_json` and `not_utf8`. The job keeps running. PyFlink exposes no
way to choose a record-level deserializer, and the stack has no way to build a Java one. This is a
limitation of the stack and is documented as one (docs/testing.md); the decoder and the reference
still classify a null as `null_value`.

### PyFlink counters appear in REST only after their first update

`inc(0)` does not register a counter, so a counter that stays at zero is simply absent from the
Flink REST API, and the REST metric store refreshes lazily, so a counter read right after a run can
be missing. The `behind_watermark` counter is kept as an operational metric, but the tests read the
committed `weir.late` records and count those with reason `behind_watermark`, so that a missing
metric can never pass a test.

### `OutputTag` loses its type when it is pickled

`OutputTag.__getstate__` clears the Java type information on the instance it pickles. The function
and the stream side therefore use separate tag instances with the same ids (`weir.flink.job`).

### A Python `SystemExit` fails `flink run`

An exception raised from `main()` while the job graph is built makes `flink run` exit non-zero and
print a long stack trace with the message inside. That is how the start-up guards refuse a job; the
text is carried by `JobRefused` and the tests match a substring of it.

### Flink 2.x configuration names differ from 1.x

The keys the job uses are `execution.checkpointing.interval`, `.dir`, `.incremental`, `.timeout` and
`.tolerable-failed-checkpoints`; `state.backend.type` is unchanged. The 1.x names
(`state.checkpoints.dir`, `state.backend.incremental`) are not in the 2.x configuration reference.

### moto's SQS send time grows with the queue

About one second per ten-message publish at a depth of 25,000 messages; publishing the 27,449 alerts
of the default scenario took roughly half an hour. The alerts test therefore uses a five-account
scenario ([docs/testing.md](testing.md)), and no alert-volume figure is quoted.

### The TaskManager can exit when a job is cancelled

Cancelling a job can kill the TaskManager. Four times during the first benchmark measurements it
died while a job was being cancelled, and the same happened in the flaw tests: after the
three-kill run (`at_least_once_sink`) was cancelled, the TaskManager exited with code 1, and every
later job found no slots and committed nothing for 180 s, so five of six flaw tests failed. The
TaskManager log of that run:

```
ERROR org.apache.flink.runtime.taskmanager.Task - FATAL - exception in exception handler of task account -> (Map, _stream_key_by_map_operator, ..., sink-decisions: Writer -> sink-decisions: Committer) (2/2)
java.lang.IllegalStateException: Reference count must not be negative.
    at org.apache.beam.runners.fnexecution.control.DefaultJobBundleFactory$WrappedSdkHarnessClient.unref(DefaultJobBundleFactory.java:711)
    at org.apache.beam.runners.fnexecution.control.DefaultJobBundleFactory.close(DefaultJobBundleFactory.java:375)
    at org.apache.flink.streaming.api.runners.python.beam.PythonSharedResources.close(PythonSharedResources.java:67)
    at org.apache.flink.runtime.memory.SharedResources$LeasedResource.dispose(SharedResources.java:180)
    ...
    at org.apache.flink.streaming.api.runners.python.beam.BeamPythonFunctionRunner.close(BeamPythonFunctionRunner.java:329)
ERROR org.apache.flink.runtime.taskexecutor.TaskManagerRunner - Fatal error occurred while executing the TaskManager. Shutting it down...
INFO  org.apache.flink.runtime.taskexecutor.TaskManagerRunner - Terminating TaskManagerRunner with exit code 1.
```

So the shared Python resources of the operator are released twice while the task is being
cancelled, and Flink treats an exception in a task's exception handler as fatal for the whole
TaskManager. Why the count goes negative was not investigated.

It happened again in CI, during a failover cancel of a three-kill run: the TaskManager exited with
code 1, nothing restarted it (compose had no restart policy), and the job restarted every 2 s
without finding a slot. The TaskManager service now has `restart: on-failure` in `compose.yaml`, so
Docker starts it again after an exit with an error. Docker did not restart a TaskManager that
`docker compose kill` had killed (checked once, five seconds after the kill, on a container that
had the policy applied while running with `docker update`, not by recreating it), so the harness's own
kills stay under its control. The harness also makes sure
a TaskManager is registered before every scenario run and every benchmark run
(`weir.harness.crash.ensure_taskmanager`), starting the container again if it is not running.

### An all-at-once replay makes the Kafka source read the partitions unevenly, and the timers fire in bursts

A 48,000-record scenario produced at once was read very unevenly by the four source subtasks:
locally, with the TaskManager capped at 1 CPU, up to 50 percentage points of each partition read
apart (for example 100, 86, 100 and 67 % at one moment). The combined watermark follows the slowest
partition, so the account and reconciliation operators buffered the others' events, and every
watermark advance fired a large batch of event-time timers inside `processWatermark`, which a
checkpoint barrier cannot overtake. Checkpoints grew to 109 s locally and past the 120 s timeout on
the 4-vCPU CI runner; with tolerable failures at 0 the job failed over, and since watermarks are not
checkpointed the restore produced a larger burst still. Seeded replays are now paced at the
arrival pattern the job is built for ([ADR 0012](design/0012-paced-replays.md)).

### Watermark alignment does not bound the timer burst

Aligning the source splits (maximum drift 120 s, update interval 1 s) was measured and did not help
enough: the split watermarks were still 12,000 s of event time apart, the partitions read were
89, 26, 26 and 39 % complete at one moment, and checkpoints still grew to 50 s. A lost alignment
event after a killed TaskManager also forced extra failovers. The option is not used.

### A far-ahead heartbeat fires every pending timer ahead of the barrier behind it

The seeded scenarios end with a flush heartbeat more than a day ahead, so that every timer fires.
The account's cleanup timers, one per event at 24 hours and 1 ms, all waited for it: about 40,000
in a run. A watermark advance fires them inside one `processWatermark` call that a checkpoint
barrier cannot overtake, each a round trip to the Python worker with one-element bundles. That
count, and the waits it matches, make it the most likely reason the end-of-production checkpoint
took 113 and 115 s in two runs of the three-machine soak and expired in the third; no thread dump
was taken. The cleanup timers are now on an hourly grid
([ADR 0013](design/0013-cleanup-timers-on-an-hourly-grid.md)), about 2,760 left for the flush, and
on the same machines and seeds the checkpoint at the end of production now completes in 5.5 to
7.3 s instead of about two minutes. What a barrier waits behind is the number of timers a
watermark passes, not the number of records.

### A TaskManager that has run many jobs ran out of direct memory

In the re-measurement of the benchmarks, the seventh job in a row on one TaskManager (a
parallelism-4 run in a session cluster) never produced a decision: it restarted 140 times with
`OutOfMemoryError: Direct buffer memory` in the Kafka source, and 2 of 149 checkpoints completed.
The measurement was stopped and repeated with every run on a new TaskManager process. The cause was
not investigated; whether the checkpoint settings play a part was not tested, and the first
measurement ran nine jobs in a row on one TaskManager without it. The integration suite also runs
many jobs on one TaskManager. If a TaskManager misbehaves after a long session, restart it
(docs/operations.md).

### Other facts from the build

- Kafka 4 rejects a record whose timestamp is more than an hour ahead of the broker clock
  (`log.message.timestamp.after.max.ms`). The scenario's final flush heartbeat is far ahead of the
  data, so the generator raises, naming the setting, instead of producing records the broker would
  refuse.
- Maven Central publishes no `.sha512` for the Kafka connector jar, only `.sha1`, `.md5` and `.asc`.
  The SHA-512 in `docker/versions.env` was computed once from a download whose SHA-1 matched the
  published one, and the Dockerfile verifies it.
- On a Mac, host port 5000 belongs to AirPlay Receiver, so moto is published on 5050.
- PyFlink has no `linux/aarch64` wheel; on arm64 it is built from source in the image build.
- The vertex names that the REST API reports are chained (for example `account -> (Map, ...)`), so
  metrics and watermarks are looked up by name prefix.
