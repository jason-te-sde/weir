"""Wall-clock load for the latency, checkpoint and recovery benchmarks.

An event's arrival time is the wall clock at the moment it is produced, and its event time is a
little before that, so no event is ever late. Every partition also gets a heartbeat at a regular
cadence, so every source subtask's watermark advances even when a partition has no data.
"""

import contextlib
import heapq
import json
import random
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping, MutableMapping
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Literal

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaError, Producer, TopicPartition

from weir.core.codec import canonical, wire
from weir.core.config import Config
from weir.core.model import Auth, Settle
from weir.gen.ingest import partition_for
from weir.harness import crash, job_control
from weir.harness.flink_rest import FlinkRest
from weir.harness.topics import reset_topics

EVENTS_TOPIC = "weir.events"
DECISIONS_TOPIC = "weir.decisions"
PARTITIONS = 4
HEARTBEAT_EVERY_S = 0.2
_MERCHANTS = 120
_MAX_LAG_MS = Config().allowed_lateness_ms - 500
_SETTLE_PROBABILITY = 0.8
_SETTLE_DELAY_MS = (1_000, 10_000)
_HEARTBEAT = canonical({"type": "heartbeat", "schema_version": Config().schema_version})


@dataclass(frozen=True)
class Made:
    partition: int
    event_id: str | None  # the id of an authorization, whose decision carries it; None for others
    value: bytes


class EventMaker:
    """Authorizations for random accounts, each followed by a settlement a few seconds later."""

    def __init__(self, accounts: int, seed: int) -> None:
        if accounts < 1:
            raise ValueError(f"accounts must be at least 1, got {accounts}")
        self._accounts = accounts
        self._rng = random.Random(seed)
        self._count = 0
        self._due: list[tuple[int, int, Auth]] = []

    def _id(self) -> int:
        self._count += 1
        return self._count

    def _event_time(self, now_ms: int) -> int:
        return now_ms - self._rng.randint(0, _MAX_LAG_MS)

    def next_event(self, now_ms: int) -> Made:
        """A due settlement if there is one, otherwise a new authorization."""
        if self._due and self._due[0][0] <= now_ms:
            _, _, auth = heapq.heappop(self._due)
            n = self._id()
            settle = Settle(
                f"evt-{n:09d}",
                auth.auth_id,
                auth.account_id,
                auth.amount_minor,
                auth.currency,
                self._event_time(now_ms),
                now_ms,
            )
            return Made(partition_for(auth.account_id, PARTITIONS), None, canonical(wire(settle)))
        n = self._id()
        rng = self._rng
        account = f"acct-{rng.randrange(self._accounts):06d}"
        amount = max(100, min(400_000, int(rng.lognormvariate(8.0, 0.8))))
        auth = Auth(
            f"evt-{n:09d}",
            f"pay-{n:09d}",
            account,
            f"m-{rng.randrange(_MERCHANTS):03d}",
            amount,
            Config().currency,
            self._event_time(now_ms),
            now_ms,
        )
        if rng.random() < _SETTLE_PROBABILITY:
            due = now_ms + rng.randint(*_SETTLE_DELAY_MS)
            heapq.heappush(self._due, (due, n, auth))
        return Made(partition_for(account, PARTITIONS), auth.event_id, canonical(wire(auth)))


class SteadyLoad:
    """Produces events at a fixed rate from a background thread, and heartbeats throughout.

    `arrivals` maps the event id of every authorization to the wall-clock second it was produced.
    Data starts with `begin_data()` and ends with `stop_data()`; heartbeats run from `start()`
    to `stop()`, so the watermarks keep moving while the pipeline drains.
    """

    def __init__(self, bootstrap: str, rate: float, accounts: int, seed: int) -> None:
        if rate <= 0:
            raise ValueError(f"rate must be positive, got {rate}")
        self.arrivals: dict[str, float] = {}
        self._rate = rate
        self._maker = EventMaker(accounts, seed)
        self._errors: list[str] = []
        self._producer = Producer(
            {"bootstrap.servers": bootstrap, "linger.ms": 0, "compression.type": "none"}
        )
        self._stop = threading.Event()
        self._data = threading.Event()
        self._data_started = 0.0
        self._thread = threading.Thread(target=self._run, name="steady-load", daemon=True)

    def _on_delivery(self, error: KafkaError | None, _message: object) -> None:
        if error is not None:
            self._errors.append(str(error))

    def _send(self, partition: int, value: bytes, timestamp_ms: int) -> None:
        while True:
            try:
                self._producer.produce(
                    EVENTS_TOPIC,
                    value=value,
                    partition=partition,
                    timestamp=timestamp_ms,
                    on_delivery=self._on_delivery,
                )
                return
            except BufferError:
                self._producer.poll(0.1)

    def _emit(self) -> None:
        now = time.time()
        made = self._maker.next_event(int(now * 1000))
        if made.event_id is not None:
            self.arrivals[made.event_id] = now
        self._send(made.partition, made.value, int(now * 1000))

    def _run(self) -> None:
        emitted = 0
        next_beat = time.monotonic()
        while not self._stop.is_set():
            now = time.monotonic()
            if self._data.is_set():
                target = int((now - self._data_started) * self._rate)
                # A stall of more than a second is not made up with a burst.
                emitted = max(emitted, target - int(self._rate))
                while emitted < target:
                    self._emit()
                    emitted += 1
            if now >= next_beat:
                stamp = int(time.time() * 1000)
                for partition in range(PARTITIONS):
                    self._send(partition, _HEARTBEAT, stamp)
                next_beat = now + HEARTBEAT_EVERY_S
            self._producer.poll(0)
            time.sleep(0.005)

    def start(self) -> None:
        self._thread.start()

    def begin_data(self) -> float:
        """Start the events; returns the wall-clock second the first one is due."""
        self._data_started = time.monotonic()
        self._data.set()
        return time.time()

    def stop_data(self) -> None:
        self._data.clear()

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)
        remaining = self._producer.flush(30)
        if remaining:
            raise TimeoutError(f"{remaining} records to {EVENTS_TOPIC} were not delivered in 30 s")
        if self._errors:
            raise RuntimeError(
                f"{len(self._errors)} records to {EVENTS_TOPIC} failed; first: {self._errors[0]}"
            )


def produce_fill(bootstrap: str, accounts: int, seed: int, rate: float) -> None:
    """One authorization for each of `accounts` accounts, at `rate` events per second.

    Each carries the wall clock at the moment it is produced, like every other load event; it puts
    state for the account into the job. It is paced below the job's capacity: a burst of 100,000
    accounts was observed to lose output before ADR 0011 (docs/benchmarks.md, which also says the
    explanation was inferred from timings).
    """
    if rate <= 0:
        raise ValueError(f"fill rate must be positive, got {rate}")
    errors: list[str] = []

    def on_delivery(error: KafkaError | None, _message: object) -> None:
        if error is not None:
            errors.append(str(error))

    producer = Producer({"bootstrap.servers": bootstrap, "linger.ms": 0})
    rng = random.Random(seed)
    started = time.monotonic()
    for i in range(accounts):
        delay = started + i / rate - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        now_ms = int(time.time() * 1000)
        n = i + 1
        account = f"acct-{i:06d}"
        auth = Auth(
            f"fill-{n:09d}",
            f"fill-pay-{n:09d}",
            account,
            f"m-{rng.randrange(_MERCHANTS):03d}",
            max(100, min(400_000, int(rng.lognormvariate(8.0, 0.8)))),
            Config().currency,
            now_ms - rng.randint(0, _MAX_LAG_MS),
            now_ms,
        )
        while True:
            try:
                producer.produce(
                    EVENTS_TOPIC,
                    value=canonical(wire(auth)),
                    partition=partition_for(account, PARTITIONS),
                    timestamp=now_ms,
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                producer.poll(0.2)
        producer.poll(0)
    remaining = producer.flush(120)
    if remaining or errors:
        raise RuntimeError(
            f"filling {accounts} accounts: {remaining} records undelivered, {len(errors)} failed"
            + (f"; first error: {errors[0]}" if errors else "")
        )


class DecisionConsumer:
    """Counts the decisions a consumer sees, and when it saw each.

    With `record` the (wall-clock second, event id) of every decision is kept in arrival order;
    this is the receive time that the latency and recovery benchmarks measure. Every decision
    counts, including ones read twice.
    """

    def __init__(
        self,
        bootstrap: str,
        isolation: Literal["read_committed", "read_uncommitted"],
        *,
        record: bool = True,
        target: int | None = None,
    ) -> None:
        self.receipts: list[tuple[float, str]] = []
        self.count = 0
        self.target = target
        self.reached_at: float | None = None  # time.monotonic() when `count` reached `target`
        self.last_progress = time.monotonic()
        self._record = record
        self._error: str | None = None
        self._stop = threading.Event()
        self._consumer = Consumer(
            {
                "bootstrap.servers": bootstrap,
                "group.id": f"weir-bench-{isolation}",
                "enable.auto.commit": False,
                "isolation.level": isolation,
                "auto.offset.reset": "earliest",
                "fetch.wait.max.ms": 20,
            }
        )
        metadata = self._consumer.list_topics(DECISIONS_TOPIC, timeout=15).topics[DECISIONS_TOPIC]
        self._consumer.assign(
            [
                TopicPartition(DECISIONS_TOPIC, p, OFFSET_BEGINNING)
                for p in sorted(metadata.partitions)
            ]
        )
        self._thread = threading.Thread(target=self._run, name=f"consume-{isolation}", daemon=True)

    def _run(self) -> None:
        while not self._stop.is_set():
            message = self._consumer.poll(0.1)
            if message is None:
                continue
            received = time.time()
            error = message.error()
            if error is not None:
                if error.code() != KafkaError._PARTITION_EOF:
                    self._error = f"reading {DECISIONS_TOPIC}: {error}"
                    return
                continue
            value = message.value()
            if value is None:
                continue
            if self._record:
                self.receipts.append((received, str(json.loads(value)["event_id"])))
            self.count += 1
            self.last_progress = time.monotonic()
            if self.target is not None and self.reached_at is None and self.count >= self.target:
                self.reached_at = time.monotonic()

    def start(self) -> None:
        self._thread.start()

    def check(self) -> None:
        if self._error is not None:
            raise RuntimeError(self._error)

    def stop(self) -> None:
        self._stop.set()
        self._thread.join(timeout=10)
        self._consumer.close()
        self.check()


def wait_until(
    done: Callable[[], bool],
    timeout_s: float,
    what: str,
    *,
    check: Callable[[], None] = lambda: None,
    poll_s: float = 1.0,
) -> None:
    """Poll `done` until it holds; raise TimeoutError naming `what` and the limit otherwise."""
    deadline = time.monotonic() + timeout_s
    while not done():
        check()
        if time.monotonic() > deadline:
            raise TimeoutError(f"{what} did not happen within {timeout_s:g} s")
        time.sleep(poll_s)


def ensure_taskmanager(
    rest: FlinkRest,
    *,
    timeout_s: float = 120,
    confirm_s: float = 15,
    start: Callable[[], None] = crash.start_taskmanager,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Return once a TaskManager is registered and has stayed registered for `confirm_s`.

    A TaskManager has been seen to exit on its own while a job was being cancelled (a fatal error
    in the exception handler of a task being cancelled), and it stays registered for about ten
    seconds while it shuts down. A benchmark that started without one would wait for slots that
    never come, so a missing one is started again and the check repeats until one stays.
    """
    deadline = time.monotonic() + timeout_s
    while True:
        if int(rest.overview()["taskmanagers"]) >= 1:
            sleep(confirm_s)
            if int(rest.overview()["taskmanagers"]) >= 1:
                return
        elif time.monotonic() > deadline:
            raise TimeoutError(f"no TaskManager registered {timeout_s:g} s after starting it")
        else:
            start()
            sleep(1)


def fresh_taskmanager(
    rest: FlinkRest,
    *,
    timeout_s: float = 120,
    kill: Callable[[], None] = crash.kill_taskmanager,
    start: Callable[[], None] = crash.start_taskmanager,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    """Replace the TaskManager by a new process, and wait until the new one is registered.

    A TaskManager that has run several jobs one after another ran out of direct buffer memory
    in a Kafka source at parallelism 4 (an OutOfMemoryError); every benchmark run therefore starts
    on a new TaskManager process, so that no run depends on what the earlier ones left behind.
    """
    known = rest.taskmanager_ids()
    if known:
        with contextlib.suppress(RuntimeError):  # it may have exited on its own; started below
            kill()
    deadline = time.monotonic() + timeout_s
    while True:
        if rest.taskmanager_ids() - known:
            break
        if time.monotonic() > deadline:
            raise TimeoutError(f"no new TaskManager registered {timeout_s:g} s after the kill")
        start()
        sleep(2)
    ensure_taskmanager(rest, start=start, sleep=sleep)


@contextmanager
def job_running(
    bootstrap: str, rest: FlinkRest, env: Mapping[str, str], parallelism: int
) -> Iterator[str]:
    """Empty topics and a freshly submitted job that is RUNNING; the job is cancelled on exit."""
    job_control.cancel_all(rest)
    fresh_taskmanager(rest)
    reset_topics(bootstrap)
    job_id = job_control.submit(env, parallelism)
    try:
        job_control.wait_running(job_id, rest=rest)
        yield job_id
    finally:
        job_control.cancel_all(rest)


def merge_history(seen: MutableMapping[int, dict[str, Any]], history: Iterable[Any]) -> None:
    """Keep each checkpoint by id; Flink lists only the latest few, so callers poll and merge."""
    for entry in history:
        seen[int(entry["id"])] = dict(entry)


def failed_checkpoints(seen: Mapping[int, dict[str, Any]]) -> list[dict[str, Any]]:
    """Every failed checkpoint seen, with the reason Flink gives for it."""
    return [
        {"id": cp, "reason": str(entry.get("failure_message") or "none given")}
        for cp, entry in sorted(seen.items())
        if entry["status"] == "FAILED"
    ]


class CheckpointWatcher:
    """Polls a job's checkpoint history so that no failed checkpoint is missed.

    Flink lists only the latest few checkpoints, so each poll is merged by id. `facts()` is what a
    result file records about the job: restarts, restores, and every failed checkpoint's reason.
    """

    def __init__(self, rest: FlinkRest, job_id: str, poll_s: float = 3.0) -> None:
        self.seen: dict[int, dict[str, Any]] = {}
        self._rest = rest
        self._job_id = job_id
        self._poll_s = poll_s
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, name="checkpoint-watch", daemon=True)

    def _poll(self) -> None:
        merge_history(self.seen, self._rest.checkpoints(self._job_id)["history"])

    def _run(self) -> None:
        while not self._stop.wait(self._poll_s):
            try:
                self._poll()
            except OSError:
                continue

    def start(self) -> None:
        self._thread.start()

    def facts(self) -> dict[str, Any]:
        """Stop watching and describe the job; call it while the job is still running."""
        self._stop.set()
        self._thread.join(timeout=10)
        self._poll()
        counts = self._rest.checkpoints(self._job_id)["counts"]
        restarts = self._rest.job_metric(self._job_id, "numRestarts")
        return {
            "restarts": None if restarts is None else int(float(restarts)),
            "restored_checkpoints": counts["restored"],
            "checkpoints_completed": counts["completed"],
            "checkpoints_failed": counts["failed"],
            "failed_checkpoints": failed_checkpoints(self.seen),
        }
