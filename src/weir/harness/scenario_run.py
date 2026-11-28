import json
import os
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from weir.core.config import Config
from weir.core.model import ProducedRecord
from weir.gen.scenario import ScenarioSpec, generate
from weir.harness import crash, job_control
from weir.harness.compare import TOPIC_FIELDS, Report, diff
from weir.harness.crash import ensure_taskmanager
from weir.harness.flink_rest import FlinkRest
from weir.harness.kafka_io import produce, read_all
from weir.harness.topics import reset_topics
from weir.reference.runtime import Outputs, run

SETTLE_WINDOW_MS = 7_200_000
STABLE_FOR_S = 10
# Committed counts grow only when a checkpoint completes, and under backpressure an aligned
# checkpoint has taken 79 s (docs/design/0010), so a stall is declared well after that.
STALL_AFTER_S = 180
POLL_S = 2
# Seeded scenarios are replayed at the pace of live arrivals, in arrival order. All at once, the
# Kafka source reads the partitions so unevenly that timers fire in bursts a checkpoint barrier
# cannot overtake (docs/design/0012-paced-replays.md).
REPLAY_RATE = 30.0  # records per second


@dataclass
class RunResult:
    report: Report
    expected: Outputs
    actual: Outputs
    behind_watermark: int
    restored_checkpoints: int
    uncommitted_duplicates: int
    seconds: float
    killed_at: tuple[int, ...] = ()
    stalled: str = ""  # why the outputs stopped short of the expected counts, if they did


def _read(bootstrap: str, isolation: Literal["read_committed", "read_uncommitted"]) -> Outputs:
    topics = {name: f"weir.{name}" for name in TOPIC_FIELDS}
    read = {
        name: tuple(sorted(read_all(bootstrap, topic, isolation))) for name, topic in topics.items()
    }
    return Outputs(read["decisions"], read["recon"], read["late"], read["dlq"])


def _named(counts: tuple[int, ...]) -> dict[str, int]:
    return dict(zip(TOPIC_FIELDS, counts, strict=True))


def _counts(outputs: Outputs) -> tuple[int, ...]:
    return tuple(len(getattr(outputs, name)) for name in TOPIC_FIELDS)


def _wait_for_outputs(
    bootstrap: str,
    expected: tuple[int, ...],
    timeout_s: int,
    stall: Callable[[], str],
    resender: crash.RestoreResender | None = None,
    ready: Callable[[], bool] = lambda: True,
) -> str:
    """Wait until the committed outputs settle; return "" or, if they stopped short, why.

    Outputs settle when every topic has its expected count and nothing changed for
    STABLE_FOR_S, or when nothing changed for STALL_AFTER_S. A run that stops short is still
    compared: a job with a flaw may commit fewer records on a topic than the reference does.
    `resender` is polled every round, so a restore the job caused itself is followed by the final
    heartbeats like one the harness caused, but only once `ready()` says so (production is over).
    """
    deadline = time.monotonic() + timeout_s
    last = _counts(_read(bootstrap, "read_committed"))
    changed_at = stable_since = time.monotonic()
    while True:
        time.sleep(POLL_S)
        if resender is not None and ready():
            resender.poll()
        now = time.monotonic()
        counts = _counts(_read(bootstrap, "read_committed"))
        if counts != last:
            last, changed_at, stable_since = counts, now, now
        complete = all(c >= e for c, e in zip(counts, expected, strict=True))
        if complete and now - stable_since >= STABLE_FOR_S:
            return ""
        if now - changed_at >= STALL_AFTER_S and not complete:
            return (
                f"watermark at {stall()}: committed counts {_named(counts)} "
                f"have not grown for {STALL_AFTER_S} s, expected {_named(expected)}"
            )
        if now > deadline:
            raise TimeoutError(
                f"outputs not complete after {timeout_s} s: {_named(counts)} of {_named(expected)}"
            )


def uncommitted_duplicates(bootstrap: str) -> int:
    """Decisions that appear more than once in a read_uncommitted read of weir.decisions.

    They are the records of transactions that a restore aborted and the job then wrote again.
    """
    ids = [
        json.loads(r)["event_id"] for r in read_all(bootstrap, "weir.decisions", "read_uncommitted")
    ]
    return len(ids) - len(set(ids))


def _behind_watermark(late: tuple[bytes, ...]) -> int:
    """Committed `weir.late` records whose reason is behind_watermark (should be zero)."""
    return sum(1 for record in late if json.loads(record)["reason"] == "behind_watermark")


def reference_config(job_env: Mapping[str, str]) -> Config:
    """The reference's Config: the job's environment minus the flaw, with the harness settle window.

    A setting that changes results (the allowed lateness) must reach the reference as well as the
    job, or a run reports a difference that is not a defect. The flaw is the thing under test, so
    the reference never gets it. Settings that only shape the job (checkpoint interval,
    transaction timeout) do not change results and are ignored here.
    """
    env = {name: value for name, value in job_env.items() if name != "WEIR_FLAW"}
    env["WEIR_SETTLE_WINDOW_MS"] = str(SETTLE_WINDOW_MS)
    return Config.from_env(env)


def run_scenario(
    seed: int,
    env: Mapping[str, str] | None = None,
    kills: int = 0,
    timeout_s: int = 1200,
    spec: ScenarioSpec | None = None,
    produce_rate: float | None = REPLAY_RATE,
) -> RunResult:
    """Run one seeded scenario through the Flink job and compare it with the reference.

    `spec` replaces the default scenario of the seed (the quickstart demo runs a smaller one).
    `produce_rate` (records per second) paces the replay in arrival order, at the live-like
    REPLAY_RATE by default; None sends it all at once. Pacing cannot change the results: a
    record's timestamp is its arrival time. The replay runs while the kills happen, and
    `timeout_s` counts from its end: each wait gets `timeout_s`, and the kill phase also gets the
    time the paced replay takes.
    """
    started = time.monotonic()
    bootstrap = os.environ.get("WEIR_BOOTSTRAP", "127.0.0.1:19092")
    rest = FlinkRest(os.environ.get("WEIR_FLINK_REST", "http://127.0.0.1:8081"))

    job_control.cancel_all(rest)
    ensure_taskmanager(rest)
    reset_topics(bootstrap)
    job_env = {**(env or {}), "WEIR_SETTLE_WINDOW_MS": str(SETTLE_WINDOW_MS)}
    job_id = job_control.submit(job_env)
    try:
        return _run_submitted(
            job_id,
            rest,
            bootstrap,
            seed,
            kills,
            timeout_s,
            started,
            spec,
            reference_config(job_env),
            produce_rate=produce_rate,
        )
    finally:
        job_control.cancel_all(rest)


def _restored(rest: FlinkRest, job_id: str) -> int:
    return int(rest.checkpoints(job_id)["counts"]["restored"])


def _kill_phase(
    job_id: str,
    rest: FlinkRest,
    bootstrap: str,
    seed: int,
    kills: int,
    records: Sequence[ProducedRecord],
    total: int,
    timeout_s: float,
    resender: crash.RestoreResender,
    ready: Callable[[], bool] = lambda: True,
    check: Callable[[], None] = lambda: None,
) -> list[int]:
    """Kill the TaskManager at `kills` seeded points of `total` committed decisions.

    The final heartbeats that follow each restore are sent by `resender`, polled while this waits
    but only once `ready()` is true: sent while the scenario is still being produced, they would
    push a partition's watermark past records that have not arrived yet. `check` is called on every
    wait and raises if the producer has failed, so the failure surfaces at once and not at the
    deadline.
    """
    if kills == 0:
        return []
    # A run that kills needs final heartbeats, so refuse a scenario without them up front. A run
    # without kills only finds out at its first restore, when the resender's send raises.
    crash.repeat_final_heartbeats(records)

    def sleep(seconds: float) -> None:
        time.sleep(seconds)
        check()
        if ready():
            resender.poll()

    return crash.kill_at_points(
        crash.kill_points(seed, kills, total),
        lambda: len(read_all(bootstrap, "weir.decisions", "read_committed")),
        deadline_s=timeout_s,
        restored=lambda: _restored(rest, job_id),
        kill=crash.kill_taskmanager,
        start=crash.start_taskmanager,
        sleep=sleep,
    )


def _run_submitted(
    job_id: str,
    rest: FlinkRest,
    bootstrap: str,
    seed: int,
    kills: int,
    timeout_s: int,
    started: float,
    spec: ScenarioSpec | None = None,
    cfg: Config | None = None,
    produce_rate: float | None = None,
) -> RunResult:
    job_control.wait_running(job_id, rest=rest)

    cfg = cfg or Config(settle_window_ms=SETTLE_WINDOW_MS)
    records = generate(spec or ScenarioSpec(seed), cfg)
    expected = run(records, cfg)

    resender = crash.RestoreResender(
        lambda: _restored(rest, job_id),
        lambda: produce(crash.repeat_final_heartbeats(records), bootstrap),
    )
    # The replay runs while the kills happen, as production traffic would. `timeout_s` counts from
    # its end, so the kill phase, which starts with it, gets the time it takes on top.
    stop = threading.Event()
    failure: list[BaseException] = []

    def produce_all() -> None:
        try:
            produce(records, bootstrap, rate=produce_rate, stop=stop)
        except BaseException as error:  # re-raised by the caller after the join
            failure.append(error)

    worker = threading.Thread(target=produce_all, name="weir-produce", daemon=True)
    worker.start()
    kill_deadline_s = timeout_s + (len(records) / produce_rate if produce_rate else 0)

    def check_producer() -> None:
        if failure:
            raise failure[0]

    try:
        killed_at = _kill_phase(
            job_id,
            rest,
            bootstrap,
            seed,
            kills,
            records,
            len(expected.decisions),
            kill_deadline_s,
            resender,
            ready=lambda: not worker.is_alive(),
            check=check_producer,
        )
        worker.join()
        check_producer()
    except BaseException as error:
        # A run that fails must not leave a producer writing into the next run's topics, and a
        # producer that failed is the cause of whatever the kill phase reports after it.
        stop.set()
        worker.join()
        if failure and error is not failure[0]:
            raise error from failure[0]
        raise

    def stall() -> str:
        try:
            return str(rest.input_watermarks(job_id, "account"))
        except (LookupError, OSError) as error:
            return f"unavailable ({error})"

    stalled = _wait_for_outputs(
        bootstrap, _counts(expected), timeout_s, stall, resender, ready=lambda: True
    )

    committed = _read(bootstrap, "read_committed")
    behind = _behind_watermark(committed.late)
    restored = _restored(rest, job_id)
    return RunResult(
        report=diff(expected, committed),
        expected=expected,
        actual=committed,
        behind_watermark=behind,
        restored_checkpoints=restored,
        uncommitted_duplicates=uncommitted_duplicates(bootstrap),
        seconds=time.monotonic() - started,
        killed_at=tuple(killed_at),
        stalled=stalled,
    )
