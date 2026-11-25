import os
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Literal

from weir.core.config import Config
from weir.gen.scenario import ScenarioSpec, generate
from weir.harness import job_control
from weir.harness.compare import TOPIC_FIELDS, Report, diff
from weir.harness.flink_rest import FlinkRest
from weir.harness.kafka_io import produce, read_all
from weir.harness.topics import reset_topics
from weir.reference.runtime import Outputs, run

SETTLE_WINDOW_MS = 7_200_000
STABLE_FOR_S = 10
STALL_AFTER_S = 60
POLL_S = 2
METRICS_WAIT_S = 60
METRICS_REFRESH_S = 11
OPERATORS = ("account", "recon")


@dataclass
class RunResult:
    report: Report
    expected: Outputs
    actual: Outputs
    behind_watermark: int
    restored_checkpoints: int
    uncommitted_duplicates: int
    seconds: float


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
    bootstrap: str, expected: tuple[int, ...], timeout_s: int, stall: Callable[[], str]
) -> None:
    deadline = time.monotonic() + timeout_s
    last = _counts(_read(bootstrap, "read_committed"))
    changed_at = stable_since = time.monotonic()
    while True:
        time.sleep(POLL_S)
        now = time.monotonic()
        counts = _counts(_read(bootstrap, "read_committed"))
        if counts != last:
            last, changed_at, stable_since = counts, now, now
        complete = all(c >= e for c, e in zip(counts, expected, strict=True))
        if complete and now - stable_since >= STABLE_FOR_S:
            return
        if now - changed_at >= STALL_AFTER_S and not complete:
            raise RuntimeError(
                f"watermark stalled at {stall()}: committed counts {_named(counts)} "
                f"have not grown for {STALL_AFTER_S} s, expected {_named(expected)}"
            )
        if now > deadline:
            raise TimeoutError(
                f"outputs not complete after {timeout_s} s: {_named(counts)} of {_named(expected)}"
            )


def _behind_watermark(rest: FlinkRest, job_id: str) -> int:
    """Events the account and recon operators found behind the watermark (should be zero).

    The REST metric store refreshes lazily, at most every 10 s and on request, so right after a
    run it can still lack the Python metrics. `processed` must show up (it proves Python metrics
    are published at all, which is what makes a never-incremented `behind_watermark` mean zero),
    and the counters are read again after a refresh interval.
    """
    deadline = time.monotonic() + METRICS_WAIT_S
    while True:
        try:
            for vertex in OPERATORS:
                rest.vertex_metric(job_id, vertex, ".processed")
            break
        except LookupError:
            if time.monotonic() > deadline:
                raise
            time.sleep(3)
    time.sleep(METRICS_REFRESH_S)
    return sum(
        int(value)
        for vertex in OPERATORS
        for value in rest.vertex_metric(job_id, vertex, ".behind_watermark", absent="0")
    )


def _kill_task_manager(rest: FlinkRest, job_id: str) -> None:
    job_control.compose("kill", "taskmanager")
    job_control.compose("up", "-d", "taskmanager")
    time.sleep(5)
    job_control.wait_running(job_id, timeout_s=180, rest=rest)


def run_scenario(
    seed: int,
    env: Mapping[str, str] | None = None,
    kills: int = 0,
    timeout_s: int = 600,
) -> RunResult:
    """Run one seeded scenario through the Flink job and compare it with the reference."""
    started = time.monotonic()
    bootstrap = os.environ.get("WEIR_BOOTSTRAP", "localhost:19092")
    rest = FlinkRest(os.environ.get("WEIR_FLINK_REST", "http://localhost:8081"))

    job_control.cancel_all(rest)
    reset_topics(bootstrap)
    job_env = {**(env or {}), "WEIR_SETTLE_WINDOW_MS": str(SETTLE_WINDOW_MS)}
    job_id = job_control.submit(job_env)
    job_control.wait_running(job_id, rest=rest)

    cfg = Config(settle_window_ms=SETTLE_WINDOW_MS)
    records = generate(ScenarioSpec(seed), cfg)
    expected = run(records, cfg)
    produce(records, bootstrap)

    for _ in range(kills):
        time.sleep(5)
        _kill_task_manager(rest, job_id)

    def stall() -> str:
        try:
            return str(rest.input_watermarks(job_id, "account"))
        except (LookupError, OSError) as error:
            return f"unavailable ({error})"

    _wait_for_outputs(bootstrap, _counts(expected), timeout_s, stall)

    committed = _read(bootstrap, "read_committed")
    uncommitted = _read(bootstrap, "read_uncommitted")
    behind = _behind_watermark(rest, job_id)
    restored = int(rest.checkpoints(job_id)["counts"]["restored"])
    return RunResult(
        report=diff(expected, committed),
        expected=expected,
        actual=committed,
        behind_watermark=behind,
        restored_checkpoints=restored,
        uncommitted_duplicates=sum(_counts(uncommitted)) - sum(_counts(committed)),
        seconds=time.monotonic() - started,
    )
