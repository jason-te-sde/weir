"""B1: how fast the job drains a preloaded topic, at several parallelisms."""

import json
import math
import os
import statistics
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from weir.bench.load import CheckpointWatcher, DecisionConsumer, ensure_taskmanager, wait_until
from weir.core.config import Config
from weir.core.model import ProducedRecord
from weir.gen.scenario import ScenarioSpec, generate
from weir.harness import job_control
from weir.harness.flink_rest import FlinkRest
from weir.harness.kafka_io import produce
from weir.harness.topics import reset_topics

SETTLE_WINDOW_MS = 7_200_000
ACCOUNTS = 20_000
# The event time of the preload is 6 h per million events, which fixes the event density.
DURATION_MS_PER_1000_EVENTS = 21_600
# Without anomalies an authorization comes with about 0.85 settlements; the generator is asked
# for 5% more events than needed and the surplus is dropped from the end.
_EVENTS_PER_AUTH = 1.85
_SURPLUS = 1.05
_SETTLE_WAIT_S = 6
_BEAT = b'"type":"heartbeat"'
_AUTH = b'"type":"auth"'

Progress = Callable[[str], None]


def build_preload(
    events: int, accounts: int = ACCOUNTS, seed: int = 1
) -> tuple[list[ProducedRecord], int]:
    """Exactly `events` events with no anomalies but normal disorder, plus the heartbeats.

    Returns the records and the number of decisions the job should commit for them.
    """
    if events < 1:
        raise ValueError(f"events must be at least 1, got {events}")
    mean_auths = events * _SURPLUS / (accounts * _EVENTS_PER_AUTH)
    low = max(1, int(mean_auths / 2))
    spec = ScenarioSpec(
        seed,
        accounts=accounts,
        duration_ms=max(600_000, events * DURATION_MS_PER_1000_EVENTS // 1000),
        anomalies=False,
        auths_per_account=(low, max(low, math.ceil(2 * mean_auths - low))),
    )
    cfg = Config(settle_window_ms=SETTLE_WINDOW_MS)
    records = generate(spec, cfg)
    data = [i for i, r in enumerate(records) if _BEAT not in (r.value or b"")]
    if len(data) < events:
        raise ValueError(
            f"the generator made {len(data)} events for {accounts} accounts, "
            f"fewer than the {events} asked for"
        )
    data.sort(key=lambda i: (records[i].arrival_time, i))
    keep = set(data[:events])
    kept = [r for i, r in enumerate(records) if i in keep or _BEAT in (r.value or b"")]
    decisions = sum(1 for i in keep if _AUTH in (records[i].value or b""))
    return kept, decisions


def run_once(
    bootstrap: str,
    rest: FlinkRest,
    records: Sequence[ProducedRecord],
    events: int,
    decisions: int,
    parallelism: int,
    *,
    timeout_s: float,
    stall_s: float,
) -> dict[str, Any]:
    """One drain: reset the topics, preload, submit, and time RUNNING to all decisions committed."""
    ensure_taskmanager(rest)
    job_control.cancel_all(rest)
    reset_topics(bootstrap)
    produce(records, bootstrap)
    consumer = DecisionConsumer(bootstrap, "read_committed", record=False, target=decisions)
    consumer.start()
    try:
        job_id = job_control.submit({"WEIR_SETTLE_WINDOW_MS": str(SETTLE_WINDOW_MS)}, parallelism)
        job_control.wait_running(job_id, rest=rest)
        watcher = CheckpointWatcher(rest, job_id)
        watcher.start()
        started = time.monotonic()
        consumer.last_progress = started

        def stalled() -> None:
            consumer.check()
            idle = time.monotonic() - consumer.last_progress
            if idle > stall_s:
                raise RuntimeError(
                    f"no committed decision for {idle:.0f} s (limit {stall_s:g} s) "
                    f"at {consumer.count} of {decisions}"
                )

        wait_until(
            lambda: consumer.reached_at is not None,
            timeout_s,
            f"{decisions} committed decisions (have {consumer.count})",
            check=stalled,
        )
        assert consumer.reached_at is not None
        seconds = consumer.reached_at - started
        time.sleep(_SETTLE_WAIT_S)
        if consumer.count != decisions:
            raise RuntimeError(
                f"committed {consumer.count} decisions, expected exactly {decisions}"
            )
        job = watcher.facts()
    finally:
        job_control.cancel_all(rest)
        consumer.stop()
    return {
        "seconds": seconds,
        "events_per_s": events / seconds,
        "decisions_per_s": decisions / seconds,
        "job": job,
    }


def run_throughput(
    bootstrap: str,
    rest: FlinkRest,
    events: int,
    parallelisms: Sequence[int],
    runs: int,
    *,
    seed: int = 1,
    accounts: int = ACCOUNTS,
    timeout_s: float = 7_200,
    stall_s: float = 600,
    progress: Progress = lambda _line: None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Returns the config and the results of B1, keyed `p<parallelism>`."""
    records, decisions = build_preload(events, accounts, seed)
    config = {
        "events": events,
        "expected_decisions": decisions,
        "accounts": accounts,
        "seed": seed,
        "runs": runs,
        "parallelisms": list(parallelisms),
        "checkpoint_interval_ms": 2000,
        "python_bundle_size": 1,
        "settle_window_ms": SETTLE_WINDOW_MS,
    }
    results: dict[str, Any] = {}
    for parallelism in parallelisms:
        measured: list[dict[str, Any]] = []
        for run in range(1, runs + 1):
            one = run_once(
                bootstrap,
                rest,
                records,
                events,
                decisions,
                parallelism,
                timeout_s=timeout_s,
                stall_s=stall_s,
            )
            measured.append(one)
            progress(
                f"p={parallelism} run {run}/{runs}: {one['seconds']:.1f} s, "
                f"{one['events_per_s']:.1f} events/s"
            )
        rates = [m["events_per_s"] for m in measured]
        results[f"p{parallelism}"] = {
            "runs": measured,
            "median_events_per_s": statistics.median(rates),
            "min_events_per_s": min(rates),
            "max_events_per_s": max(rates),
        }
    return config, results


def rate_from_throughput(path: Path, parallelism: int, fraction: float) -> float:
    """`fraction` of the median events/s that a throughput result file has for the parallelism."""
    results = json.loads(path.read_text(encoding="utf-8"))["results"]
    entry = results.get(f"p{parallelism}")
    if entry is None:
        raise ValueError(
            f"{path.name} has no result for parallelism {parallelism}; it has "
            f"{', '.join(sorted(results))}"
        )
    return float(entry["median_events_per_s"]) * fraction


def default_bootstrap() -> str:
    return os.environ.get("WEIR_BOOTSTRAP", "localhost:19092")
