"""B2: end-to-end latency as a host consumer sees it, committed and uncommitted."""

import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any

from weir.bench.load import DecisionConsumer, SteadyLoad, job_running
from weir.bench.stats import summary
from weir.harness.flink_rest import FlinkRest

PARALLELISM = 2
ACCOUNTS = 20_000
Progress = Callable[[str], None]


def latencies_ms(
    arrivals: Mapping[str, float],
    receipts: Iterable[tuple[float, str]],
    window: tuple[float, float],
) -> tuple[list[float], int]:
    """Receive time minus arrival time, in ms, for each authorization that arrived in the window.

    The first receipt of a decision counts. Also returns how many of those authorizations were
    never received.
    """
    first: dict[str, float] = {}
    for received, event_id in receipts:
        first.setdefault(event_id, received)
    values: list[float] = []
    missing = 0
    for event_id, arrival in arrivals.items():
        if not window[0] <= arrival < window[1]:
            continue
        if event_id in first:
            values.append((first[event_id] - arrival) * 1000)
        else:
            missing += 1
    return values, missing


def _seen(consumer: DecisionConsumer) -> set[str]:
    return {event_id for _, event_id in list(consumer.receipts)}


def run_interval(
    bootstrap: str,
    rest: FlinkRest,
    rate: float,
    checkpoint_ms: int,
    *,
    accounts: int,
    warmup_s: float,
    measure_s: float,
    drain_s: float,
    seed: int,
) -> dict[str, Any]:
    env = {"WEIR_CHECKPOINT_MS": str(checkpoint_ms)}
    with job_running(bootstrap, rest, env, PARALLELISM) as job_id:
        committed = DecisionConsumer(bootstrap, "read_committed")
        uncommitted = DecisionConsumer(bootstrap, "read_uncommitted")
        load = SteadyLoad(bootstrap, rate, accounts, seed)
        consumers = (committed, uncommitted)
        for consumer in consumers:
            consumer.start()
        load.start()
        try:
            began = load.begin_data()
            window = (began + warmup_s, began + warmup_s + measure_s)
            while time.time() < window[1]:
                for consumer in consumers:
                    consumer.check()
                time.sleep(1)
            load.stop_data()
            measured = {e for e, a in list(load.arrivals.items()) if window[0] <= a < window[1]}
            deadline = time.monotonic() + drain_s
            while time.monotonic() < deadline:
                if all(measured <= _seen(c) for c in consumers):
                    break
                time.sleep(1)
            counts = rest.checkpoints(job_id)["counts"]
        finally:
            load.stop()
            for consumer in consumers:
                consumer.stop()
    result: dict[str, Any] = {
        "checkpoint_interval_ms": checkpoint_ms,
        "authorizations_measured": len(measured),
        "checkpoints_completed": counts["completed"],
        "checkpoints_failed": counts["failed"],
    }
    for name, consumer in (("committed", committed), ("uncommitted", uncommitted)):
        values, missing = latencies_ms(load.arrivals, consumer.receipts, window)
        result[name] = {**summary(values), "missing": missing}
    return result


def run_latency(
    bootstrap: str,
    rest: FlinkRest,
    rate: float,
    checkpoint_intervals: Sequence[int],
    *,
    accounts: int = ACCOUNTS,
    warmup_s: float = 60,
    measure_s: float = 300,
    drain_s: float = 120,
    seed: int = 1,
    progress: Progress = lambda _line: None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Returns the config and the results of B2, keyed `checkpoint_<ms>ms`."""
    config = {
        "rate_events_per_s": rate,
        "parallelism": PARALLELISM,
        "accounts": accounts,
        "seed": seed,
        "warmup_s": warmup_s,
        "measure_s": measure_s,
        "drain_s": drain_s,
        "checkpoint_intervals_ms": list(checkpoint_intervals),
        "python_bundle_size": 1,
        "allowed_lateness_ms": 2000,
    }
    results: dict[str, Any] = {}
    for checkpoint_ms in checkpoint_intervals:
        one = run_interval(
            bootstrap,
            rest,
            rate,
            checkpoint_ms,
            accounts=accounts,
            warmup_s=warmup_s,
            measure_s=measure_s,
            drain_s=drain_s,
            seed=seed,
        )
        results[f"checkpoint_{checkpoint_ms}ms"] = one
        progress(
            f"checkpoint {checkpoint_ms} ms: committed p50 {one['committed']['p50']:.0f} ms "
            f"p99 {one['committed']['p99']:.0f} ms; uncommitted p50 "
            f"{one['uncommitted']['p50']:.0f} ms p99 {one['uncommitted']['p99']:.0f} ms"
        )
    return config, results
