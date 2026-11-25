"""B3: checkpoint duration and size under steady load, with different numbers of accounts."""

import statistics
import time
from collections.abc import Callable, Iterable, Mapping, MutableMapping, Sequence
from typing import Any

from weir.bench.load import (
    DecisionConsumer,
    SteadyLoad,
    job_running,
    produce_fill,
    wait_until,
)
from weir.harness.flink_rest import FlinkRest

PARALLELISM = 2
POLL_S = 3.0
# The fill is produced at this multiple of the steady rate, below the job's capacity (B1 p=2).
FILL_RATE_FACTOR = 1.5
Progress = Callable[[str], None]


def merge_history(seen: MutableMapping[int, dict[str, Any]], history: Iterable[Any]) -> None:
    """Keep each checkpoint by id; Flink lists only the latest few, so callers poll and merge."""
    for entry in history:
        seen[int(entry["id"])] = dict(entry)


def completed_in_window(
    seen: Mapping[int, dict[str, Any]], start_ms: int, end_ms: int
) -> tuple[list[dict[str, Any]], int]:
    """The completed checkpoints triggered inside the window, and how many others failed in it."""
    done: list[dict[str, Any]] = []
    failed = 0
    for entry in seen.values():
        if not start_ms <= int(entry["trigger_timestamp"]) < end_ms:
            continue
        if entry["status"] == "COMPLETED":
            done.append(entry)
        elif entry["status"] == "FAILED":
            failed += 1
    return sorted(done, key=lambda e: int(e["id"])), failed


def _stats(values: Sequence[float]) -> dict[str, float]:
    return {"median": statistics.median(values), "max": max(values)}


def run_accounts(
    bootstrap: str,
    rest: FlinkRest,
    rate: float,
    accounts: int,
    *,
    steady_s: float,
    fill_timeout_s: float,
    fill_stall_s: float,
    seed: int,
    progress: Progress,
) -> dict[str, Any]:
    with job_running(bootstrap, rest, {}, PARALLELISM) as job_id:
        consumer = DecisionConsumer(bootstrap, "read_committed", record=False, target=accounts)
        load = SteadyLoad(bootstrap, rate, accounts, seed)
        consumer.start()
        load.start()  # heartbeats only, so that the watermark passes the filling events
        try:
            filling = time.monotonic()
            produce_fill(bootstrap, accounts, seed, rate * FILL_RATE_FACTOR)

            def stalled() -> None:
                consumer.check()
                idle = time.monotonic() - consumer.last_progress
                if idle > fill_stall_s:
                    raise RuntimeError(
                        f"no committed decision for {idle:.0f} s (limit {fill_stall_s:g} s) "
                        f"at {consumer.count} of {accounts}"
                    )

            consumer.last_progress = time.monotonic()
            wait_until(
                lambda: consumer.reached_at is not None,
                fill_timeout_s,
                f"{accounts} filling decisions committed (have {consumer.count})",
                check=stalled,
            )
            fill_seconds = time.monotonic() - filling
            progress(f"{accounts} accounts filled in {fill_seconds:.0f} s")

            seen: dict[int, dict[str, Any]] = {}
            began = load.begin_data()
            end = began + steady_s
            while time.time() < end:
                merge_history(seen, rest.checkpoints(job_id)["history"])
                consumer.check()
                time.sleep(POLL_S)
            load.stop_data()
            time.sleep(POLL_S)
            merge_history(seen, rest.checkpoints(job_id)["history"])
        finally:
            load.stop()
            consumer.stop()
    done, failed = completed_in_window(seen, int(began * 1000), int(end * 1000))
    if not done:
        raise RuntimeError(f"no checkpoint completed in {steady_s:g} s with {accounts} accounts")
    return {
        "accounts": accounts,
        "fill_seconds": fill_seconds,
        "checkpoints": len(done),
        "failed": failed,
        "duration_ms": _stats([float(c["end_to_end_duration"]) for c in done]),
        "state_size_bytes": _stats([float(c["state_size"]) for c in done]),
        "checkpointed_size_bytes": _stats([float(c["checkpointed_size"]) for c in done]),
    }


def run_checkpoints(
    bootstrap: str,
    rest: FlinkRest,
    rate: float,
    accounts_list: Sequence[int],
    *,
    steady_s: float = 180,
    fill_timeout_s: float = 7_200,
    fill_stall_s: float = 600,
    seed: int = 1,
    progress: Progress = lambda _line: None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Returns the config and the results of B3, keyed `accounts_<n>`."""
    config = {
        "rate_events_per_s": rate,
        "parallelism": PARALLELISM,
        "steady_s": steady_s,
        "fill_rate_events_per_s": rate * FILL_RATE_FACTOR,
        "seed": seed,
        "accounts": list(accounts_list),
        "checkpoint_interval_ms": 2000,
        "python_bundle_size": 1,
        "state_backend": "rocksdb, incremental",
    }
    results: dict[str, Any] = {}
    for accounts in accounts_list:
        one = run_accounts(
            bootstrap,
            rest,
            rate,
            accounts,
            steady_s=steady_s,
            fill_timeout_s=fill_timeout_s,
            fill_stall_s=fill_stall_s,
            seed=seed,
            progress=progress,
        )
        results[f"accounts_{accounts}"] = one
        progress(
            f"{accounts} accounts: {one['checkpoints']} checkpoints, median "
            f"{one['duration_ms']['median']:.0f} ms, max {one['duration_ms']['max']:.0f} ms"
        )
    return config, results
