"""B4: how long the output is gone after the TaskManager is killed during steady load."""

import statistics
import time
from collections.abc import Callable, Mapping, Sequence
from typing import Any

from weir.bench.load import CheckpointWatcher, DecisionConsumer, SteadyLoad, job_running, wait_until
from weir.harness import crash
from weir.harness.flink_rest import FlinkRest

PARALLELISM = 2
ACCOUNTS = 20_000
Progress = Callable[[str], None]


def recovery_times(
    kills: Sequence[float],
    receipts: Sequence[tuple[float, str]],
    arrivals: Mapping[str, float],
) -> list[dict[str, float]]:
    """Two clocks per kill, in seconds from the kill.

    `first_committed_s` runs to the first committed decision received after the kill, whatever
    its input; the first ones can be decisions whose transaction the restore committed.
    `first_fresh_s` runs to the first committed decision whose input arrived after the kill.
    """
    out: list[dict[str, float]] = []
    for kill in kills:
        after = [(t, e) for t, e in receipts if t > kill]
        if not after:
            raise ValueError(f"no committed decision after the kill at {kill}")
        fresh = [t for t, e in after if arrivals.get(e, -1.0) >= kill]
        if not fresh:
            raise ValueError(f"no decision for an input that arrived after the kill at {kill}")
        out.append({"first_committed_s": after[0][0] - kill, "first_fresh_s": min(fresh) - kill})
    return out


def _stats(values: Sequence[float]) -> dict[str, float]:
    return {"median": statistics.median(values), "max": max(values)}


def run_recovery(
    bootstrap: str,
    rest: FlinkRest,
    rate: float,
    kills: int,
    *,
    accounts: int = ACCOUNTS,
    warmup_s: float = 60,
    settle_s: float = 30,
    recover_timeout_s: float = 600,
    seed: int = 1,
    progress: Progress = lambda _line: None,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Returns the config and the results of B4."""
    config = {
        "rate_events_per_s": rate,
        "parallelism": PARALLELISM,
        "accounts": accounts,
        "kills": kills,
        "warmup_s": warmup_s,
        "settle_s": settle_s,
        "restart_after_s": crash.RESTART_AFTER_S,
        "checkpoint_interval_ms": 2000,
        "python_bundle_size": 1,
    }
    kill_times: list[float] = []
    with job_running(bootstrap, rest, {}, PARALLELISM) as job_id:
        consumer = DecisionConsumer(bootstrap, "read_committed")
        load = SteadyLoad(bootstrap, rate, accounts, seed)
        watcher = CheckpointWatcher(rest, job_id)
        watcher.start()
        consumer.start()
        load.start()
        try:
            load.begin_data()
            wait_until(
                lambda: consumer.count > 0, warmup_s + recover_timeout_s, "the first decision"
            )
            time.sleep(warmup_s)
            for n in range(1, kills + 1):
                restored = int(rest.checkpoints(job_id)["counts"]["restored"])
                scanned = len(consumer.receipts)
                killed = time.time()
                crash.kill_taskmanager()
                time.sleep(crash.RESTART_AFTER_S)
                crash.start_taskmanager()
                kill_times.append(killed)

                def recovered(
                    killed: float = killed, restored: int = restored, scanned: int = scanned
                ) -> bool:
                    now_restored = int(rest.checkpoints(job_id)["counts"]["restored"])
                    return now_restored > restored and any(
                        load.arrivals.get(e, -1.0) >= killed
                        for _, e in list(consumer.receipts)[scanned:]
                    )

                wait_until(
                    recovered,
                    recover_timeout_s,
                    f"recovery after kill {n}",
                    check=consumer.check,
                )
                progress(f"kill {n}/{kills} recovered")
                time.sleep(settle_s)
            job = watcher.facts()
        finally:
            load.stop()
            consumer.stop()
    each = recovery_times(kill_times, consumer.receipts, load.arrivals)
    results = {
        "kills": each,
        "first_committed_s": _stats([k["first_committed_s"] for k in each]),
        "first_fresh_s": _stats([k["first_fresh_s"] for k in each]),
        "restored_checkpoints": job["restored_checkpoints"],
        "job": job,
    }
    return config, results
