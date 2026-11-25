import json
from pathlib import Path

import pytest

from weir.bench.checkpoints import completed_in_window, merge_history
from weir.bench.latency import latencies_ms
from weir.bench.load import EventMaker, ensure_taskmanager
from weir.bench.recovery import recovery_times
from weir.bench.throughput import rate_from_throughput
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Settle
from weir.gen.ingest import partition_for


def test_event_maker_makes_valid_never_late_events() -> None:
    maker = EventMaker(accounts=50, seed=1)
    cfg = Config()
    auths: dict[str, Auth] = {}
    ids: set[str] = set()
    now = 1_800_000_000_000
    for _ in range(2_000):
        now += 5
        made = maker.next_event(now)
        item = decode(made.value, now, cfg)
        assert isinstance(item, (Auth, Settle)), item
        assert item.event_id not in ids
        ids.add(item.event_id)
        assert 0 <= now - item.event_time <= cfg.allowed_lateness_ms
        assert made.partition == partition_for(item.account_id, 4)
        if isinstance(item, Auth):
            assert made.event_id == item.event_id
            auths[item.auth_id] = item
        else:
            assert made.event_id is None
            assert item.auth_id in auths, "a settlement comes after its authorization"
            assert item.account_id == auths[item.auth_id].account_id
    assert any(
        isinstance(decode(maker.next_event(now + 60_000).value, now, cfg), Settle)
        for _ in range(50)
    )


def test_event_maker_is_seeded() -> None:
    a = EventMaker(accounts=10, seed=3)
    b = EventMaker(accounts=10, seed=3)
    assert [a.next_event(1_000 + i).value for i in range(100)] == [
        b.next_event(1_000 + i).value for i in range(100)
    ]


def test_event_maker_rejects_no_accounts() -> None:
    with pytest.raises(ValueError, match="accounts must be at least 1, got 0"):
        EventMaker(accounts=0, seed=1)


def test_latencies_count_only_arrivals_in_the_window() -> None:
    arrivals = {"a": 10.0, "b": 11.0, "c": 12.0, "d": 20.0}
    receipts = [(10.5, "a"), (11.25, "b"), (11.5, "b"), (12.75, "c"), (21.0, "d")]
    values, missing = latencies_ms(arrivals, receipts, window=(10.5, 15.0))
    # "a" arrived before the window, "d" after it; the first receipt of "b" counts.
    assert values == [pytest.approx(250.0), pytest.approx(750.0)]
    assert missing == 0


def test_latencies_report_events_never_received() -> None:
    values, missing = latencies_ms({"a": 1.0, "b": 2.0}, [(1.5, "a")], window=(0.0, 10.0))
    assert values == [pytest.approx(500.0)]
    assert missing == 1


def test_recovery_has_two_clocks_per_kill() -> None:
    arrivals = {"old": 99.0, "fresh": 105.0}
    receipts = [(99.5, "old"), (100.0, "old"), (108.0, "old"), (112.0, "fresh")]
    result = recovery_times([100.0], receipts, arrivals)
    # The first decision received after the kill belongs to an input that arrived before it.
    assert result == [{"first_committed_s": 8.0, "first_fresh_s": 12.0}]


def test_recovery_refuses_a_kill_that_nothing_followed() -> None:
    with pytest.raises(ValueError, match="no committed decision after the kill at 100.0"):
        recovery_times([100.0], [(99.0, "x")], {"x": 98.0})


def test_rate_is_a_fraction_of_the_median_for_the_parallelism(tmp_path: Path) -> None:
    path = tmp_path / "throughput.json"
    path.write_text(
        json.dumps(
            {
                "results": {
                    "p1": {"median_events_per_s": 100.0},
                    "p2": {"median_events_per_s": 240.0},
                }
            }
        ),
        encoding="utf-8",
    )
    assert rate_from_throughput(path, parallelism=2, fraction=0.5) == 120.0
    with pytest.raises(ValueError, match=r"parallelism 4.*p1, p2"):
        rate_from_throughput(path, parallelism=4, fraction=0.5)


def _entry(cp: int, status: str, trigger: int, duration: int, size: int = 10) -> dict[str, object]:
    return {
        "id": cp,
        "status": status,
        "trigger_timestamp": trigger,
        "end_to_end_duration": duration,
        "state_size": size,
        "checkpointed_size": size // 2,
    }


def test_history_is_merged_by_id_and_the_later_view_wins() -> None:
    seen: dict[int, dict[str, object]] = {}
    merge_history(seen, [_entry(1, "IN_PROGRESS", 1000, 0), _entry(2, "COMPLETED", 3000, 50)])
    merge_history(seen, [_entry(1, "COMPLETED", 1000, 40), _entry(3, "FAILED", 5000, 10)])
    assert sorted(seen) == [1, 2, 3]
    assert seen[1]["status"] == "COMPLETED"


def test_completed_in_window_filters_on_trigger_time_and_status() -> None:
    seen: dict[int, dict[str, object]] = {}
    merge_history(
        seen,
        [
            _entry(1, "COMPLETED", 1000, 40),
            _entry(2, "COMPLETED", 3000, 50),
            _entry(3, "FAILED", 4000, 10),
            _entry(4, "COMPLETED", 9000, 70),
        ],
    )
    done, failed = completed_in_window(seen, 2000, 8000)
    assert [c["id"] for c in done] == [2]
    assert failed == 1


class _Rest:
    """Reports the TaskManager counts in order, then the last one for ever."""

    def __init__(self, registered: list[int]) -> None:
        self._registered = registered

    def overview(self) -> dict[str, int]:
        count = self._registered.pop(0) if len(self._registered) > 1 else self._registered[0]
        return {"taskmanagers": count}


def _ensure(counts: list[int], **kwargs: float) -> list[float]:
    started: list[float] = []
    slept: list[float] = []
    ensure_taskmanager(
        _Rest(counts),  # type: ignore[arg-type]
        start=lambda: started.append(1),
        sleep=slept.append,
        **kwargs,
    )
    return [len(started), *slept]


def test_a_registered_taskmanager_is_left_alone_after_the_confirmation_pause() -> None:
    assert _ensure([1, 1]) == [0, 15]


def test_a_missing_taskmanager_is_started_and_awaited() -> None:
    assert _ensure([0, 0, 1, 1]) == [2, 1, 1, 15]


def test_a_taskmanager_that_vanishes_during_the_pause_is_started_again() -> None:
    # Registered, gone after the pause (it was shutting down), started again, registered for good.
    assert _ensure([1, 0, 0, 1, 1]) == [1, 15, 1, 15]


def test_a_taskmanager_that_never_registers_is_reported() -> None:
    with pytest.raises(TimeoutError, match="no TaskManager registered 0 s after starting it"):
        _ensure([0], timeout_s=0)


def test_failed_checkpoints_carry_their_reasons() -> None:
    from weir.bench.load import failed_checkpoints

    seen: dict[int, dict[str, object]] = {
        1: {"id": 1, "status": "COMPLETED"},
        2: {"id": 2, "status": "FAILED", "failure_message": "Checkpoint expired"},
        3: {"id": 3, "status": "FAILED"},
    }
    assert failed_checkpoints(seen) == [
        {"id": 2, "reason": "Checkpoint expired"},
        {"id": 3, "reason": "none given"},
    ]


class _Cluster:
    """A Flink REST stand-in whose TaskManager ids and counts follow a script."""

    def __init__(self, ids: list[set[str]]) -> None:
        self._ids = ids

    def _now(self) -> set[str]:
        return self._ids.pop(0) if len(self._ids) > 1 else self._ids[0]

    def taskmanager_ids(self) -> set[str]:
        return self._now()

    def overview(self) -> dict[str, int]:
        return {"taskmanagers": len(self._ids[0])}


def test_a_fresh_taskmanager_is_killed_then_awaited() -> None:
    from weir.bench.load import fresh_taskmanager

    events: list[str] = []
    cluster = _Cluster([{"old"}, {"old"}, {"old", "new"}])
    fresh_taskmanager(
        cluster,  # type: ignore[arg-type]
        kill=lambda: events.append("kill"),
        start=lambda: events.append("start"),
        sleep=lambda _s: None,
    )
    assert events[0] == "kill" and "start" in events


def test_a_taskmanager_that_already_exited_is_not_an_error_to_replace() -> None:
    from weir.bench.load import fresh_taskmanager

    def refuse() -> None:
        raise RuntimeError("docker kill failed")

    cluster = _Cluster([{"old"}, {"old", "new"}])
    fresh_taskmanager(
        cluster,  # type: ignore[arg-type]
        kill=refuse,
        start=lambda: None,
        sleep=lambda _s: None,
    )
