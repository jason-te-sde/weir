import subprocess
from collections.abc import Callable
from typing import Any

import pytest

from weir.core.codec import canonical
from weir.core.model import ProducedRecord
from weir.harness import crash
from weir.harness.crash import (
    ensure_taskmanager,
    kill_at_points,
    kill_points,
    repeat_final_heartbeats,
)


def test_kill_points_are_seeded() -> None:
    assert kill_points(3, 3, 22_648) == kill_points(3, 3, 22_648)
    assert kill_points(3, 3, 22_648) != kill_points(4, 3, 22_648)


def test_kill_points_increase_strictly_inside_the_open_bounds() -> None:
    for seed in range(50):
        points = kill_points(seed, 5, 100)
        assert len(points) == 5
        assert all(10 < p < 90 for p in points)
        assert points == sorted(set(points))


def test_kill_points_exclude_both_bounds() -> None:
    # (0.1 * 20, 0.9 * 20) = (2, 18) holds exactly 3..17.
    assert kill_points(7, 15, 20) == list(range(3, 18))


def test_no_kills_means_no_points() -> None:
    assert kill_points(1, 0, 100) == []


def test_more_kills_than_counts_in_the_range_is_refused() -> None:
    with pytest.raises(ValueError, match=r"16 kill points.*\(2, 18\).*15"):
        kill_points(1, 16, 20)


class Recorder:
    def __init__(self, counts: list[int], restore_after_polls: int = 1) -> None:
        self.counts = counts
        self.calls: list[str] = []
        self.restores = 0
        self.restore_after_polls = restore_after_polls
        self.polls_until_restore: int | None = None

    def committed(self) -> int:
        count = self.counts.pop(0) if len(self.counts) > 1 else self.counts[0]
        self.calls.append(f"count {count}")
        return count

    def kill(self) -> None:
        self.calls.append("kill")

    def start(self) -> None:
        self.calls.append("start")
        self.polls_until_restore = self.restore_after_polls

    def restored(self) -> int:
        """The job restores on the n-th poll after a start (n = restore_after_polls)."""
        if self.polls_until_restore is not None:
            self.polls_until_restore -= 1
            if self.polls_until_restore == 0:
                self.polls_until_restore = None
                self.restores += 1
        self.calls.append(f"restored {self.restores}")
        return self.restores

    def sleep(self, seconds: float) -> None:
        if seconds == crash.RESTART_AFTER_S:
            self.calls.append(f"sleep {seconds:g}")


def test_kills_each_time_the_committed_count_reaches_the_next_point() -> None:
    r = Recorder([0, 50, 120, 120, 249, 300])
    observed = kill_at_points(
        [100, 250],
        r.committed,
        deadline_s=60,
        kill=r.kill,
        start=r.start,
        sleep=r.sleep,
    )
    assert observed == [120, 300]
    assert r.calls == [
        "count 0",
        "count 50",
        "count 120",
        "kill",
        "sleep 3",
        "start",
        "count 120",
        "count 249",
        "count 300",
        "kill",
        "sleep 3",
        "start",
    ]


def test_a_count_that_never_reaches_the_point_times_out_naming_both() -> None:
    r = Recorder([10])
    with pytest.raises(TimeoutError, match=r"kill point 100.*committed count 10"):
        kill_at_points([100], r.committed, deadline_s=0, kill=r.kill, start=r.start, sleep=r.sleep)
    assert "kill" not in r.calls


def test_the_next_point_is_armed_only_after_the_job_restored() -> None:
    # Both points are passed by one commit; the second kill must still wait for the first
    # restore, or two kills could fold into one failover.
    r = Recorder([0, 300], restore_after_polls=2)
    observed = kill_at_points(
        [100, 250],
        r.committed,
        deadline_s=60,
        restored=r.restored,
        kill=r.kill,
        start=r.start,
        sleep=r.sleep,
    )
    assert observed == [300, 300]
    assert r.calls == [
        "count 0",
        "count 300",
        "restored 0",
        "kill",
        "sleep 3",
        "start",
        "restored 0",
        "restored 1",
        "count 300",
        "restored 1",
        "kill",
        "sleep 3",
        "start",
        "restored 1",
        "restored 2",
    ]


def test_a_job_that_never_restores_times_out() -> None:
    r = Recorder([300], restore_after_polls=10)
    with pytest.raises(TimeoutError, match=r"restore.*after the kill at committed count 300"):
        kill_at_points(
            [100],
            r.committed,
            deadline_s=0,
            restored=r.restored,
            kill=r.kill,
            start=r.start,
            sleep=r.sleep,
        )


def _record(partition: int, offset: int, arrival: int, value: bytes) -> ProducedRecord:
    return ProducedRecord(partition, offset, arrival, value)


BEAT = canonical({"type": "heartbeat", "schema_version": 1})


def test_final_heartbeats_are_the_last_record_of_every_partition() -> None:
    records = [
        _record(1, 0, 10, b"{}"),
        _record(0, 0, 5, b"{}"),
        _record(0, 1, 900, BEAT),
        _record(1, 1, 900, BEAT),
    ]
    assert repeat_final_heartbeats(records) == (records[2], records[3])


def test_a_partition_that_does_not_end_in_a_heartbeat_is_refused() -> None:
    records = [_record(0, 0, 900, BEAT), _record(1, 0, 5, b'{"type":"auth"}')]
    with pytest.raises(ValueError, match="partition 1 ends with offset 0, not a heartbeat"):
        repeat_final_heartbeats(records)


@pytest.mark.parametrize(
    "action, verb", [(crash.kill_taskmanager, "kill"), (crash.start_taskmanager, "start")]
)
def test_a_failed_docker_call_names_the_container_and_docker_error(
    monkeypatch: pytest.MonkeyPatch, action: Callable[[], None], verb: str
) -> None:
    message = "Error response from daemon: No such container: weir-taskmanager-1"

    def run(command: list[str], **_kwargs: object) -> None:
        raise subprocess.CalledProcessError(1, command, output="", stderr=message + "\n")

    monkeypatch.setattr(crash.subprocess, "run", run)
    with pytest.raises(RuntimeError, match=f"docker {verb} weir-taskmanager-1 failed.*{message}"):
        action()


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


class Restores:
    """A job whose count of restores from a checkpoint is scripted, one value per poll."""

    def __init__(self, counts: list[Any]) -> None:
        self.counts = counts

    def __call__(self) -> int:
        count = self.counts.pop(0) if len(self.counts) > 1 else self.counts[0]
        if isinstance(count, Exception):
            raise count
        return count


def test_a_restore_the_harness_did_not_cause_triggers_exactly_one_resend() -> None:
    sent: list[str] = []
    resender = crash.RestoreResender(Restores([0, 0, 1, 1, 1]), lambda: sent.append("beats"))
    assert [resender.poll() for _ in range(5)] == [False, False, True, False, False]
    assert sent == ["beats"]


def test_no_restore_means_no_resend() -> None:
    sent: list[str] = []
    resender = crash.RestoreResender(Restores([0]), lambda: sent.append("beats"))
    assert not any(resender.poll() for _ in range(10))
    assert sent == []


def test_every_further_restore_triggers_one_more_resend() -> None:
    sent: list[str] = []
    resender = crash.RestoreResender(Restores([0, 1, 1, 2]), lambda: sent.append("beats"))
    for _ in range(4):
        resender.poll()
    assert sent == ["beats", "beats"]


def test_a_reply_that_fails_is_skipped_and_the_restore_is_still_caught() -> None:
    sent: list[str] = []
    counts: list[int | OSError] = [0, OSError("connection refused"), 1]
    resender = crash.RestoreResender(Restores(counts), lambda: sent.append("beats"))
    assert [resender.poll() for _ in range(3)] == [False, False, True]
    assert sent == ["beats"]


@pytest.mark.parametrize(
    "bad", [ValueError("not json"), TypeError("restored is null"), LookupError("no counts")]
)
def test_an_odd_rest_reply_is_skipped_like_a_failed_one(bad: Exception) -> None:
    sent: list[str] = []
    resender = crash.RestoreResender(Restores([bad, 1]), lambda: sent.append("beats"))
    assert [resender.poll(), resender.poll()] == [False, True]
    assert sent == ["beats"]


def test_a_send_that_fails_is_retried_on_the_next_poll() -> None:
    attempts: list[str] = []

    def send() -> None:
        attempts.append("try")
        if len(attempts) == 1:
            raise TimeoutError("not delivered")

    resender = crash.RestoreResender(Restores([1]), send)
    with pytest.raises(TimeoutError):
        resender.poll()
    assert resender.poll() is True
    assert resender.poll() is False
    assert attempts == ["try", "try"]
