from typing import Literal

import pytest

from weir.harness import scenario_run
from weir.reference.runtime import Outputs


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.now += seconds


def fake_reads(monkeypatch: pytest.MonkeyPatch, counts: list[tuple[int, int, int, int]]) -> Clock:
    """Committed counts per read; the last entry repeats."""
    clock = Clock()
    monkeypatch.setattr(scenario_run, "time", clock)

    def read(_bootstrap: str, _isolation: Literal["read_committed", "read_uncommitted"]) -> Outputs:
        c = counts.pop(0) if len(counts) > 1 else counts[0]
        return Outputs(*(tuple(b"" for _ in range(n)) for n in c))

    monkeypatch.setattr(scenario_run, "_read", read)
    return clock


def test_a_complete_run_settles_once_stable(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_reads(monkeypatch, [(0, 0, 0, 0), (5, 5, 1, 1), (10, 9, 2, 2)])
    assert scenario_run._wait_for_outputs("b", (10, 9, 2, 2), 600, lambda: "wm") == ""


def test_a_run_that_stops_short_settles_with_its_stall(monkeypatch: pytest.MonkeyPatch) -> None:
    # A job with a flaw can commit fewer records on a topic than the reference. The run settles
    # and the comparison reports it; it is not an error of the harness.
    clock = fake_reads(monkeypatch, [(0, 0, 0, 0), (10, 9, 5, 0)])
    stalled = scenario_run._wait_for_outputs("b", (10, 9, 2, 2), 600, lambda: "wm 42")
    assert "wm 42" in stalled and f"{scenario_run.STALL_AFTER_S} s" in stalled
    assert clock.now >= scenario_run.STALL_AFTER_S


def test_a_run_still_growing_at_the_deadline_times_out(monkeypatch: pytest.MonkeyPatch) -> None:
    growing = [(n, 0, 0, 0) for n in range(1000)]
    fake_reads(monkeypatch, growing)
    with pytest.raises(TimeoutError, match="not complete after 60 s"):
        scenario_run._wait_for_outputs("b", (10_000, 0, 0, 0), 60, lambda: "wm")
