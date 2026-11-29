from typing import Any

import pytest

from weir.harness import job_control
from weir.harness.flink_rest import FlinkRest


class FakeRest(FlinkRest):
    def __init__(self, listings: list[list[dict[str, Any]]]) -> None:
        super().__init__()
        self.listings = listings
        self.cancelled: list[str] = []

    def jobs(self) -> list[dict[str, Any]]:
        return self.listings.pop(0) if len(self.listings) > 1 else self.listings[0]

    def cancel(self, job_id: str) -> None:
        self.cancelled.append(job_id)


def job(state: str, jid: str = "j1") -> dict[str, Any]:
    return {"jid": jid, "state": state}


def test_cancel_all_waits_through_cancelling(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(job_control.time, "sleep", lambda _s: None)
    rest = FakeRest(
        [
            [job("RUNNING"), job("CANCELED", "old")],
            [job("CANCELLING")],
            [job("CANCELLING")],
            [job("CANCELED")],
        ]
    )
    job_control.cancel_all(rest)
    assert rest.cancelled == ["j1"]
    assert rest.listings == [[job("CANCELED")]]


def test_cancel_all_times_out_naming_the_job(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(job_control.time, "sleep", lambda _s: None)
    rest = FakeRest([[job("CANCELLING")]])
    with pytest.raises(TimeoutError, match="j1.*CANCELLING"):
        job_control.cancel_all(rest, timeout_s=0)
