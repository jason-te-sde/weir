import itertools
from typing import Literal

import pytest

from weir.core.codec import canonical
from weir.core.model import ProducedRecord
from weir.gen.scenario import ScenarioSpec
from weir.harness import crash, scenario_run
from weir.harness.flink_rest import FlinkRest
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


def test_uncommitted_duplicates_are_repeated_decisions_in_an_uncommitted_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = canonical({"event_id": "evt-1", "decision": "approve"})
    b = canonical({"event_id": "evt-2", "decision": "review"})
    a_again = canonical({"event_id": "evt-1", "decision": "decline"})
    reads: list[tuple[str, str]] = []

    def read_all(_bootstrap: str, topic: str, isolation: str) -> list[bytes]:
        reads.append((topic, isolation))
        return [a, b, a, a_again]

    monkeypatch.setattr(scenario_run, "read_all", read_all)
    assert scenario_run.uncommitted_duplicates("b") == 2
    assert reads == [("weir.decisions", "read_uncommitted")]


def test_a_run_without_kills_needs_no_final_heartbeats() -> None:
    # Only a run that kills validates up front that every partition ends in a heartbeat; without
    # kills the check waits for the first restore.
    records = [ProducedRecord(0, 0, 5, canonical({"type": "auth"}))]
    rest = FlinkRest("http://127.0.0.1:9")
    resender = crash.RestoreResender(lambda: 0, lambda: None)
    assert scenario_run._kill_phase("job", rest, "b", 1, 0, records, 100, 60, resender) == []
    with pytest.raises(ValueError, match="not a heartbeat"):
        scenario_run._kill_phase("job", rest, "b", 1, 1, records, 100, 60, resender)


def test_a_run_makes_sure_a_taskmanager_is_registered_before_it_submits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A TaskManager can exit when the previous job is cancelled; a job needs one to get slots."""
    calls: list[str] = []
    monkeypatch.setattr(
        scenario_run.job_control, "cancel_all", lambda *_a, **_k: calls.append("cancel")
    )
    monkeypatch.setattr(
        scenario_run, "ensure_taskmanager", lambda *_a, **_k: calls.append("ensure")
    )
    monkeypatch.setattr(scenario_run, "reset_topics", lambda *_a, **_k: calls.append("reset"))
    monkeypatch.setattr(
        scenario_run.job_control, "submit", lambda *_a, **_k: calls.append("submit") or "job"
    )
    monkeypatch.setattr(scenario_run, "_run_submitted", lambda *_a, **_k: calls.append("run"))
    scenario_run.run_scenario(1)
    assert calls[:4] == ["cancel", "ensure", "reset", "submit"]


def test_a_run_hands_its_timeout_to_every_wait(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[object] = []
    monkeypatch.setattr(scenario_run.job_control, "cancel_all", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "ensure_taskmanager", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "reset_topics", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run.job_control, "submit", lambda *_a, **_k: "job")
    monkeypatch.setattr(scenario_run, "_run_submitted", lambda *a, **_k: seen.append(a[5]))
    scenario_run.run_scenario(1, timeout_s=4321)
    assert seen == [4321]


def test_the_reference_follows_the_job_settings_that_change_results_but_not_the_flaw() -> None:
    cfg = scenario_run.reference_config(
        {
            "WEIR_ALLOWED_LATENESS_MS": "5000",
            "WEIR_FLAW": "no_tiebreak",
            "WEIR_CHECKPOINT_MS": "1000",
            "WEIR_SETTLE_WINDOW_MS": "1",
        }
    )
    assert cfg.allowed_lateness_ms == 5000
    assert cfg.flaw.value == "none"
    assert cfg.settle_window_ms == scenario_run.SETTLE_WINDOW_MS


def test_the_job_and_the_reference_get_the_same_settle_window_and_lateness(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    submitted: list[dict[str, str]] = []
    monkeypatch.setattr(scenario_run.job_control, "cancel_all", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "ensure_taskmanager", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "reset_topics", lambda *_a, **_k: None)
    monkeypatch.setattr(
        scenario_run.job_control, "submit", lambda env, **_k: submitted.append(dict(env)) or "job"
    )
    monkeypatch.setattr(scenario_run, "_run_submitted", lambda *_a, **_k: None)
    scenario_run.run_scenario(1, env={"WEIR_ALLOWED_LATENESS_MS": "5000"})
    assert submitted[0]["WEIR_ALLOWED_LATENESS_MS"] == "5000"
    assert submitted[0]["WEIR_SETTLE_WINDOW_MS"] == str(scenario_run.SETTLE_WINDOW_MS)


BEAT = canonical({"type": "heartbeat", "schema_version": 1})


class FakeJob:
    """A job that restores on the second poll after the TaskManager is started again."""

    def __init__(self) -> None:
        self.restores = 0
        self.polls_since_start: int | None = None
        self.events: list[str] = []
        self.committed = 0

    def kill(self) -> None:
        self.events.append("kill")

    def start(self) -> None:
        self.events.append("start")
        self.polls_since_start = 0

    def restored(self) -> int:
        if self.polls_since_start is not None:
            self.polls_since_start += 1
            if self.polls_since_start == 2:
                self.polls_since_start = None
                self.restores += 1
        return self.restores

    def read_all(self, _bootstrap: str, _topic: str, _isolation: str) -> list[bytes]:
        self.committed += 40
        return [b""] * self.committed


def test_a_kill_is_followed_by_one_resend_made_by_the_restore_watcher(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    job = FakeJob()
    monkeypatch.setattr(scenario_run, "time", Clock())
    monkeypatch.setattr(crash, "kill_taskmanager", job.kill)
    monkeypatch.setattr(crash, "start_taskmanager", job.start)
    monkeypatch.setattr(scenario_run, "read_all", job.read_all)
    monkeypatch.setattr(scenario_run, "produce", lambda *_a, **_k: job.events.append("resend"))
    records = [ProducedRecord(0, 0, 5, BEAT)]
    resender = crash.RestoreResender(job.restored, lambda: scenario_run.produce(records, "b"))
    rest = FlinkRest("http://127.0.0.1:9")
    monkeypatch.setattr(rest, "checkpoints", lambda _job: {"counts": {"restored": job.restored()}})
    killed = scenario_run._kill_phase("job", rest, "b", 1, 1, records, 100, 600, resender)
    assert len(killed) == 1
    assert job.events == ["kill", "start", "resend"]


def test_the_wait_for_outputs_resends_after_a_restore_the_harness_did_not_cause(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reads(monkeypatch, [(0, 0, 0, 0), (5, 5, 1, 1), (10, 9, 2, 2)])
    sent: list[str] = []
    counts = itertools.chain([0], itertools.repeat(1))
    resender = crash.RestoreResender(lambda: next(counts), lambda: sent.append("beats"))
    assert scenario_run._wait_for_outputs("b", (10, 9, 2, 2), 600, lambda: "wm", resender) == ""
    assert sent == ["beats"]


def test_a_run_hands_its_produce_rate_on_and_defaults_to_all_at_once(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seen: list[object] = []
    monkeypatch.setattr(scenario_run.job_control, "cancel_all", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "ensure_taskmanager", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "reset_topics", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run.job_control, "submit", lambda *_a, **_k: "job")
    monkeypatch.setattr(
        scenario_run, "_run_submitted", lambda *_a, **k: seen.append(k.get("produce_rate", None))
    )
    scenario_run.run_scenario(1)
    scenario_run.run_scenario(1, produce_rate=75.0)
    assert seen == [None, 75.0]


def test_the_scenario_is_produced_at_the_rate_it_was_given(monkeypatch: pytest.MonkeyPatch) -> None:
    class Stop(Exception):
        pass

    seen: list[dict[str, object]] = []

    def fake_produce(_records: object, _bootstrap: str, **kwargs: object) -> None:
        seen.append(kwargs)
        raise Stop

    monkeypatch.setattr(scenario_run.job_control, "wait_running", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "produce", fake_produce)
    rest = FlinkRest("http://127.0.0.1:9")
    with pytest.raises(Stop):
        scenario_run._run_submitted(
            "job", rest, "b", 1, 0, 60, 0.0, ScenarioSpec(1, accounts=3, duration_ms=60_000),
            produce_rate=42.0,
        )  # fmt: skip
    assert seen == [{"rate": 42.0}]
