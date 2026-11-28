import itertools
import threading
from collections.abc import Callable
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


def test_a_run_hands_its_produce_rate_on_and_defaults_to_the_paced_replay_rate(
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
    scenario_run.run_scenario(1, produce_rate=None)
    assert scenario_run.REPLAY_RATE == 30.0
    assert seen == [scenario_run.REPLAY_RATE, 75.0, None]


def test_the_scenario_is_produced_at_the_rate_it_was_given(monkeypatch: pytest.MonkeyPatch) -> None:
    class Stop(Exception):
        pass

    seen: list[dict[str, object]] = []

    def fake_produce(_records: object, _bootstrap: str, **kwargs: object) -> None:
        seen.append(kwargs)
        raise Stop

    monkeypatch.setattr(scenario_run.job_control, "wait_running", lambda *_a, **_k: None)
    monkeypatch.setattr(scenario_run, "produce", fake_produce)
    monkeypatch.setattr(scenario_run, "_kill_phase", lambda *_a, **_k: [])
    rest = FlinkRest("http://127.0.0.1:9")
    with pytest.raises(Stop):
        scenario_run._run_submitted(
            "job", rest, "b", 1, 0, 60, 0.0, ScenarioSpec(1, accounts=3, duration_ms=60_000),
            produce_rate=42.0,
        )  # fmt: skip
    assert [kwargs["rate"] for kwargs in seen] == [42.0]


class Stages:
    """Stubs for everything _run_submitted does besides producing and killing."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch) -> None:
        self.events: list[str] = []
        self.produce_done = threading.Event()
        self.release = threading.Event()
        self.stop_seen = False
        self.produce_error: Exception | None = None
        self.kill_ready: list[bool] = []
        self.wait_ready: list[bool] = []
        self.kill_error: Exception | None = None
        self.kill_waits_for_producer_check = False
        self.check_raised: BaseException | None = None
        self.kills_arg = 1
        self.kill_deadlines: list[float] = []
        self.producing_at_kill = False
        records = [ProducedRecord(0, 0, 5, BEAT)] * 90
        empty = Outputs((), (), (), ())
        monkeypatch.setattr(scenario_run.job_control, "wait_running", lambda *_a, **_k: None)
        monkeypatch.setattr(scenario_run, "generate", lambda *_a, **_k: records)
        monkeypatch.setattr(scenario_run, "run", lambda *_a, **_k: empty)
        monkeypatch.setattr(scenario_run, "_read", lambda *_a, **_k: empty)
        monkeypatch.setattr(scenario_run, "_restored", lambda *_a, **_k: 0)
        monkeypatch.setattr(scenario_run, "uncommitted_duplicates", lambda *_a, **_k: 0)
        monkeypatch.setattr(scenario_run, "produce", self.produce)
        monkeypatch.setattr(scenario_run, "_kill_phase", self.kill_phase)
        monkeypatch.setattr(scenario_run, "_wait_for_outputs", self.wait)

    def produce(self, _records: object, _bootstrap: str, **kwargs: object) -> None:
        stop = kwargs["stop"]
        assert isinstance(stop, threading.Event)
        self.events.append("produce")
        # Keep producing until the kill phase finishes or the run asks for a stop (5 s at most).
        for _ in range(500):
            if self.release.is_set() or stop.is_set():
                break
            stop.wait(0.01)
        self.stop_seen = stop.is_set()
        self.produce_done.set()
        if self.produce_error is not None:
            raise self.produce_error

    def kill_phase(self, *args: object, **kwargs: object) -> list[int]:
        self.events.append("kill")
        self.producing_at_kill = not self.produce_done.is_set()
        self.kill_deadlines.append(float(str(args[7])))
        ready = kwargs["ready"]
        assert callable(ready)
        self.kill_ready.append(bool(ready()))
        if self.kill_waits_for_producer_check:
            check = kwargs["check"]
            assert callable(check)
            self.release.set()  # the producer now fails
            assert self.produce_done.wait(5)
            for _ in range(500):  # the worker records its error just after it finishes
                try:
                    check()
                except BaseException as error:
                    self.check_raised = error
                    raise
                self.release.wait(0.01)
        if self.kill_error is not None:
            if self.produce_error is not None:
                self.release.set()  # let the producer fail before this phase does
                self.produce_done.wait(5)
            raise self.kill_error
        self.release.set()
        assert self.produce_done.wait(5)
        self.kill_ready.append(bool(ready()))
        return []

    def wait(self, *_args: object, **kwargs: object) -> str:
        ready = kwargs["ready"]
        assert callable(ready)
        self.wait_ready.append(bool(ready()))
        return ""

    def run(self, rate: float | None = 30.0, timeout_s: int = 600) -> scenario_run.RunResult:
        rest = FlinkRest("http://127.0.0.1:9")
        return scenario_run._run_submitted(
            "job", rest, "b", 1, self.kills_arg, timeout_s, 0.0, produce_rate=rate
        )


def test_production_and_the_kill_phase_overlap(monkeypatch: pytest.MonkeyPatch) -> None:
    stages = Stages(monkeypatch)
    stages.run()
    assert stages.producing_at_kill  # the kill phase started before production returned
    assert stages.produce_done.is_set()  # and production was joined before the run went on


def test_the_resender_is_gated_until_production_has_finished(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = Stages(monkeypatch)
    stages.run()
    assert stages.kill_ready == [False, True]  # not while the producer runs, then yes
    assert stages.wait_ready == [True]  # the wait starts after the join


def test_a_kill_phase_that_raises_stops_and_joins_the_producer_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = Stages(monkeypatch)
    stages.kill_error = RuntimeError("kill failed")
    with pytest.raises(RuntimeError, match="kill failed"):
        stages.run()
    assert stages.stop_seen
    assert stages.produce_done.is_set()  # the worker had finished before the error propagated
    assert stages.wait_ready == []


def test_a_producer_that_fails_is_reported_after_the_join(monkeypatch: pytest.MonkeyPatch) -> None:
    stages = Stages(monkeypatch)
    stages.produce_error = OSError("broker gone")
    with pytest.raises(OSError, match="broker gone"):
        stages.run()
    assert stages.wait_ready == []


def test_the_kill_phase_budget_includes_the_time_production_takes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = Stages(monkeypatch)
    stages.run(rate=30.0, timeout_s=600)  # 90 records at 30 per second: 3 s
    stages.run(rate=None, timeout_s=600)
    assert stages.kill_deadlines == [603.0, 600.0]


def test_the_kill_phase_does_not_poll_the_resender_until_it_is_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    polls: list[str] = []
    resender = crash.RestoreResender(lambda: 1, lambda: polls.append("beats"))
    records = [ProducedRecord(0, 0, 5, BEAT)]
    rest = FlinkRest("http://127.0.0.1:9")
    ready = [False]
    monkeypatch.setattr(scenario_run, "time", Clock())

    def kill_at_points(*_a: object, sleep: Callable[[float], None], **_k: object) -> list[int]:
        sleep(1.0)
        assert polls == []  # production still running
        ready[0] = True
        sleep(1.0)
        return []

    monkeypatch.setattr(crash, "kill_at_points", kill_at_points)
    scenario_run._kill_phase(
        "job", rest, "b", 1, 1, records, 100, 60, resender, ready=lambda: ready[0]
    )
    assert polls == ["beats"]


def test_the_wait_for_outputs_does_not_poll_the_resender_until_it_is_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_reads(monkeypatch, [(0, 0, 0, 0), (5, 5, 1, 1), (10, 9, 2, 2)])
    sent: list[str] = []
    resender = crash.RestoreResender(lambda: 1, lambda: sent.append("beats"))
    scenario_run._wait_for_outputs(
        "b", (10, 9, 2, 2), 600, lambda: "wm", resender, ready=lambda: False
    )
    assert sent == []


def test_the_kill_phase_notices_a_producer_that_died_with_an_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = Stages(monkeypatch)
    stages.produce_error = OSError("broker gone")
    stages.kill_waits_for_producer_check = True
    with pytest.raises(OSError, match="broker gone"):
        stages.run()
    assert stages.check_raised is not None  # raised from inside the kill phase, not after it


def test_a_kill_phase_that_fails_alongside_the_producer_is_chained_from_its_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stages = Stages(monkeypatch)
    stages.produce_error = OSError("broker gone")
    stages.kill_error = TimeoutError("decisions not reached")
    with pytest.raises(TimeoutError) as raised:
        stages.run()
    assert raised.value.__cause__ is stages.produce_error


def test_a_producer_error_without_kills_is_re_raised(monkeypatch: pytest.MonkeyPatch) -> None:
    stages = Stages(monkeypatch)
    stages.produce_error = OSError("broker gone")
    stages.kills_arg = 0
    stages.release.set()  # a kill phase without kills returns at once
    with pytest.raises(OSError, match="broker gone"):
        stages.run()


def test_the_kill_phase_sleep_raises_as_soon_as_the_producer_check_does(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    resender = crash.RestoreResender(lambda: 0, lambda: None)
    records = [ProducedRecord(0, 0, 5, BEAT)]
    rest = FlinkRest("http://127.0.0.1:9")
    clock = Clock()
    monkeypatch.setattr(scenario_run, "time", clock)
    dead = [False]

    def check() -> None:
        if dead[0]:
            raise OSError("producer died")

    def kill_at_points(*_a: object, sleep: Callable[[float], None], **_k: object) -> list[int]:
        sleep(1.0)
        dead[0] = True
        sleep(1.0)
        raise AssertionError("the kill phase went on waiting")

    monkeypatch.setattr(crash, "kill_at_points", kill_at_points)
    with pytest.raises(OSError, match="producer died"):
        scenario_run._kill_phase("job", rest, "b", 1, 1, records, 100, 3000, resender, check=check)
    assert clock.now == 2.0  # promptly, not at the deadline
