import json

import pytest

from weir import cli
from weir.core.codec import canonical
from weir.demo import (
    DEMO_PRODUCE_RATE,
    DEMO_SPEC,
    describe_decision,
    format_counts,
    sample_decisions,
)
from weir.harness import scenario_run
from weir.harness.compare import Report
from weir.reference.runtime import Outputs


def decision(event_id: str, event_time: int, outcome: str, rules: tuple[str, ...] = ()) -> bytes:
    return canonical(
        {
            "account_id": "acct-0001",
            "amount_minor": 12_345,
            "decision": outcome,
            "event_id": event_id,
            "event_time": event_time,
            "features": {"count_1h": 2},
            "merchant_id": "m-1",
            "rules": list(rules),
        }
    )


def test_the_demo_scenario_is_the_documented_one() -> None:
    assert (DEMO_SPEC.seed, DEMO_SPEC.accounts, DEMO_SPEC.duration_ms) == (7, 100, 1_800_000)


def test_samples_cover_each_outcome_riskiest_first_then_fill_by_time() -> None:
    records = (
        decision("e1", 10, "approve"),
        decision("e2", 20, "approve"),
        decision("e3", 30, "review", ("velocity",)),
        decision("e4", 40, "decline", ("hard_cap",)),
        decision("e5", 50, "approve"),
        decision("e6", 60, "approve"),
    )
    chosen = [json.loads(r)["event_id"] for r in sample_decisions(records, 5)]
    assert chosen == ["e4", "e3", "e1", "e2", "e5"]


def test_samples_do_not_depend_on_the_order_of_the_input() -> None:
    records = tuple(decision(f"e{i}", i, "approve") for i in range(8))
    assert sample_decisions(records, 3) == sample_decisions(records[::-1], 3)


def test_fewer_decisions_than_the_limit_are_all_returned() -> None:
    records = (decision("e1", 10, "approve"), decision("e2", 20, "decline", ("hard_cap",)))
    assert len(sample_decisions(records, 5)) == 2
    assert sample_decisions((), 5) == []


def test_a_sample_is_described_in_one_line_with_dollars_and_rules() -> None:
    line = describe_decision(decision("e4", 40, "decline", ("hard_cap", "velocity")))
    assert line == (
        "decline  acct-0001  event e4  amount 123.45 USD  rules hard_cap,velocity  count_1h 2"
    )
    assert "rules none" in describe_decision(decision("e1", 10, "approve"))


def test_counts_name_every_topic_and_flag_a_difference() -> None:
    report = Report(
        False,
        {"decisions": (3, 3), "recon": (2, 1), "late": (0, 0), "dlq": (1, 1)},
        {},
        {},
    )
    lines = format_counts(report)
    assert lines[0] == "weir.decisions: 3 records"
    assert lines[1] == "weir.recon: 1 records (reference expects 2)"
    assert [line.split(":")[0] for line in lines] == [
        "weir.decisions",
        "weir.recon",
        "weir.late",
        "weir.dlq",
    ]


def test_the_demo_command_prints_counts_samples_and_the_verdict(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    decisions = (decision("e1", 10, "approve"), decision("e2", 20, "decline", ("hard_cap",)))
    outputs = Outputs(decisions, (b"{}",), (), ())
    seen: dict[str, object] = {}

    def fake_run(
        seed: int, env: dict[str, str] | None = None, **kwargs: object
    ) -> scenario_run.RunResult:
        seen.update(kwargs, seed=seed)
        report = Report(True, {"decisions": (2, 2), "recon": (1, 1)}, {}, {})
        return scenario_run.RunResult(report, outputs, outputs, 0, 0, 0, 3.0)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["demo"]) == 0
    out = capsys.readouterr().out
    assert seen["spec"] == DEMO_SPEC
    assert seen["produce_rate"] == DEMO_PRODUCE_RATE
    assert "weir.decisions: 2 records" in out
    assert out.index("decline") < out.index("approve")
    assert "matches the reference" in out


def test_the_demo_command_fails_when_the_stream_differs_from_the_reference(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())

    def fake_run(seed: int, env: dict[str, str] | None = None, **kwargs: object):  # type: ignore[no-untyped-def]
        return scenario_run.RunResult(
            Report(False, {"decisions": (1, 0)}, {"decisions": [b"{}"]}, {}),
            empty,
            empty,
            0,
            0,
            0,
            1,
        )

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["demo"]) == 1
    assert "differs from the reference" in capsys.readouterr().err


def test_the_demo_command_says_why_a_failed_run_failed(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())
    stalled = "watermark at {'0.currentInputWatermark': '5'}: committed counts have not grown"

    def fake_run(seed: int, env: dict[str, str] | None = None, **kwargs: object):  # type: ignore[no-untyped-def]
        report = Report(False, {"decisions": (1, 0)}, {"decisions": [b'{"m":1}']}, {"dlq": [b"x"]})
        return scenario_run.RunResult(report, empty, empty, 0, 0, 0, 1, stalled=stalled)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["demo"]) == 1
    err = capsys.readouterr().err
    assert f"stalled: {stalled}" in err
    assert "missing from decisions" in err
    assert "unexpected in dlq" in err
