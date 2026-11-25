import pytest

from weir import cli
from weir.harness import scenario_run
from weir.harness.compare import Report
from weir.reference.runtime import Outputs


def test_run_prints_why_the_outputs_stopped_short(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())
    stalled = "watermark at {'0.currentInputWatermark': '5'}: committed counts have not grown"

    def fake_run(seed: int, env: dict[str, str] | None = None) -> scenario_run.RunResult:
        report = Report(False, {"decisions": (1, 0)}, {"decisions": [b"{}"]}, {})
        return scenario_run.RunResult(report, empty, empty, 0, 0, 0, 1.0, stalled=stalled)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1"]) == 1
    assert f"stalled: {stalled}" in capsys.readouterr().err
