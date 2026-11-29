import pytest

from weir.harness.scenario_run import run_scenario


@pytest.mark.flaw
@pytest.mark.parametrize(
    "flaw, kills",
    [
        ("at_least_once_sink", 3),
        ("arrival_order", 0),
        ("no_tiebreak", 0),
        ("forward_late", 0),
        ("window_off_by_one", 0),
        ("dedup_after_late", 0),
    ],
)
def test_flaw_is_caught(flaw: str, kills: int) -> None:
    r = run_scenario(seed=1, env={"WEIR_FLAW": flaw}, kills=kills)
    assert not r.report.equal
    # Records the reference never produces: a run that only stopped short (a stall) is not a
    # caught flaw.
    assert r.report.unexpected, (r.report, r.stalled)
    print(f"{flaw}: {r.report.per_topic} ({r.seconds:.0f} s)")  # reported
