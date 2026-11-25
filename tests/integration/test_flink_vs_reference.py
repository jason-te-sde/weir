import pytest

from weir.harness.scenario_run import run_scenario


@pytest.mark.parametrize("seed", [1, 2])
def test_seed_matches_reference(seed: int) -> None:
    result = run_scenario(seed=seed)
    assert result.report.equal, (result.report, result.stalled)
    assert result.behind_watermark == 0
    assert result.uncommitted_duplicates == 0
