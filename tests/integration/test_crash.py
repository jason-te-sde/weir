from weir.harness.scenario_run import run_scenario


def test_three_kills_match_reference() -> None:
    r = run_scenario(seed=3, kills=3)
    assert r.report.equal and r.behind_watermark == 0, (r.report, r.stalled)
    assert r.restored_checkpoints >= 3
    print(f"uncommitted duplicates: {r.uncommitted_duplicates} ({r.seconds:.0f} s)")  # reported
