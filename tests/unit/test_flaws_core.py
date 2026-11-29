"""Each core flaw, with one fixed example where the flawed output is wrong."""

import dataclasses
from typing import Any

from tests.drivers import auth, run_accounts, run_recon, settle
from tests.oracles import oracle_decisions, oracle_recon
from tests.strategies import HOUR
from weir.core.config import Config, Flaw

T0 = 1_000_000_000
GOOD = Config()


def flawed(flaw: Flaw, **kwargs: Any) -> Config:
    return dataclasses.replace(Config(**kwargs), flaw=flaw)


def test_arrival_order_ignores_event_time() -> None:
    events = [auth("y", T0 + 20), auth("x", T0 + 10)]
    cfg = flawed(Flaw.ARRIVAL_ORDER)
    run = run_accounts(events, cfg)
    assert sorted(run.payloads("decisions")) != sorted(oracle_decisions(events, GOOD))
    assert sorted(run_accounts(events, GOOD).payloads("decisions")) == sorted(
        oracle_decisions(events, GOOD)
    )
    y = next(r for r in run.records("decisions") if r["event_id"] == "y")
    assert y["features"]["count_1h"] == 0  # type: ignore[index]


def test_arrival_order_in_recon_matches_at_the_wrong_time() -> None:
    cfg = flawed(Flaw.ARRIVAL_ORDER, settle_window_ms=1000)
    good = Config(settle_window_ms=1000)
    events = [settle("s", "x", T0 + 20), auth("a", T0 + 10, auth_id="x")]
    assert sorted(run_recon(events, cfg).payloads("recon")) != sorted(
        oracle_recon([events[1]], [events[0]], good)  # type: ignore[list-item]
    )


def test_no_tiebreak_keeps_arrival_order() -> None:
    events = [auth("b", T0), auth("a", T0)]
    run = run_accounts(events, flawed(Flaw.NO_TIEBREAK))
    assert sorted(run.payloads("decisions")) != sorted(oracle_decisions(events, GOOD))
    a = next(r for r in run.records("decisions") if r["event_id"] == "a")
    assert a["features"]["count_1h"] == 1  # type: ignore[index]


def test_no_tiebreak_in_recon_picks_the_first_arrival() -> None:
    good = Config(settle_window_ms=1000)
    cfg = flawed(Flaw.NO_TIEBREAK, settle_window_ms=1000)
    a = auth("a", T0, auth_id="x")
    s_late_id, s_early_id = settle("z", "x", T0 + 5), settle("c", "x", T0 + 5)
    run = run_recon([a, s_late_id, s_early_id], cfg)
    assert sorted(run.payloads("recon")) != sorted(oracle_recon([a], [s_late_id, s_early_id], good))
    matched = next(r for r in run.records("recon") if r["outcome"] == "matched")
    assert matched["settle_event_id"] == "z"


def test_window_off_by_one_counts_the_boundary() -> None:
    events = [auth("p", T0), auth("q", T0 + HOUR)]
    run = run_accounts(events, flawed(Flaw.WINDOW_OFF_BY_ONE))
    assert sorted(run.payloads("decisions")) != sorted(oracle_decisions(events, GOOD))
    q = next(r for r in run.records("decisions") if r["event_id"] == "q")
    assert q["features"]["count_1h"] == 1  # type: ignore[index]


def test_forward_late_forwards_late_events() -> None:
    late = auth("l", T0, arrival=T0 + 5000)
    assert run_accounts([late], GOOD).forwards == []
    run = run_accounts([late], flawed(Flaw.FORWARD_LATE))
    assert run.forwards == [late]
    assert len(run.records("late")) == 1


def test_dedup_after_late_misroutes_a_late_copy() -> None:
    first = auth("e", T0, arrival=T0)
    copy = auth("e", T0, arrival=T0 + 5000)
    good = run_accounts([first, copy], GOOD)
    assert [r["reason"] for r in good.records("dlq")] == ["duplicate"]
    assert good.records("late") == []
    bad = run_accounts([first, copy], flawed(Flaw.DEDUP_AFTER_LATE))
    assert bad.records("dlq") == []
    assert [r["reason"] for r in bad.records("late")] == ["late"]


def test_dedup_after_late_does_not_remember_late_events() -> None:
    late = auth("e", T0, arrival=T0 + 5000)
    again = auth("e", T0, arrival=T0 + 5001)
    bad = run_accounts([late, again], flawed(Flaw.DEDUP_AFTER_LATE))
    assert [r["reason"] for r in bad.records("late")] == ["late", "late"]
    good = run_accounts([late, again], GOOD)
    assert [r["reason"] for r in good.records("dlq")] == ["duplicate"]
