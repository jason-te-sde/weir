import json
import time
from dataclasses import replace

import pytest
from hypothesis import given, settings

from tests.drivers import NO_WATERMARK, auth, run_accounts, run_accounts_live, settle
from tests.oracles import oracle_decisions
from tests.strategies import DAY, HOUR, account_streams
from weir.core import account
from weir.core.config import Config, Flaw
from weir.core.model import Auth

CFG = Config()
T0 = 1_000_000_000
# T0 plus the cleanup delay (24 h and 1 ms), rounded up to the hourly cleanup grid.
CLEANUP_SLOT = 1_087_200_000


def test_empty_stream_has_no_output() -> None:
    assert oracle_decisions([], CFG) == []
    assert run_accounts([], CFG).emits == []


@given(account_streams())
@settings(max_examples=150, deadline=None)
def test_matches_oracle(events: list[Auth]) -> None:
    run = run_accounts(events, CFG)
    assert sorted(run.payloads("decisions")) == sorted(oracle_decisions(events, CFG))


@pytest.mark.parametrize("flaw", list(Flaw))
@given(events=account_streams())
@settings(max_examples=40, deadline=None)
def test_cleanup_grid_changes_no_output(flaw: Flaw, events: list[Auth]) -> None:
    # A cleanup timer only frees state, so a later one changes nothing a decision reads
    # (docs/design/0013). A 1 ms grid is one cleanup timer per event, as before the grid. Checked
    # with every event before any timer, as the reference runs them, and with a watermark that
    # moves with the arrivals and fires timers between events, as the job runs them.
    cfg = replace(CFG, flaw=flaw)
    for drive in (run_accounts, run_accounts_live):
        per_event = drive(events, replace(cfg, cleanup_grid_ms=1))
        expected = sorted(e.payload for e in per_event.emits)
        for grid in (HOUR, DAY):
            gridded = drive(events, replace(cfg, cleanup_grid_ms=grid))
            assert sorted(e.payload for e in gridded.emits) == expected
            assert gridded.forwards == per_event.forwards


def test_tie_is_ordered_by_event_id() -> None:
    run = run_accounts([auth("b", T0), auth("a", T0)], CFG)
    by_id = {r["event_id"]: r["features"] for r in run.records("decisions")}
    assert by_id["a"]["count_1h"] == 0  # type: ignore[index]
    assert by_id["b"]["count_1h"] == 1  # type: ignore[index]


def test_window_boundary_is_exclusive() -> None:
    run = run_accounts([auth("p", T0), auth("q", T0 + HOUR)], CFG)
    q = next(r for r in run.records("decisions") if r["event_id"] == "q")
    assert q["features"]["count_1h"] == 0  # type: ignore[index]
    assert q["features"]["count_24h"] == 1  # type: ignore[index]
    assert q["features"]["ms_since_prev"] == HOUR  # type: ignore[index]


def test_late_and_duplicate_routing() -> None:
    late = auth("l", T0, arrival=T0 + 2001)
    ok = auth("k", T0, arrival=T0 + 2000)
    step = account.on_event(None, late, NO_WATERMARK, CFG)
    assert [e.topic for e in step.emits] == ["late"]
    assert json.loads(step.emits[0].payload)["reason"] == "late"
    assert step.timers == (CLEANUP_SLOT,)
    step = account.on_event(None, ok, NO_WATERMARK, CFG)
    assert step.emits == () and step.timers == (T0, CLEANUP_SLOT)
    assert step.state is not None and step.state.pending == (ok,)
    again = account.on_event(step.state, ok, NO_WATERMARK, CFG)
    assert [e.topic for e in again.emits] == ["dlq"]
    assert json.loads(again.emits[0].payload)["reason"] == "duplicate"
    assert again.state == step.state and again.timers == ()


def test_conflicting_duplicate_first_wins() -> None:
    first = auth("e", T0, amount=1000)
    second = auth("e", T0, amount=7777, arrival=T0 + 5)
    run = run_accounts([first, second], CFG)
    decisions = run.records("decisions")
    assert [d["amount_minor"] for d in decisions] == [1000]
    dups = run.records("dlq")
    assert len(dups) == 1 and dups[0]["reason"] == "duplicate"
    assert dups[0]["raw_encoding"] == "canonical"
    assert json.loads(str(dups[0]["raw"]))["amount_minor"] == 7777


def test_late_first_copy_still_shadows_later_copy() -> None:
    late = auth("e", T0, arrival=T0 + 9000)
    on_time = auth("e", T0, arrival=T0 + 9001)
    run = run_accounts([late, on_time], CFG)
    assert [r["reason"] for r in run.records("late")] == ["late"]
    assert [r["reason"] for r in run.records("dlq")] == ["duplicate"]
    assert run.payloads("decisions") == []


def test_behind_watermark_is_reported() -> None:
    event = auth("e", T0)
    step = account.on_event(None, event, T0, CFG)
    assert [e.topic for e in step.emits] == ["late"]
    assert json.loads(step.emits[0].payload)["reason"] == "behind_watermark"
    assert step.forwards == ()
    step = account.on_event(None, event, T0 - 1, CFG)
    assert step.emits == ()


def test_late_event_is_not_forwarded() -> None:
    run = run_accounts([auth("e", T0, arrival=T0 + 5000)], CFG)
    assert run.forwards == []


def test_auth_and_settle_are_forwarded_in_order() -> None:
    a = auth("a", T0, auth_id="x")
    s = settle("s", "x", T0 + 10)
    run = run_accounts([s, a], CFG)
    assert run.forwards == [a, s]
    assert len(run.records("decisions")) == 1


def test_seen_is_evicted_by_watermark() -> None:
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    assert step.state is not None and step.state.seen == (("a", T0),)
    wm = T0 + CFG.dedup_horizon_ms
    kept = account.on_event(step.state, auth("b", T0 + 1), wm, CFG)
    assert kept.state is not None and ("a", T0) in kept.state.seen
    gone = account.on_event(step.state, auth("b", T0 + 1), wm + 1, CFG)
    assert gone.state is not None and ("a", T0) not in gone.state.seen


def test_on_event_registers_every_timer_the_event_needs() -> None:
    # Timers registered inside on_timer can be at or behind the watermark, and PyFlink fires
    # those only at the next watermark (docs/design/0010), so on_event registers them all.
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    assert step.timers == (T0, CLEANUP_SLOT)


def test_cleanup_timers_of_one_account_share_hourly_slots() -> None:
    # One cleanup timer per event left tens of thousands for the final flush heartbeat, each a
    # round trip to the Python worker ahead of the checkpoint barrier (docs/design/0013). The
    # events of an hour share at most two slots, and no event is cleaned up before it may be.
    delay = max(CFG.long_window_ms, CFG.dedup_horizon_ms) + 1
    events = [auth(f"e{i:02d}", T0 + i * 60_000) for i in range(60)]
    state = None
    cleanups: set[int] = set()
    for event in events:
        step = account.on_event(state, event, NO_WATERMARK, CFG)
        state = step.state
        (processing, cleanup) = step.timers
        assert processing == event.event_time
        assert event.event_time + delay <= cleanup < event.event_time + delay + HOUR
        cleanups.add(cleanup)
    assert len(cleanups) <= 2


def test_on_timer_registers_no_timer() -> None:
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    fired = account.on_timer(step.state, T0, T0 + 10 * CFG.long_window_ms, CFG)
    assert len(fired.emits) == 1 and fired.timers == ()


def test_timer_with_nothing_due_only_evicts() -> None:
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    step = account.on_timer(step.state, T0, T0, CFG)
    assert len(step.emits) == 1
    idle = account.on_timer(step.state, T0 + 5, T0 + 5, CFG)
    assert idle.emits == () and idle.forwards == () and idle.timers == ()
    assert idle.state == step.state


def test_timer_on_missing_state_is_a_no_op() -> None:
    step = account.on_timer(None, T0, T0, CFG)
    assert step == account.AccountStep(None, (), (), ())


def test_state_clears_after_cleanup_timer() -> None:
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    (_, cleanup) = step.timers
    step = account.on_timer(step.state, T0, T0, CFG)
    assert step.state is not None and step.state.history and step.state.seen
    step = account.on_timer(step.state, cleanup, cleanup, CFG)
    assert step.state is None and step.timers == ()


def test_history_is_evicted_at_the_long_window() -> None:
    step = account.on_event(None, auth("a", T0), NO_WATERMARK, CFG)
    step = account.on_timer(step.state, T0, T0, CFG)
    step = account.on_event(step.state, auth("b", T0 + 86_400_000), T0, CFG)
    step = account.on_timer(step.state, T0 + 86_400_000, T0 + 86_400_000, CFG)
    assert step.state is not None
    assert [h[1] for h in step.state.history] == ["b"]


def test_hot_account_2000_auths() -> None:
    events = [
        auth(
            f"e{i:04d}",
            T0 + i * 1500,
            amount=1000 + (i * 37) % 4000,
            merchant=f"m{i % 7}",
            auth_id=f"a{i}",
        )
        for i in range(2000)
    ]
    start = time.monotonic()
    run = run_accounts(events, CFG)
    elapsed = time.monotonic() - start
    assert sorted(run.payloads("decisions")) == sorted(oracle_decisions(events, CFG))
    assert len(run.payloads("decisions")) == 2000
    assert elapsed < 10, f"hot account took {elapsed:.1f}s"
