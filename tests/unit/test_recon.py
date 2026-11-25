import json

from hypothesis import given, settings

from tests.drivers import NO_WATERMARK, auth, run_recon, settle
from tests.oracles import oracle_recon
from tests.strategies import recon_groups
from weir.core import recon
from weir.core.config import Config
from weir.core.model import Auth, Settle

W = 1000
CFG = Config(settle_window_ms=W)
T0 = 1_000_000_000


def outcomes(events: list[Auth | Settle], cfg: Config = CFG) -> list[tuple[str, int]]:
    return sorted(
        (str(r["outcome"]), int(str(r["event_time"])))
        for r in run_recon(events, cfg).records("recon")
    )


@given(recon_groups())
@settings(max_examples=300, deadline=None)
def test_matches_closed_form(group: tuple[list[Auth], list[Settle]]) -> None:
    auths, settles = group
    events: list[Auth | Settle] = [*auths, *settles]
    run = run_recon(events, CFG)
    assert sorted(run.payloads("recon")) == sorted(oracle_recon(auths, settles, CFG))


def test_settlement_exactly_at_deadline_matches() -> None:
    a = auth("a", T0, auth_id="x")
    assert outcomes([a, settle("s", "x", T0 + W)]) == [("matched", T0 + W)]


def test_orphan_exactly_window_before_auth_matches() -> None:
    a = auth("a", T0, auth_id="x")
    assert outcomes([settle("s", "x", T0 - W), a]) == [("matched", T0)]


def test_settlement_after_deadline_is_unsettled_plus_orphan() -> None:
    a = auth("a", T0, auth_id="x")
    got = outcomes([a, settle("s", "x", T0 + W + 1)])
    assert got == [("orphan_settlement", T0 + 2 * W + 1), ("unsettled", T0 + W)]


def test_orphan_settlement_before_window_is_expired_alone() -> None:
    assert outcomes([settle("s", "x", T0)]) == [("orphan_settlement", T0 + W)]


def test_unsettled_auth() -> None:
    assert outcomes([auth("a", T0, auth_id="x")]) == [("unsettled", T0 + W)]


def test_amount_mismatch() -> None:
    a = auth("a", T0, amount=1000, auth_id="x")
    assert outcomes([a, settle("s", "x", T0 + 5, amount=900)]) == [("amount_mismatch", T0 + 5)]


def test_second_settlement_is_extra() -> None:
    a = auth("a", T0, auth_id="x")
    events: list[Auth | Settle] = [a, settle("s1", "x", T0 + 5), settle("s2", "x", T0 + 9)]
    assert outcomes(events) == [("extra_settlement", T0 + 9), ("matched", T0 + 5)]


def test_second_auth_is_duplicate_auth() -> None:
    first = auth("a1", T0, auth_id="x")
    second = auth("a2", T0 + 10, auth_id="x")
    run = run_recon([first, second], CFG)
    kinds = sorted((r["outcome"], r["event_time"]) for r in run.records("recon"))
    assert kinds == [("duplicate_auth", T0 + 10), ("unsettled", T0 + W)]
    dup = next(r for r in run.records("recon") if r["outcome"] == "duplicate_auth")
    assert dup["auth_event_id"] == "a2" and dup["settle_event_id"] is None


def test_equal_time_auth_and_settle_match_regardless_of_id_order() -> None:
    for auth_id, settle_id in (("a", "z"), ("z", "a")):
        events: list[Auth | Settle] = [
            settle(settle_id, "x", T0),
            auth(auth_id, T0, auth_id="x"),
        ]
        assert outcomes(events) == [("matched", T0)]


def test_behind_watermark_is_reported() -> None:
    step = recon.on_event(None, auth("a", T0, auth_id="x"), T0, CFG)
    assert [e.topic for e in step.emits] == ["late"]
    assert json.loads(step.emits[0].payload)["reason"] == "behind_watermark"
    assert step.state is None and step.timers == ()


def test_on_event_buffers_and_sets_timer() -> None:
    a = auth("a", T0, auth_id="x")
    step = recon.on_event(None, a, NO_WATERMARK, CFG)
    assert step.emits == () and step.timers == (T0, T0 + W)
    assert step.state is not None and step.state.pending == (a,)


def test_on_event_registers_the_settlement_expiry_up_front() -> None:
    # The expiry timer used to be registered when the timer processed the event; by then the
    # watermark may already be past it, and PyFlink fires such a timer late (docs/design/0010).
    s = settle("s", "x", T0)
    assert recon.on_event(None, s, NO_WATERMARK, CFG).timers == (T0, T0 + W)


def test_on_timer_registers_no_timer() -> None:
    step = recon.on_event(None, settle("s", "x", T0), NO_WATERMARK, CFG)
    fired = recon.on_timer(step.state, T0, T0 + 10 * W, CFG)
    assert fired.timers == () and fired.state is not None and fired.state.orphans


def test_timer_on_missing_state_is_a_no_op() -> None:
    assert recon.on_timer(None, T0, T0, CFG) == recon.ReconStep(None, (), ())


def test_state_clears_once_everything_expired() -> None:
    a = auth("a", T0, auth_id="x")
    step = recon.on_event(None, a, NO_WATERMARK, CFG)
    step = recon.on_timer(step.state, T0, T0, CFG)
    assert step.state is not None and step.state.auth == a and step.state.deadline == T0 + W
    assert step.timers == ()
    step = recon.on_timer(step.state, T0 + W, T0 + W, CFG)
    assert step.state is None and len(step.emits) == 1
