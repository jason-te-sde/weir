from weir.batch.reconcile import explain, report
from weir.core import records
from weir.core.config import Config
from weir.core.features import Features, compute
from weir.core.model import Auth, Settle
from weir.core.rules import decide
from weir.reference.runtime import Outputs

CFG = Config(settle_window_ms=7_200_000)
HOUR = 3_600_000
T0 = 1_767_225_600_000
NO_FEATURES = Features(0, 0, 0, 0, 1, None)


def auth(event_id: str, auth_id: str, event_time: int, account: str = "acc-1") -> Auth:
    return Auth(event_id, auth_id, account, "m-1", 1_000, "USD", event_time, event_time)


def settle(event_id: str, auth_id: str, event_time: int, account: str = "acc-1") -> Settle:
    return Settle(event_id, auth_id, account, 1_000, "USD", event_time, event_time)


def decision(a: Auth, count_24h: int = 0) -> bytes:
    f = Features(count_24h, 0, count_24h, 0, 1, None)
    return records.decision_record(a, f, (), "approve")


def late(event: Auth | Settle) -> bytes:
    return records.late_record(event, "late")


def outputs(decisions: tuple[bytes, ...] = (), recon: tuple[bytes, ...] = ()) -> Outputs:
    return Outputs(decisions, recon, (), ())


def test_decision_with_a_late_auth_inside_its_24h_window_is_explained() -> None:
    late_auth = auth("e1", "a1", T0 + HOUR)
    on_time = auth("e2", "a2", T0 + 2 * HOUR)
    stream = outputs((decision(on_time),))
    batch = outputs((decision(late_auth), decision(on_time, count_24h=1)))
    result = explain(stream, batch, [late(late_auth)], CFG)
    assert result["decisions"] == {"differing": 2, "explained": 2, "unexplained": 0}


def test_decision_with_no_late_auth_nearby_is_unexplained() -> None:
    far_late = auth("e1", "a1", T0)
    other_account = auth("e3", "a3", T0 + HOUR, account="acc-2")
    between = auth("e5", "a5", T0 + 29 * HOUR)
    on_time = auth("e2", "a2", T0 + 30 * HOUR)
    stream = outputs((decision(between), decision(on_time), decision(other_account)))
    batch = outputs((decision(between), decision(on_time, count_24h=1), decision(other_account)))
    other_late = auth("e4", "a4", T0 + 29 * HOUR, account="acc-2")
    result = explain(stream, batch, [late(far_late), late(other_late)], CFG)
    assert result["decisions"] == {"differing": 1, "explained": 0, "unexplained": 1}


def test_late_auth_more_than_the_long_window_back_does_not_explain() -> None:
    old_late = auth("e1", "a1", T0)
    on_time = auth("e2", "a2", T0 + 30 * HOUR)
    changed = records.decision_record(on_time, NO_FEATURES, ("velocity",), "review")
    stream = outputs((decision(on_time),))
    batch = outputs((decision(old_late), changed))
    result = explain(stream, batch, [late(old_late)], CFG)
    assert result["decisions"] == {"differing": 2, "explained": 1, "unexplained": 1}


def test_late_auth_exactly_one_long_window_back_does_not_explain() -> None:
    old_late = auth("e1", "a1", T0)
    on_time = auth("e2", "a2", T0 + 24 * HOUR)
    changed = records.decision_record(on_time, NO_FEATURES, ("velocity",), "review")
    batch = outputs((decision(old_late), changed))
    result = explain(outputs((decision(on_time),)), batch, [late(old_late)], CFG)
    assert result["decisions"]["unexplained"] == 1


def test_same_time_late_auth_explains_only_with_a_smaller_event_id() -> None:
    on_time = auth("e5", "a5", T0)
    changed = records.decision_record(on_time, NO_FEATURES, ("velocity",), "review")
    stream = outputs((decision(on_time),))
    smaller = auth("e1", "a1", T0)
    larger = auth("e9", "a9", T0)
    with_smaller = explain(stream, outputs((decision(smaller), changed)), [late(smaller)], CFG)
    with_larger = explain(stream, outputs((decision(larger), changed)), [late(larger)], CFG)
    assert with_smaller["decisions"] == {"differing": 2, "explained": 2, "unexplained": 0}
    assert with_larger["decisions"] == {"differing": 2, "explained": 1, "unexplained": 1}


def test_a_real_difference_made_by_a_late_auth_is_explained() -> None:
    cfg = CFG
    on_time = [auth(f"e{i}", f"a{i}", T0 + i * HOUR // 10) for i in range(2, 8)]
    late_auth = auth("e1", "a1", T0 + HOUR // 20)

    def decisions(auths: list[Auth]) -> tuple[bytes, ...]:
        history: list[tuple[int, str, int, str]] = []
        out = []
        for a in sorted(auths, key=lambda x: (x.event_time, x.event_id)):
            f = compute(history, a, cfg)
            decision, rules = decide(a.amount_minor, f, cfg)
            out.append(records.decision_record(a, f, rules, decision))
            history.append((a.event_time, a.event_id, a.amount_minor, a.merchant_id))
        return tuple(out)

    stream = outputs(decisions(on_time))
    batch = outputs(decisions([*on_time, late_auth]))
    assert not set(stream.decisions) <= set(batch.decisions)  # the late auth changed a record
    result = explain(stream, batch, [late(late_auth)], cfg)
    assert result["decisions"]["differing"] > 1
    assert result["decisions"]["unexplained"] == 0


def test_batch_only_decision_is_explained_only_when_it_is_a_late_event() -> None:
    late_auth = auth("e1", "a1", T0)
    not_late = auth("e2", "a2", T0 + HOUR)
    result = explain(
        outputs(), outputs((decision(late_auth), decision(not_late))), [late(late_auth)], CFG
    )
    assert result["decisions"] == {"differing": 2, "explained": 1, "unexplained": 1}


def test_recon_difference_is_explained_when_a_settlement_is_late() -> None:
    a = auth("e1", "a1", T0)
    s = settle("e2", "a1", T0 + HOUR)
    stream = outputs(recon=(records.recon_record("unsettled", a, None, T0 + 2 * HOUR),))
    batch = outputs(recon=(records.recon_record("matched", a, s, T0 + HOUR),))
    result = explain(stream, batch, [late(s)], CFG)
    assert result["recon"] == {"differing": 2, "explained": 2, "unexplained": 0}


def test_recon_difference_is_explained_when_the_auth_is_late() -> None:
    a = auth("e1", "a1", T0)
    s = settle("e2", "a1", T0 + HOUR)
    stream = outputs(recon=(records.recon_record("orphan_settlement", None, s, T0 + 3 * HOUR),))
    batch = outputs(recon=(records.recon_record("matched", a, s, T0 + HOUR),))
    assert explain(stream, batch, [late(a)], CFG)["recon"]["unexplained"] == 0


def test_recon_difference_with_no_late_event_in_its_group_is_unexplained() -> None:
    a = auth("e1", "a1", T0)
    other = auth("e9", "a9", T0)
    stream = outputs(recon=(records.recon_record("unsettled", a, None, T0 + 2 * HOUR),))
    batch = outputs()
    result = explain(stream, batch, [late(other)], CFG)
    assert result["recon"] == {"differing": 1, "explained": 0, "unexplained": 1}


def test_report_counts_the_excluding_late_comparison() -> None:
    a = auth("e1", "a1", T0)
    s = settle("e2", "a1", T0 + HOUR)
    stream = Outputs((decision(a),), (records.recon_record("matched", a, s, T0 + HOUR),), (), ())
    wrong = Outputs((), (records.recon_record("matched", a, s, T0 + HOUR),), (), ())
    result = report(stream, wrong, stream, [], CFG)
    assert result["excluding_late"]["decisions"] == {"stream": 1, "batch": 0, "mismatches": 1}
    assert result["excluding_late"]["recon"] == {"stream": 1, "batch": 1, "mismatches": 0}
    assert result["including_late"]["decisions"] == {
        "differing": 0,
        "explained": 0,
        "unexplained": 0,
    }
    assert result["late_events"] == 0
