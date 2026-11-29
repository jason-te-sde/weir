from weir.core.config import Config
from weir.core.features import Features
from weir.core.rules import decide

CFG = Config()


def feats(
    count_1h: int = 0,
    sum_1h: int = 0,
    count_24h: int = 0,
    sum_24h: int = 0,
    merchants_1h: int = 1,
    ms_since_prev: int | None = None,
) -> Features:
    return Features(count_1h, sum_1h, count_24h, sum_24h, merchants_1h, ms_since_prev)


def test_quiet_account_is_approved() -> None:
    assert decide(1000, feats(), CFG) == ("approve", ())


def test_velocity_alone_is_review() -> None:
    assert decide(1000, feats(count_1h=5, count_24h=5, sum_24h=5000), CFG) == (
        "review",
        ("velocity",),
    )
    assert decide(1000, feats(count_1h=4, count_24h=4, sum_24h=4000), CFG)[0] == "approve"


def test_amount_spike_alone_is_review() -> None:
    f = feats(count_24h=3, sum_24h=3000)
    assert decide(5001, f, CFG) == ("review", ("amount_spike",))


def test_spike_integer_boundary_is_not_a_spike() -> None:
    f = feats(count_24h=3, sum_24h=3000)
    assert 5000 * 3 == 5 * 3000
    assert decide(5000, f, CFG) == ("approve", ())


def test_spike_needs_minimum_history() -> None:
    assert decide(400_000, feats(count_24h=2, sum_24h=100), CFG)[0] == "approve"


def test_merchant_fanout_alone_is_review() -> None:
    assert decide(1000, feats(merchants_1h=5), CFG) == ("review", ("merchant_fanout",))
    assert decide(1000, feats(merchants_1h=4), CFG)[0] == "approve"


def test_hard_cap_alone_declines() -> None:
    assert decide(500_000, feats(), CFG) == ("decline", ("hard_cap",))
    assert decide(499_999, feats(), CFG)[0] == "approve"


def test_two_rules_decline_with_sorted_names() -> None:
    f = feats(count_1h=5, count_24h=5, sum_24h=5000, merchants_1h=5)
    assert decide(1000, f, CFG) == ("decline", ("merchant_fanout", "velocity"))


def test_all_rules_fire() -> None:
    f = feats(count_1h=5, count_24h=5, sum_24h=5000, merchants_1h=6)
    decision, rules = decide(600_000, f, CFG)
    assert decision == "decline"
    assert rules == ("amount_spike", "hard_cap", "merchant_fanout", "velocity")


def test_thresholds_come_from_config() -> None:
    cfg = Config(velocity_count=2, hard_cap_minor=10)
    assert decide(10, feats(count_1h=2, count_24h=2, sum_24h=20), cfg)[0] == "decline"
