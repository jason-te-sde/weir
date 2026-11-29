import pytest

from weir.core.config import Config, Flaw


def test_defaults() -> None:
    c = Config()
    assert c.flaw is Flaw.NONE
    assert c.settle_window_ms == 259_200_000
    assert c.allowed_lateness_ms == 2_000
    assert c.currency == "USD"


def test_from_env_reads_overrides() -> None:
    c = Config.from_env({"WEIR_FLAW": "no_tiebreak", "WEIR_SETTLE_WINDOW_MS": "7200000"})
    assert c.flaw is Flaw.NO_TIEBREAK
    assert c.settle_window_ms == 7_200_000


def test_from_env_empty_gives_defaults() -> None:
    assert Config.from_env({}) == Config()


def test_unknown_flaw_names_the_allowed_values() -> None:
    with pytest.raises(ValueError, match="at_least_once_sink"):
        Config.from_env({"WEIR_FLAW": "bogus"})


def test_non_integer_override_names_the_value() -> None:
    with pytest.raises(ValueError, match="WEIR_ALLOWED_LATENESS_MS.*abc"):
        Config.from_env({"WEIR_ALLOWED_LATENESS_MS": "abc"})
