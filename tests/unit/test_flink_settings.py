import pytest

from weir.flink.settings import (
    DEFAULT_TXN_TIMEOUT_MS,
    FLINK_SETTINGS,
    settings_from_env,
    txn_timeout_from_env,
)


def test_every_python_bundle_holds_one_element() -> None:
    # With larger bundles a checkpoint can hold an event in keyed state without the timer that
    # will process it, and the event is lost if the job restores from that checkpoint
    # (docs/design/0010).
    assert FLINK_SETTINGS["python.fn-execution.bundle.size"] == "1"


def test_the_checkpoint_interval_defaults_to_two_seconds() -> None:
    assert settings_from_env({})["execution.checkpointing.interval"] == "2000 ms"


def test_the_checkpoint_interval_can_be_overridden() -> None:
    settings = settings_from_env({"WEIR_CHECKPOINT_MS": "5000"})
    assert settings["execution.checkpointing.interval"] == "5000 ms"
    # Everything else, the bundle size included, is untouched, and the shared dict is not edited.
    rest = {k: v for k, v in settings.items() if k != "execution.checkpointing.interval"}
    assert rest == {
        k: v for k, v in FLINK_SETTINGS.items() if k != "execution.checkpointing.interval"
    }
    assert FLINK_SETTINGS["execution.checkpointing.interval"] == "2000 ms"


@pytest.mark.parametrize(
    ("value", "message"),
    [("fast", "is not an integer"), ("0", "at least 1"), ("-5", "at least 1")],
)
def test_a_bad_checkpoint_interval_names_the_value_and_the_limit(value: str, message: str) -> None:
    with pytest.raises(ValueError, match=f"WEIR_CHECKPOINT_MS={value!r}.*{message}"):
        settings_from_env({"WEIR_CHECKPOINT_MS": value})


def test_a_checkpoint_times_out_well_before_the_sink_transactions_and_may_not_fail() -> None:
    assert FLINK_SETTINGS["execution.checkpointing.timeout"] == "120000 ms"
    assert FLINK_SETTINGS["execution.checkpointing.tolerable-failed-checkpoints"] == "0"


def test_the_transaction_timeout_defaults_and_can_be_overridden() -> None:
    assert txn_timeout_from_env({}) == DEFAULT_TXN_TIMEOUT_MS
    assert txn_timeout_from_env({"WEIR_TXN_TIMEOUT_MS": "600000"}) == 600_000


@pytest.mark.parametrize("value", ["soon", "", "1.5"])
def test_a_bad_transaction_timeout_names_the_variable_and_the_value(value: str) -> None:
    with pytest.raises(ValueError, match=f"WEIR_TXN_TIMEOUT_MS={value!r} is not an integer"):
        txn_timeout_from_env({"WEIR_TXN_TIMEOUT_MS": value})
