from weir.flink.settings import FLINK_SETTINGS


def test_every_python_bundle_holds_one_element() -> None:
    # With larger bundles a checkpoint can hold an event in keyed state without the timer that
    # will process it, and the event is lost if the job restores from that checkpoint
    # (docs/design/0010).
    assert FLINK_SETTINGS["python.fn-execution.bundle.size"] == "1"
