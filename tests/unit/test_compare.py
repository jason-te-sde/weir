from weir.harness.compare import diff
from weir.reference.runtime import Outputs


def outputs(decisions=(), recon=(), late=(), dlq=()) -> Outputs:
    return Outputs(tuple(decisions), tuple(recon), tuple(late), tuple(dlq))


def test_equal_outputs_are_equal_regardless_of_order() -> None:
    expected = outputs(decisions=[b"a", b"b"], dlq=[b"x"])
    actual = outputs(decisions=[b"b", b"a"], dlq=[b"x"])
    report = diff(expected, actual)
    assert report.equal
    assert report.per_topic["decisions"] == (2, 2)
    assert report.per_topic["dlq"] == (1, 1)
    assert report.missing == {}
    assert report.unexpected == {}


def test_duplicated_record_is_unexpected_once() -> None:
    report = diff(outputs(decisions=[b"a"]), outputs(decisions=[b"a", b"a"]))
    assert not report.equal
    assert report.per_topic["decisions"] == (1, 2)
    assert report.unexpected == {"decisions": [b"a"]}
    assert report.missing == {}


def test_missing_record_is_listed_once_per_missing_copy() -> None:
    report = diff(outputs(recon=[b"r", b"r", b"s"]), outputs(recon=[b"r", b"s"]))
    assert not report.equal
    assert report.missing == {"recon": [b"r"]}
    assert report.unexpected == {}


def test_both_sides_reported_and_limit_applies() -> None:
    expected = outputs(late=[bytes([i]) for i in range(10)])
    actual = outputs(late=[bytes([i]) for i in range(5, 20)])
    report = diff(expected, actual, limit=3)
    assert report.missing["late"] == [bytes([i]) for i in range(3)]
    assert len(report.unexpected["late"]) == 3
    assert report.per_topic["late"] == (10, 15)
