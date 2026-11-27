import pytest

from weir.core.model import ProducedRecord
from weir.harness import kafka_io


def test_produce_refuses_an_arrival_time_that_decreases_within_a_partition() -> None:
    records = [
        ProducedRecord(0, 0, 1_000, b"a"),
        ProducedRecord(1, 0, 5_000, b"b"),
        ProducedRecord(0, 1, 2_000, b"c"),
        ProducedRecord(1, 1, 4_999, b"d"),
    ]
    # The bootstrap address is unreachable: the refusal must come before any connection.
    with pytest.raises(ValueError, match=r"partition 1.*offset 1.*4999.*5000"):
        kafka_io.produce(records, "127.0.0.1:9")


def test_equal_arrival_times_within_a_partition_are_allowed() -> None:
    records = [ProducedRecord(0, 0, 1_000, b"a"), ProducedRecord(0, 1, 1_000, b"b")]
    kafka_io.check_arrival_order(records)


def test_arrival_times_may_differ_between_partitions() -> None:
    records = [ProducedRecord(0, 0, 9_000, b"a"), ProducedRecord(1, 0, 1_000, b"b")]
    kafka_io.check_arrival_order(records)
