import pytest

from weir.flink.guards import check_source_parallelism, check_transaction_timeout


def test_parallelism_within_partitions_passes() -> None:
    check_source_parallelism(4, 4)
    check_source_parallelism(2, 4)


def test_parallelism_above_partitions_names_both_numbers() -> None:
    with pytest.raises(
        SystemExit, match="source parallelism 8 exceeds 4 partitions of weir.events"
    ):
        check_source_parallelism(8, 4)


def test_transaction_timeout_above_broker_max_is_refused() -> None:
    check_transaction_timeout(300_000, 900_000)
    with pytest.raises(
        SystemExit, match=r"1000000 exceeds broker transaction.max.timeout.ms 900000"
    ):
        check_transaction_timeout(1_000_000, 900_000)
