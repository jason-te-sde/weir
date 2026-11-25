import pytest

from weir.harness.flink_rest import FlinkRest
from weir.harness.job_control import JobRefused, cancel_all, submit
from weir.harness.topics import reset_topics


@pytest.fixture
def clean_stack(bootstrap: str, rest: FlinkRest) -> None:
    cancel_all(rest)
    reset_topics(bootstrap)


def test_parallelism_above_partitions_is_refused(clean_stack: None) -> None:
    with pytest.raises(JobRefused, match="source parallelism 8 exceeds 4 partitions"):
        submit(parallelism=8)


def test_transaction_timeout_above_broker_max_is_refused(clean_stack: None) -> None:
    with pytest.raises(JobRefused, match="exceeds broker transaction.max.timeout.ms"):
        submit({"WEIR_TXN_TIMEOUT_MS": "1000000"})
