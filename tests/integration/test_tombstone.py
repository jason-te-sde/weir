import json
import time

import pytest

from weir.core.codec import canonical
from weir.core.model import ProducedRecord
from weir.harness.flink_rest import FlinkRest
from weir.harness.job_control import cancel_all, submit, wait_running
from weir.harness.kafka_io import produce, read_all
from weir.harness.topics import reset_topics

PARTITIONS = 4


@pytest.fixture
def clean_stack(bootstrap: str, rest: FlinkRest) -> None:
    cancel_all(rest)
    reset_topics(bootstrap)


def _auth(partition: int, at: int) -> bytes:
    return canonical(
        {
            "type": "auth",
            "schema_version": 1,
            "event_id": f"evt-tomb-{partition}",
            "auth_id": f"pay-tomb-{partition}",
            "account_id": f"acct-tomb-{partition}",
            "merchant_id": "m-001",
            "amount_minor": 1000,
            "currency": "USD",
            "event_time": at,
        }
    )


def test_tombstone_is_dropped_without_stalling_the_partition(
    clean_stack: None, bootstrap: str, rest: FlinkRest
) -> None:
    # The Kafka source drops null values in Java before any user code, so a tombstone leaves no
    # trace. What matters is that it does not stall its partition.
    job_id = submit()
    try:
        wait_running(job_id, rest=rest)
        now = int(time.time() * 1000)
        beat = canonical({"type": "heartbeat", "schema_version": 1})
        records: list[ProducedRecord] = []
        for p in range(PARTITIONS):
            values: list[bytes | None] = [None, b"", b"\xff\xfe", _auth(p, now + 3)]
            for offset, value in enumerate(values):
                records.append(ProducedRecord(p, offset, now + offset, value))
            records.append(ProducedRecord(p, len(values), now + 10_000, beat))
        produce(records, bootstrap)

        deadline = time.monotonic() + 90
        decisions: list[bytes] = []
        while time.monotonic() < deadline:
            decisions = read_all(bootstrap, "weir.decisions", "read_committed")
            if len(decisions) >= PARTITIONS:
                break
            time.sleep(2)
        time.sleep(6)  # let any further commits land before asserting exactness
        decisions = read_all(bootstrap, "weir.decisions", "read_committed")
        dlq = read_all(bootstrap, "weir.dlq", "read_committed")

        assert rest.job(job_id)["state"] == "RUNNING"
        assert sorted(json.loads(d)["event_id"] for d in decisions) == [
            f"evt-tomb-{p}" for p in range(PARTITIONS)
        ]
        assert sorted(json.loads(r)["reason"] for r in dlq) == (
            ["malformed_json"] * PARTITIONS + ["not_utf8"] * PARTITIONS
        )
    finally:
        cancel_all(rest)
