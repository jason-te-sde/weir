from typing import Any

import pytest

from weir.harness.flink_rest import FlinkRest

JOB = {"vertices": [{"id": "v1", "name": "Source: events", "parallelism": 2}]}
BASE = "/jobs/j/vertices/v1/subtasks"


class Fake(FlinkRest):
    def __init__(self, replies: dict[str, Any]) -> None:
        super().__init__()
        self.replies = replies
        self.paths: list[str] = []

    def _request(self, path: str, method: str = "GET") -> Any:
        self.paths.append(path)
        return self.replies[path]


def _replies(listing: list[str], values: dict[int, Any]) -> dict[str, Any]:
    replies: dict[str, Any] = {"/jobs/j": JOB}
    for n in (0, 1):
        replies[f"{BASE}/{n}/metrics"] = [{"id": m} for m in listing]
    for n, value in values.items():
        replies[f"{BASE}/{n}/metrics?get=Source__events.numRecordsIn"] = value
    return replies


def test_one_value_per_subtask_and_ids_are_encoded() -> None:
    listing = ["Source__events.numRecordsIn", "Source__events.numRecordsOut"]
    fake = Fake(_replies(listing, {0: [{"id": "x", "value": "7"}], 1: [{"id": "x", "value": "9"}]}))
    assert fake.vertex_metric("j", "Source", ".numRecordsIn") == ["7", "9"]
    listing_path = f"{BASE}/0/metrics"
    assert listing_path in fake.paths

    odd = Fake(
        {
            "/jobs/j": JOB,
            f"{BASE}/0/metrics": [{"id": "a b&c.numRecordsIn"}],
            f"{BASE}/0/metrics?get=a+b%26c.numRecordsIn": [{"value": "1"}],
            f"{BASE}/1/metrics": [{"id": "a b&c.numRecordsIn"}],
            f"{BASE}/1/metrics?get=a+b%26c.numRecordsIn": [{"value": "2"}],
        }
    )
    assert odd.vertex_metric("j", "Source", ".numRecordsIn") == ["1", "2"]


def test_empty_reply_raises() -> None:
    fake = Fake(_replies(["Source__events.numRecordsIn"], {0: [{"value": "7"}], 1: []}))
    with pytest.raises(LookupError, match="subtask 1"):
        fake.vertex_metric("j", "Source", ".numRecordsIn")


def test_ambiguous_match_raises() -> None:
    fake = Fake(_replies(["a.numRecordsIn", "b.numRecordsIn"], {}))
    with pytest.raises(LookupError, match=r"2 metrics.*a\.numRecordsIn"):
        fake.vertex_metric("j", "Source", ".numRecordsIn")


def test_no_match_names_vertex_and_subtask() -> None:
    fake = Fake(_replies(["other"], {}))
    with pytest.raises(LookupError, match="Source: events.*subtask 0"):
        fake.vertex_metric("j", "Source", ".numRecordsIn")


def test_input_watermarks_are_keyed_by_metric_id() -> None:
    fake = Fake(
        {
            "/jobs/j": JOB,
            "/jobs/j/vertices/v1/watermarks": [
                {"id": "0.currentInputWatermark", "value": "5"},
                {"id": "1.currentInputWatermark", "value": "-9223372036854775808"},
            ],
        }
    )
    assert fake.input_watermarks("j", "Source") == {
        "0.currentInputWatermark": "5",
        "1.currentInputWatermark": "-9223372036854775808",
    }


def test_absent_metric_reads_as_the_given_default() -> None:
    fake = Fake(_replies(["Source__events.numRecordsOut"], {}))
    assert fake.vertex_metric("j", "Source", ".numRecordsIn", absent="0") == ["0", "0"]
    with pytest.raises(LookupError, match="no metric ends with"):
        fake.vertex_metric("j", "Source", ".numRecordsIn")
