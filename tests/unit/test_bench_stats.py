import json
import re
from pathlib import Path

import pytest

from weir.bench.stats import percentile, summary, write_result


def test_nearest_rank_on_one_to_one_hundred() -> None:
    values = [float(v) for v in range(1, 101)]
    assert percentile(values, 99) == 99
    assert percentile(values, 50) == 50
    assert percentile(values, 95) == 95
    assert percentile(values, 100) == 100


def test_nearest_rank_rounds_the_rank_up() -> None:
    assert percentile([10.0, 20.0, 30.0, 40.0], 50) == 20.0
    assert percentile([10.0, 20.0, 30.0, 40.0], 51) == 30.0
    assert percentile([10.0, 20.0, 30.0], 1) == 10.0


def test_single_value_is_every_percentile() -> None:
    for p in (1, 50, 99, 100):
        assert percentile([7.0], p) == 7.0


def test_percentile_rejects_no_values_and_bad_p() -> None:
    with pytest.raises(ValueError, match="no values"):
        percentile([], 50)
    with pytest.raises(ValueError, match=r"0.*\(0, 100\]"):
        percentile([1.0], 0)
    with pytest.raises(ValueError, match=r"101.*\(0, 100\]"):
        percentile([1.0], 101)


def test_summary_sorts_its_input() -> None:
    result = summary([float(v) for v in range(100, 0, -1)])
    assert result == {"n": 100, "p50": 50, "p95": 95, "p99": 99, "max": 100}


def test_summary_of_one_value() -> None:
    assert summary([4.5]) == {"n": 1, "p50": 4.5, "p95": 4.5, "p99": 4.5, "max": 4.5}


def test_summary_rejects_no_values() -> None:
    with pytest.raises(ValueError, match="no values"):
        summary([])


def test_write_result_has_the_documented_keys(tmp_path: Path) -> None:
    path = write_result(
        tmp_path, "throughput", "m2-docker-8cpu-8g", {"events": 5}, {"median": 1.5}, "2026-11-25"
    )
    assert path == tmp_path / "m2-docker-8cpu-8g" / "throughput.json"
    data = json.loads(path.read_text(encoding="utf-8"))
    assert sorted(data) == [
        "benchmark",
        "config",
        "machine",
        "results",
        "started_at",
        "weir_commit",
    ]
    assert data["benchmark"] == "throughput"
    assert data["machine"] == "m2-docker-8cpu-8g"
    assert data["config"] == {"events": 5}
    assert data["results"] == {"median": 1.5}
    assert re.fullmatch(r"[0-9a-f]{40}|unknown", data["weir_commit"])


@pytest.mark.parametrize("machine", ["", "my host", "../escape", "/opt/host", "a/b"])
def test_write_result_refuses_a_machine_label_that_is_not_a_plain_label(
    tmp_path: Path, machine: str
) -> None:
    with pytest.raises(ValueError, match="machine label"):
        write_result(tmp_path, "throughput", machine, {}, {}, "now")
