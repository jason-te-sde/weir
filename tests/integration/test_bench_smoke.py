import json
from pathlib import Path

from weir import cli


def test_throughput_smoke_writes_valid_json(tmp_path: Path) -> None:
    code = cli.main(
        [
            "bench",
            "throughput",
            "--events",
            "20000",
            "--parallelism",
            "2",
            "--runs",
            "1",
            "--machine",
            "smoke",
            "--out",
            str(tmp_path),
        ]
    )
    assert code == 0
    data = json.loads((tmp_path / "smoke" / "throughput.json").read_text(encoding="utf-8"))
    assert data["benchmark"] == "throughput"
    assert data["machine"] == "smoke"
    assert data["config"]["events"] == 20000
    only_run = data["results"]["p2"]["runs"][0]
    assert only_run["events_per_s"] > 0
    assert data["results"]["p2"]["median_events_per_s"] == only_run["events_per_s"]
