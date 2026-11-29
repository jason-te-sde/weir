from pathlib import Path

import pyarrow.parquet as pq
import pytest

from weir.batch import archive as archive_module
from weir.batch.archive import archive, archive_path, read_values


def test_archive_writes_one_file_per_topic_and_keeps_tombstones(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    rows = {
        "weir.events": [(1, 0, 1_000, b"b"), (0, 1, 1_500, None), (0, 0, 1_200, b"a")],
        "weir.dlq": [],
    }
    monkeypatch.setattr(archive_module, "_read_topic", lambda _b, topic, _t: rows[topic])
    counts = archive("unused:9092", ["weir.events", "weir.dlq"], tmp_path / "data")
    assert counts == {"weir.events": 3, "weir.dlq": 0}
    table = pq.read_table(archive_path(tmp_path / "data", "weir.events"))
    assert table.schema.names == ["partition", "offset", "timestamp", "value"]
    assert str(table.schema.field("partition").type) == "int32"
    assert table.column("value").to_pylist() == [b"b", None, b"a"]
    assert read_values(tmp_path / "data", "weir.events") == [b"b", b"a"]
    assert pq.read_table(archive_path(tmp_path / "data", "weir.dlq")).num_rows == 0
