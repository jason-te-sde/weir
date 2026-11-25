import ast
import json
from pathlib import Path

import pytest

from weir.core.codec import canonical
from weir.core.config import Config
from weir.core.model import ProducedRecord
from weir.reference.runtime import run

BACKFILL = Path(__file__).parents[2] / "src" / "weir" / "batch" / "backfill.py"
FORBIDDEN = ("account", "recon", "features", "rules")
CFG = Config(settle_window_ms=7_200_000)
T0 = 1_767_225_600_000
MINUTE = 60_000


def _imported_core_modules(source: str) -> set[str]:
    found: set[str] = set()
    for node in ast.walk(ast.parse(source)):
        if isinstance(node, ast.Import):
            found.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module is not None:
            found.add(node.module)
            found.update(f"{node.module}.{alias.name}" for alias in node.names)
    return found


def test_backfill_imports_none_of_the_stream_semantics_modules() -> None:
    imported = _imported_core_modules(BACKFILL.read_text(encoding="utf-8"))
    leaked = sorted(f"weir.core.{name}" for name in FORBIDDEN if f"weir.core.{name}" in imported)
    assert leaked == []


def test_the_import_check_sees_both_import_forms() -> None:
    seen = _imported_core_modules("from weir.core import rules\nimport weir.core.recon")
    assert {"weir.core.rules", "weir.core.recon"} <= seen


def _auth(
    n: int, account: str, merchant: str, amount: int, event_time: int, **extra: object
) -> dict:
    return {
        "type": "auth",
        "schema_version": 1,
        "event_id": f"e{n}",
        "auth_id": f"a{n}",
        "account_id": account,
        "merchant_id": merchant,
        "amount_minor": amount,
        "currency": "USD",
        "event_time": event_time,
        **extra,
    }


def _settle(n: int, auth_n: int, account: str, amount: int, event_time: int) -> dict:
    return {
        "type": "settle",
        "schema_version": 1,
        "event_id": f"s{n}",
        "auth_id": f"a{auth_n}",
        "account_id": account,
        "amount_minor": amount,
        "currency": "USD",
        "event_time": event_time,
    }


def _records() -> list[ProducedRecord]:
    """On-time, late, duplicate, rejected, tombstone and heartbeat records over two partitions."""
    items: list[tuple[int, int, bytes | None]] = []  # (partition, arrival, value)

    def add(partition: int, arrival: int, doc: dict | None) -> None:
        items.append((partition, arrival, None if doc is None else canonical(doc)))

    # acc-1: a velocity burst of six auths, one minute apart, merchants rotating.
    for i in range(6):
        t = T0 + i * MINUTE
        add(0, t + 500, _auth(i, "acc-1", f"m-{i}", 1_000 + i, t))
    add(0, T0 + 6 * MINUTE + 100, _settle(0, 0, "acc-1", 1_000, T0 + 6 * MINUTE))  # matched
    add(0, T0 + 7 * MINUTE + 100, _settle(1, 1, "acc-1", 999, T0 + 7 * MINUTE))  # amount_mismatch
    add(
        0, T0 + 8 * MINUTE + 100, _settle(2, 1, "acc-1", 1_001, T0 + 8 * MINUTE)
    )  # extra_settlement
    # acc-2: an auth, a late auth that falls inside its window, a hard-cap auth, an orphan settle.
    add(1, T0 + 10 * MINUTE + 100, _auth(10, "acc-2", "m-1", 5_000, T0 + 10 * MINUTE))
    add(1, T0 + 20 * MINUTE, _auth(11, "acc-2", "m-2", 7_000, T0 + 11 * MINUTE))  # late
    add(1, T0 + 12 * MINUTE + 100, _auth(12, "acc-2", "m-3", 600_000, T0 + 12 * MINUTE))
    add(1, T0 + 13 * MINUTE, _settle(3, 99, "acc-2", 100, T0 + 13 * MINUTE))  # orphan
    add(1, T0 + 21 * MINUTE, _settle(4, 11, "acc-2", 7_000, T0 + 15 * MINUTE))  # late settle
    # Duplicates of an on-time event and of a late one; the first arrival wins.
    add(0, T0 + 30 * MINUTE, _auth(0, "acc-1", "m-0", 1_000, T0))
    add(1, T0 + 31 * MINUTE, _auth(11, "acc-2", "m-2", 7_000, T0 + 11 * MINUTE))
    # Same instant, ids ordering the tie.
    add(2, T0 + 40 * MINUTE + 100, _auth(20, "acc-3", "m-1", 100, T0 + 40 * MINUTE))
    add(2, T0 + 40 * MINUTE + 200, _auth(21, "acc-3", "m-1", 100, T0 + 40 * MINUTE))
    # Rejected input, a tombstone, an empty value, bytes that are not UTF-8, a heartbeat.
    add(3, T0 + 50 * MINUTE, None)
    items.append((3, T0 + 50 * MINUTE + 1, b""))
    items.append((3, T0 + 50 * MINUTE + 2, b"\xff\xfe"))
    items.append((3, T0 + 50 * MINUTE + 3, b"{not json"))
    add(3, T0 + 50 * MINUTE + 4, {"type": "heartbeat", "schema_version": 1})
    add(3, T0 + 50 * MINUTE + 5, _auth(30, "acc-4", "m-1", 0, T0 + 50 * MINUTE))  # bad amount
    offsets = {p: 0 for p in range(4)}
    out = []
    for partition, arrival, value in items:
        out.append(ProducedRecord(partition, offsets[partition], arrival, value))
        offsets[partition] += 1
    return out


def _write_archive(archive_dir: Path, records: list[ProducedRecord]) -> None:
    pa = pytest.importorskip("pyarrow")
    pq = pytest.importorskip("pyarrow.parquet")
    from weir.batch.archive import SCHEMA, archive_path

    columns = [
        [r.partition for r in records],
        [r.offset for r in records],
        [r.arrival_time for r in records],
        [r.value for r in records],
    ]
    table = pa.Table.from_arrays(
        [pa.array(c, type=f.type) for c, f in zip(columns, SCHEMA, strict=True)], schema=SCHEMA
    )
    archive_dir.mkdir(parents=True, exist_ok=True)
    pq.write_table(table, archive_path(archive_dir, "weir.events"))


def test_backfill_excluding_late_equals_the_reference(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from weir.batch.backfill import run_backfill

    records = _records()
    _write_archive(tmp_path, records)
    expected = run(records, CFG)
    # The hand-built input has every case the comparison is for.
    assert expected.late and expected.dlq and expected.decisions and expected.recon
    outcomes = {json.loads(r)["outcome"] for r in expected.recon}
    assert {"matched", "amount_mismatch", "extra_settlement", "orphan_settlement"} <= outcomes
    assert run_backfill(tmp_path, CFG, exclude_late=True) == expected


def test_backfill_including_late_lets_late_events_take_part(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from weir.batch.backfill import run_backfill

    records = _records()
    _write_archive(tmp_path, records)
    stream = run(records, CFG)
    everything = run_backfill(tmp_path, CFG, exclude_late=False)
    assert len(everything.decisions) == len(stream.decisions) + 1
    assert everything.late == stream.late
    assert everything.dlq == stream.dlq
    late_decision = [d for d in everything.decisions if json.loads(d)["event_id"] == "e11"]
    assert len(late_decision) == 1


def test_backfill_refuses_an_auth_id_with_two_auths(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from weir.batch.backfill import run_backfill

    twin = _auth(1, "acc-1", "m-1", 10, T0)
    twin["event_id"] = "other"
    records = [
        ProducedRecord(0, 0, T0 + 10, canonical(_auth(1, "acc-1", "m-1", 10, T0))),
        ProducedRecord(0, 1, T0 + 20, canonical(twin)),
    ]
    _write_archive(tmp_path, records)
    with pytest.raises(ValueError, match="a1"):
        run_backfill(tmp_path, CFG, exclude_late=True)


def test_backfill_equals_the_reference_on_a_generated_scenario(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from weir.batch.backfill import run_backfill
    from weir.gen.scenario import ScenarioSpec, generate

    records = list(generate(ScenarioSpec(1), CFG))
    _write_archive(tmp_path, records)
    assert run_backfill(tmp_path, CFG, exclude_late=True) == run(records, CFG)
