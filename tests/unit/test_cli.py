import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from weir import cli
from weir.harness import scenario_run
from weir.harness.compare import Report
from weir.harness.topics import TOPICS
from weir.reference.runtime import Outputs


def test_run_prints_why_the_outputs_stopped_short(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())
    stalled = "watermark at {'0.currentInputWatermark': '5'}: committed counts have not grown"

    def fake_run(
        seed: int, env: dict[str, str] | None = None, kills: int = 0, **kwargs: object
    ) -> scenario_run.RunResult:
        report = Report(False, {"decisions": (1, 0)}, {"decisions": [b"{}"]}, {})
        return scenario_run.RunResult(report, empty, empty, 0, 0, 0, 1.0, stalled=stalled)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1"]) == 1
    assert f"stalled: {stalled}" in capsys.readouterr().err


def test_run_passes_the_kill_count_and_fails_on_a_record_behind_the_watermark(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())
    seen: list[int] = []

    def fake_run(
        seed: int, env: dict[str, str] | None = None, kills: int = 0, **kwargs: object
    ) -> scenario_run.RunResult:
        seen.append(kills)
        return scenario_run.RunResult(Report(True, {}, {}, {}), empty, empty, 2, 0, 0, 1.0)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1", "--kills", "10"]) == 1
    assert seen == [10]
    assert "2 on-time events fell behind the watermark" in capsys.readouterr().err


def test_run_fails_when_the_kills_did_not_each_cause_a_restore(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    empty = Outputs((), (), (), ())

    def fake_run(
        seed: int, env: dict[str, str] | None = None, kills: int = 0, **kwargs: object
    ) -> scenario_run.RunResult:
        return scenario_run.RunResult(Report(True, {}, {}, {}), empty, empty, 0, 2, 0, 1.0)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1", "--kills", "3"]) == 1
    assert "3 kills but only 2 restores" in capsys.readouterr().err
    assert cli.main(["run", "--seed", "1", "--kills", "2"]) == 0


def _archive_rows(
    monkeypatch: pytest.MonkeyPatch, rows: dict[str, list[tuple[int, int, int, bytes]]]
):
    from weir.batch import archive as archive_module

    monkeypatch.setattr(archive_module, "_read_topic", lambda _b, topic, _t: rows.get(topic, []))


def test_archive_command_writes_every_topic(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    _archive_rows(monkeypatch, {"weir.events": [(0, 0, 5, b"x")]})
    assert cli.main(["archive", "--bootstrap", "unused:9092", "--out", str(tmp_path)]) == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == sorted(f"{t}.parquet" for t in TOPICS)
    assert "weir.events: 1 records" in capsys.readouterr().out


def test_backfill_command_writes_the_report(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from weir.batch.archive import archive

    _archive_rows(monkeypatch, {})
    archive("unused:9092", TOPICS, tmp_path / "a")
    calls: list[bool] = []

    def fake_backfill(_dir: Path, _cfg: object, exclude_late: bool) -> Outputs:
        calls.append(exclude_late)
        return Outputs((), (), (), ())

    monkeypatch.setitem(
        sys.modules, "weir.batch.backfill", SimpleNamespace(run_backfill=fake_backfill)
    )
    out = tmp_path / "report.json"
    assert cli.main(["backfill", "--archive", str(tmp_path / "a"), "--out", str(out)]) == 0
    assert calls == [True, False]
    written = json.loads(out.read_text(encoding="utf-8"))
    assert written["late_events"] == 0
    assert written["late_mismatches"] == 0
    assert written["excluding_late"]["decisions"] == {"stream": 0, "batch": 0, "mismatches": 0}
    assert json.loads(capsys.readouterr().out) == written


def test_alerts_list_prints_the_stored_alerts(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import sqlite3

    db_path = tmp_path / "alerts.db"
    db = sqlite3.connect(db_path)
    db.execute("CREATE TABLE alerts (alert_id TEXT PRIMARY KEY, body TEXT)")
    db.execute("INSERT INTO alerts VALUES ('b', '{\"n\":2}'), ('a', '{\"n\":1}')")
    db.commit()
    db.close()
    assert cli.main(["alerts", "list", "--db", str(db_path)]) == 0
    assert capsys.readouterr().out.splitlines() == ['a {"n":1}', 'b {"n":2}', "2 alerts"]


def test_alerts_list_names_a_missing_database(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "none.db"
    assert cli.main(["alerts", "list", "--db", str(missing)]) == 1
    assert str(missing) in capsys.readouterr().err


def test_bench_commands_parse_their_options() -> None:
    parser = cli.build_parser()
    args = parser.parse_args(
        ["bench", "throughput", "--events", "20000", "--parallelism", "2", "--runs", "1"]
    )
    assert (args.events, args.parallelism, args.runs, args.machine) == (20000, [2], 1, "local")
    args = parser.parse_args(["bench", "latency", "--rate", "120", "--checkpoint-ms", "1000"])
    assert (args.rate, args.checkpoint_ms, args.seconds) == (120.0, [1000], 300)
    args = parser.parse_args(["bench", "recovery", "--from-throughput", "t.json"])
    assert (args.kills, args.fraction) == (10, 0.5)


def test_run_gives_a_budget_that_grows_with_the_kills_unless_told_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty = Outputs((), (), (), ())
    seen: list[object] = []

    def fake_run(
        seed: int, env: dict[str, str] | None = None, kills: int = 0, **kwargs: object
    ) -> scenario_run.RunResult:
        seen.append(kwargs.get("timeout_s"))
        return scenario_run.RunResult(Report(True, {}, {}, {}), empty, empty, 0, kills, 0, 1.0)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1"]) == 0
    assert cli.main(["run", "--seed", "1", "--kills", "10"]) == 0
    assert cli.main(["run", "--seed", "1", "--kills", "10", "--timeout", "5000"]) == 0
    assert seen == [1200, 2400, 5000]


def test_run_replays_at_the_live_like_rate_unless_told_otherwise(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty = Outputs((), (), (), ())
    seen: list[object] = []

    def fake_run(
        seed: int, env: dict[str, str] | None = None, kills: int = 0, **kwargs: object
    ) -> scenario_run.RunResult:
        seen.append(kwargs.get("produce_rate"))
        return scenario_run.RunResult(Report(True, {}, {}, {}), empty, empty, 0, kills, 0, 1.0)

    monkeypatch.setattr(scenario_run, "run_scenario", fake_run)
    assert cli.main(["run", "--seed", "1"]) == 0
    assert cli.main(["run", "--seed", "1", "--rate", "75"]) == 0
    assert seen == [scenario_run.REPLAY_RATE, 75.0]
