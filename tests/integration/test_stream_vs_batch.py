import json
import subprocess
from pathlib import Path
from typing import Any

from weir.batch.archive import archive
from weir.harness.scenario_run import SETTLE_WINDOW_MS, run_scenario
from weir.harness.topics import TOPICS

ROOT = Path(__file__).parents[2]
ARCHIVE = Path("data") / "archive"
REPORT = Path("data") / "report.json"


def archive_and_backfill(bootstrap: str) -> dict[str, Any]:
    """Archive the topics on the host, then run the PySpark backfill in the tools container."""
    counts = archive(bootstrap, TOPICS, ROOT / ARCHIVE)
    assert counts["weir.events"] > 0 and counts["weir.decisions"] > 0, counts
    subprocess.run(
        [
            "docker", "compose", "--profile", "tools", "run", "--rm",
            "-e", f"WEIR_SETTLE_WINDOW_MS={SETTLE_WINDOW_MS}",
            "tools", "python", "-m", "weir.cli", "backfill",
            "--archive", str(ARCHIVE), "--out", str(REPORT),
        ],
        cwd=ROOT,
        check=True,
        timeout=1200,
    )  # fmt: skip
    return json.loads((ROOT / REPORT).read_text(encoding="utf-8"))  # type: ignore[no-any-return]


def test_batch_agrees_with_stream(bootstrap: str) -> None:
    result = run_scenario(seed=1, timeout_s=2400)
    assert result.report.equal, (result.report, result.stalled)
    report = archive_and_backfill(bootstrap)
    print(json.dumps(report, indent=2, sort_keys=True))
    # The batch's late records and the stream's weir.late are byte-equal: the same lateness rule.
    assert report["late_mismatches"] == 0
    assert report["excluding_late"]["decisions"]["mismatches"] == 0
    assert report["excluding_late"]["recon"]["mismatches"] == 0
    assert report["including_late"]["decisions"]["unexplained"] == 0
    assert report["including_late"]["recon"]["unexplained"] == 0
    assert report["including_late"]["decisions"]["differing"] > 0
