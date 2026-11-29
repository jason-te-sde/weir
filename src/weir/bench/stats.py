import json
import math
import re
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

_ROOT = Path(__file__).resolve().parents[3]
_MACHINE = re.compile(r"[a-z0-9][a-z0-9._-]*")


def percentile(sorted_values: Sequence[float], p: float) -> float:
    """The nearest-rank percentile: the value at rank ceil(p / 100 * n) of the sorted values."""
    if not sorted_values:
        raise ValueError("cannot take a percentile of no values")
    if not 0 < p <= 100:
        raise ValueError(f"percentile p={p} is outside the limit (0, 100]")
    rank = math.ceil(p * len(sorted_values) / 100)
    return sorted_values[rank - 1]


def summary(values: Sequence[float]) -> dict[str, float]:
    """Count, p50, p95, p99 and max of the values."""
    ordered = sorted(values)
    if not ordered:
        raise ValueError("cannot summarise no values")
    return {
        "n": len(ordered),
        "p50": percentile(ordered, 50),
        "p95": percentile(ordered, 95),
        "p99": percentile(ordered, 99),
        "max": ordered[-1],
    }


def _commit() -> str:
    try:
        done = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=_ROOT, capture_output=True, text=True, check=True
        )
    except (OSError, subprocess.CalledProcessError):
        return "unknown"
    return done.stdout.strip()


def write_result(
    out_dir: Path,
    benchmark: str,
    machine: str,
    config: Mapping[str, Any],
    results: Mapping[str, Any],
    started_at: str,
) -> Path:
    """Write `<out_dir>/<machine>/<benchmark>.json` and return its path."""
    if not _MACHINE.fullmatch(machine):
        raise ValueError(
            f"machine label {machine!r} must match {_MACHINE.pattern} "
            f"(a plain label such as m2-docker-8cpu-8g, never a host name or a path)"
        )
    payload = {
        "benchmark": benchmark,
        "machine": machine,
        "config": config,
        "results": results,
        "weir_commit": _commit(),
        "started_at": started_at,
    }
    path = out_dir / machine / f"{benchmark}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    return path
