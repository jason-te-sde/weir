"""How long the end of the input held up the `weir.decisions` sink in each three-machine soak run.

Run from the repository root:
`uv run python bench/results/barrier-stall/stall.py bench/results/do-sfo2-3host-soak*/seed-*`.

The broker logs "Initialized transactionalId weir-<sink>-<subtask>-<N> ... epoch 0" when a sink
subtask opens the transaction for checkpoint N, which it does as the barrier of checkpoint N - 1
passes. Consecutive lines for one subtask therefore give the time between two barrier passes. In a
steady run that is the 2 s checkpoint interval. The `decisions` sink is chained with the `account`
operator, so a barrier reaches it only after `account` has done everything queued ahead of it.

A stall is a stretch of passes more than STEADY_S apart: from the last pass on schedule before it
to the pass that ends it. A stall shown as "checkpoints a->b" is the transactions a to b, so it
held up the barriers of checkpoints a to b - 1. When a stall ends, the barriers that queued behind
it pass in a burst; "after" counts the passes that follow it in the log. A stall that is still open
when the log ends has no pass to end it, so it is not seen.

The script prints the last two stalls of each subtask, and for the barriers the last one held up,
what the JobManager logged: the checkpoint's duration from trigger to completion, or that it
expired. In the soak runs so far the last stall ends about 20 s before the run does, and the one
before it starts 2 min 20 s to 2 min 26 s earlier. Subtasks at or above the job's parallelism of 2
are left out: those transactional ids are the probes a restore makes to abort lingering
transactions, not barrier passes.
"""

import gzip
import json
import re
import sys
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

PARALLELISM = 2
STEADY_S = 2.5
INIT = re.compile(
    r"\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})\].*Initialized transactionalId "
    r"weir-decisions-(\d+)-(\d+) with producerId \d+ and producer epoch 0 "
)
COMPLETED = re.compile(r"Completed checkpoint (\d+) for job \w+ .*checkpointDuration=(\d+) ms")
EXPIRED = re.compile(r"Checkpoint (\d+) of job \w+ expired before completing")


class Stall(NamedTuple):
    first: int  # the transaction opened by the last pass on schedule
    last: int  # the transaction opened by the pass that ends the stall
    start: datetime
    end: datetime
    gaps: list[float]
    after: int

    def __str__(self) -> str:
        steps = " ".join(f"{gap:.1f}" for gap in self.gaps)
        return (
            f"{(self.end - self.start).total_seconds():6.1f} s  checkpoints "
            f"{self.first}->{self.last}  {self.start:%H:%M:%S}->{self.end:%H:%M:%S}  "
            f"steps {steps}  after {self.after}"
        )


def passes(kafka_log: Path) -> dict[int, list[tuple[int, datetime]]]:
    """Per subtask, (checkpoint, time) of the first transaction init for each checkpoint."""
    first: dict[tuple[int, int], datetime] = {}
    with gzip.open(kafka_log, "rt", errors="replace") as lines:
        for line in lines:
            m = INIT.search(line)
            if m and int(m.group(2)) < PARALLELISM:
                at = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f")
                first.setdefault((int(m.group(2)), int(m.group(3))), at)
    by_subtask: dict[int, list[tuple[int, datetime]]] = {}
    for (subtask, checkpoint), at in first.items():
        by_subtask.setdefault(subtask, []).append((checkpoint, at))
    return {subtask: sorted(seq) for subtask, seq in sorted(by_subtask.items())}


def stalls(seq: list[tuple[int, datetime]]) -> list[Stall]:
    """The stalls of one subtask, in order."""
    gaps = [(b[1] - a[1]).total_seconds() for a, b in zip(seq, seq[1:], strict=False)]
    found: list[Stall] = []
    i = 0
    while i < len(gaps):
        if gaps[i] <= STEADY_S:
            i += 1
            continue
        start = i
        while i < len(gaps) and gaps[i] > STEADY_S:
            i += 1
        (c0, t0), (c1, t1) = seq[start], seq[i]
        found.append(Stall(c0, c1, t0, t1, gaps[start:i], len(seq) - 1 - i))
    return found


def jobmanager_outcomes(flink_log: Path) -> dict[int, str]:
    """Per checkpoint id, its duration as the JobManager logged it, or that it expired."""
    outcomes: dict[int, str] = {}
    with gzip.open(flink_log, "rt", errors="replace") as lines:
        for line in lines:
            if m := COMPLETED.search(line):
                ms = int(m.group(2))
                outcomes[int(m.group(1))] = f"{ms} ms" if ms < 1000 else f"{ms / 1000:.1f} s"
            elif m := EXPIRED.search(line):
                outcomes[int(m.group(1))] = "expired"
    return outcomes


def main(seed_dirs: list[str]) -> None:
    for name in seed_dirs:
        seed = Path(name)
        summary = json.loads((seed / "checkpoints.json").read_text())
        counts, slowest = summary["counts"], summary["summary"]["end_to_end_duration"]["max"]
        print(
            f"{seed.parent.name}/{seed.name}: checkpoints completed {counts['completed']}, "
            f"failed {counts['failed']}, slowest completed {slowest / 1000:.1f} s"
        )
        held: set[int] = set()
        for subtask, seq in passes(seed / "kafka.log.gz").items():
            found = stalls(seq)
            last = found[-1] if found else None
            before = found[-2] if len(found) > 1 else None
            print(f"  decisions subtask {subtask}, last stall:     {last or 'none'}")
            print(f"  decisions subtask {subtask}, the one before: {before or 'none'}")
            if last:
                held.update(range(last.first, last.last))
        outcomes = jobmanager_outcomes(seed / "flink.log.gz")
        line = ", ".join(f"{c} {outcomes.get(c, 'not logged')}" for c in sorted(held))
        print(f"  jobmanager, checkpoints the last stall held up: {line}")


if __name__ == "__main__":
    main(sys.argv[1:])
