"""How long the end of the input held up the `weir.decisions` sink in each three-machine soak run.

Run from the repository root:
`uv run python bench/results/barrier-stall/stall.py bench/results/do-sfo2-3host-soak*/seed-*`.

The broker logs "Initialized transactionalId weir-<sink>-<subtask>-<checkpoint> ... epoch 0" when
a sink subtask opens the transaction for a checkpoint, which it does as the barrier before it
passes. Consecutive lines for one subtask therefore give the time between two barrier passes. In a
steady run that is the 2 s checkpoint interval. The `decisions` sink is chained with the `account`
operator, so a barrier reaches it only after `account` has done everything queued ahead of the
barrier.

A stall is a stretch of passes more than STEADY_S apart: from the last pass on schedule before it
to the pass that ends it. When a stall ends, the barriers that queued behind it pass in a burst;
"after" counts the passes that follow, and none means the run ended inside the stall. The script
prints the last two stalls of each subtask. In the soak runs so far the last ends about 20 s
before the run does, and the one before it starts about two and a half minutes earlier.
Subtasks at or above the job's parallelism of 2 are left out: those transactional ids are the
probes a restore makes to abort lingering transactions, not barrier passes.
"""

import gzip
import json
import re
import sys
from datetime import datetime
from pathlib import Path

PARALLELISM = 2
STEADY_S = 2.5
LINE = re.compile(
    r"\[(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d{3})\].*Initialized transactionalId "
    r"weir-decisions-(\d+)-(\d+) with producerId \d+ and producer epoch 0 "
)


def passes(kafka_log: Path) -> dict[int, list[tuple[int, datetime]]]:
    """Per subtask, (checkpoint, time) of the first transaction init for each checkpoint."""
    first: dict[tuple[int, int], datetime] = {}
    with gzip.open(kafka_log, "rt", errors="replace") as lines:
        for line in lines:
            m = LINE.search(line)
            if m and int(m.group(2)) < PARALLELISM:
                at = datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S,%f")
                first.setdefault((int(m.group(2)), int(m.group(3))), at)
    by_subtask: dict[int, list[tuple[int, datetime]]] = {}
    for (subtask, checkpoint), at in first.items():
        by_subtask.setdefault(subtask, []).append((checkpoint, at))
    return {subtask: sorted(seq) for subtask, seq in sorted(by_subtask.items())}


def stalls(seq: list[tuple[int, datetime]]) -> list[str]:
    """The stalls of one subtask, in order, each as one line."""
    gaps = [(b[1] - a[1]).total_seconds() for a, b in zip(seq, seq[1:], strict=False)]
    found: list[str] = []
    i = 0
    while i < len(gaps):
        if gaps[i] <= STEADY_S:
            i += 1
            continue
        start = i
        while i < len(gaps) and gaps[i] > STEADY_S:
            i += 1
        (c0, t0), (c1, t1) = seq[start], seq[i]
        steps = " ".join(f"{gap:.1f}" for gap in gaps[start:i])
        found.append(
            f"{(t1 - t0).total_seconds():6.1f} s  checkpoints {c0}->{c1}  "
            f"{t0:%H:%M:%S}->{t1:%H:%M:%S}  steps {steps}  after {len(seq) - 1 - i}"
        )
    return found


def main(seed_dirs: list[str]) -> None:
    for name in seed_dirs:
        seed = Path(name)
        summary = json.loads((seed / "checkpoints.json").read_text())
        counts, slowest = summary["counts"], summary["summary"]["end_to_end_duration"]["max"]
        print(
            f"{seed.parent.name}/{seed.name}: checkpoints completed {counts['completed']}, "
            f"failed {counts['failed']}, slowest completed {slowest / 1000:.1f} s"
        )
        for subtask, seq in passes(seed / "kafka.log.gz").items():
            *_, before, last = ["none", "none", *stalls(seq)]
            print(f"  decisions subtask {subtask}, last stall:   {last}")
            print(f"  decisions subtask {subtask}, the one before: {before}")


if __name__ == "__main__":
    main(sys.argv[1:])
