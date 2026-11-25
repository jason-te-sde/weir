import random
import subprocess
import time
from collections.abc import Callable, Sequence

from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Heartbeat, ProducedRecord

TASKMANAGER = "weir-taskmanager-1"
RESTART_AFTER_S = 3
POLL_S = 2.0


def _docker(verb: str) -> None:
    try:
        subprocess.run(["docker", verb, TASKMANAGER], check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(
            f"docker {verb} {TASKMANAGER} failed with exit {error.returncode}: "
            f"{(error.stderr or '').strip()}"
        ) from error


def kill_taskmanager() -> None:
    """SIGKILL the TaskManager container: no shutdown hooks, no final checkpoint."""
    _docker("kill")


def start_taskmanager() -> None:
    _docker("start")


def repeat_final_heartbeats(records: Sequence[ProducedRecord]) -> tuple[ProducedRecord, ...]:
    """The last record of every partition, which a scenario makes its final heartbeat.

    Watermarks are not part of a checkpoint: after a restore, a source subtask whose partitions
    were already read to the end emits no watermark until it reads a new record. In production the
    next heartbeat provides one; a replayed scenario has no next heartbeat, so the harness sends
    the final ones again after every restart (they carry no data, so the outputs do not change).
    """
    last: dict[int, ProducedRecord] = {}
    for record in records:
        if record.partition not in last or record.offset > last[record.partition].offset:
            last[record.partition] = record
    for partition, record in sorted(last.items()):
        if not isinstance(decode(record.value, record.arrival_time, Config()), Heartbeat):
            raise ValueError(
                f"partition {partition} ends with offset {record.offset}, not a heartbeat"
            )
    return tuple(record for _, record in sorted(last.items()))


def kill_points(seed: int, kills: int, total: int) -> list[int]:
    """`kills` seeded, strictly increasing counts strictly between total / 10 and 9 * total / 10."""
    low = total // 10 + 1  # the smallest integer above total / 10
    high = -(-9 * total // 10)  # the smallest integer at or above 9 * total / 10, excluded
    available = max(0, high - low)
    if kills > available:
        raise ValueError(
            f"{kills} kill points do not fit in ({total / 10:g}, {9 * total / 10:g}), "
            f"which holds {available} counts"
        )
    return sorted(random.Random(seed).sample(range(low, high), kills))


def kill_at_points(
    points: Sequence[int],
    committed: Callable[[], int],
    deadline_s: float,
    *,
    restored: Callable[[], int] | None = None,
    kill: Callable[[], None] = kill_taskmanager,
    start: Callable[[], None] = start_taskmanager,
    sleep: Callable[[float], None] = time.sleep,
) -> list[int]:
    """Kill and restart the TaskManager each time `committed()` reaches the next point.

    With `restored` (the job's count of checkpoint restores), the next point is armed only after
    the job has restored from the last kill, so every kill is a failover of its own. Returns the
    committed count observed at each kill. Raises TimeoutError if a point is not reached, or a
    restore does not happen, within `deadline_s` seconds of the call.
    """
    deadline = time.monotonic() + deadline_s
    observed: list[int] = []
    for point in points:
        while (count := committed()) < point:
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"kill point {point} not reached within {deadline_s:g} s: "
                    f"committed count {count}"
                )
            sleep(POLL_S)
        before = restored() if restored is not None else 0
        kill()
        sleep(RESTART_AFTER_S)
        start()
        if restored is not None:
            while restored() <= before:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"the job did not restore within {deadline_s:g} s "
                        f"after the kill at committed count {count}"
                    )
                sleep(POLL_S)
        observed.append(count)
    return observed
