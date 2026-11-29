from collections import defaultdict
from collections.abc import Sequence
from dataclasses import dataclass

from weir.core import account, recon, records
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Event, Heartbeat, ProducedRecord, Rejected
from weir.core.step import Emit

_NO_WATERMARK = -(2**63)


@dataclass(frozen=True)
class Outputs:
    decisions: tuple[bytes, ...]
    recon: tuple[bytes, ...]
    late: tuple[bytes, ...]
    dlq: tuple[bytes, ...]


def run(records_in: Sequence[ProducedRecord], cfg: Config) -> Outputs:
    """What a correct pipeline emits for these records, computed single-threaded."""
    emitted: list[Emit] = []

    # Records are processed in the order given, so a test can interleave partitions. Within one
    # partition the offsets must ascend, as a consumer would read them.
    last_offset: dict[int, int] = {}
    for rec in records_in:
        if rec.offset <= last_offset.get(rec.partition, -1):
            raise ValueError(
                f"offset {rec.offset} of partition {rec.partition} comes after offset "
                f"{last_offset[rec.partition]}; offsets must ascend within a partition"
            )
        last_offset[rec.partition] = rec.offset
    account_states: dict[str, account.AccountState | None] = {}
    account_timers: dict[str, set[int]] = defaultdict(set)
    forwards: list[Event] = []
    for rec in records_in:
        item = decode(rec.value, rec.arrival_time, cfg)
        if isinstance(item, Heartbeat):
            continue
        if isinstance(item, Rejected):
            emitted.append(Emit("dlq", records.dlq_record(item)))
            continue
        key = item.account_id
        step = account.on_event(account_states.get(key), item, _NO_WATERMARK, cfg)
        account_states[key] = step.state
        emitted.extend(step.emits)
        forwards.extend(step.forwards)
        account_timers[key].update(step.timers)

    for key in sorted(account_timers):
        pending = account_timers[key]
        while pending:
            ts = min(pending)
            pending.discard(ts)
            step = account.on_timer(account_states.get(key), ts, ts, cfg)
            account_states[key] = step.state
            emitted.extend(step.emits)
            forwards.extend(step.forwards)
            pending.update(step.timers)

    recon_states: dict[str, recon.ReconState | None] = {}
    recon_timers: dict[str, set[int]] = defaultdict(set)
    for event in forwards:
        key = event.auth_id
        rstep = recon.on_event(recon_states.get(key), event, _NO_WATERMARK, cfg)
        recon_states[key] = rstep.state
        emitted.extend(rstep.emits)
        recon_timers[key].update(rstep.timers)
    for key in sorted(recon_timers):
        pending = recon_timers[key]
        while pending:
            ts = min(pending)
            pending.discard(ts)
            rstep = recon.on_timer(recon_states.get(key), ts, ts, cfg)
            recon_states[key] = rstep.state
            emitted.extend(rstep.emits)
            pending.update(rstep.timers)

    def topic(name: str) -> tuple[bytes, ...]:
        return tuple(sorted(e.payload for e in emitted if e.topic == name))

    return Outputs(topic("decisions"), topic("recon"), topic("late"), topic("dlq"))
