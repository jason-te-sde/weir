from bisect import insort
from dataclasses import dataclass

from weir.core import records
from weir.core.config import Config, Flaw
from weir.core.features import HistoryEntry, compute
from weir.core.model import Auth, Event
from weir.core.rules import decide
from weir.core.step import Emit


@dataclass(frozen=True)
class AccountState:
    seen: tuple[tuple[str, int], ...]
    pending: tuple[Event, ...]
    history: tuple[HistoryEntry, ...]


@dataclass(frozen=True)
class AccountStep:
    state: AccountState | None
    emits: tuple[Emit, ...]
    forwards: tuple[Event, ...]
    timers: tuple[int, ...]


_EMPTY = AccountState((), (), ())


def _state_or_none(
    seen: tuple[tuple[str, int], ...],
    pending: tuple[Event, ...],
    history: tuple[HistoryEntry, ...],
) -> AccountState | None:
    if not (seen or pending or history):
        return None
    return AccountState(seen, pending, history)


def _evict_seen(
    seen: tuple[tuple[str, int], ...], watermark: int, cfg: Config
) -> tuple[tuple[str, int], ...]:
    horizon = cfg.dedup_horizon_ms
    if all(t + horizon >= watermark for _, t in seen):
        return seen
    return tuple(pair for pair in seen if pair[1] + horizon >= watermark)


def _cleanup_at(earliest: int, cfg: Config) -> int:
    """The first slot of the cleanup grid at or after `earliest`.

    One timer per event left every pending cleanup for the watermark advance that passes it, and
    each fires in the Python worker before the operator reads the checkpoint barrier behind it
    (docs/design/0013). On the grid an account has one timer per slot.
    """
    grid = cfg.cleanup_grid_ms
    return -(-earliest // grid) * grid


def _cleanup_delay(cfg: Config) -> int:
    return max(cfg.long_window_ms, cfg.dedup_horizon_ms) + 1


def _process(
    event: Event, history: list[HistoryEntry], emits: list[Emit], forwards: list[Event], cfg: Config
) -> None:
    """Decide one due event against `history` (kept sorted) and forward it."""
    if isinstance(event, Auth):
        f = compute(history, event, cfg)
        decision, rules = decide(event.amount_minor, f, cfg)
        emits.append(Emit("decisions", records.decision_record(event, f, rules, decision)))
        insort(history, (event.event_time, event.event_id, event.amount_minor, event.merchant_id))
    forwards.append(event)


def on_event(state: AccountState | None, event: Event, watermark: int, cfg: Config) -> AccountStep:
    current = state if state is not None else _EMPTY
    seen = _evict_seen(current.seen, watermark, cfg)
    flaw = cfg.flaw
    is_late = event.arrival_time - event.event_time > cfg.allowed_lateness_ms

    def late(reason: str, record_seen: bool, forward: bool) -> AccountStep:
        new_seen = (*seen, (event.event_id, event.event_time)) if record_seen else seen
        emit = Emit("late", records.late_record(event, reason))
        # A late event gets no processing timer, so give its dedup entry a cleanup one.
        timers = (
            (_cleanup_at(event.event_time + cfg.dedup_horizon_ms + 1, cfg),) if record_seen else ()
        )
        return AccountStep(
            _state_or_none(new_seen, current.pending, current.history),
            (emit,),
            (event,) if forward else (),
            timers,
        )

    if flaw is Flaw.DEDUP_AFTER_LATE and is_late:
        return late("late", record_seen=False, forward=False)
    if any(event_id == event.event_id for event_id, _ in seen):
        dup = Emit("dlq", records.duplicate_record(event))
        return AccountStep(_state_or_none(seen, current.pending, current.history), (dup,), (), ())
    if is_late and flaw is not Flaw.DEDUP_AFTER_LATE:
        return late("late", record_seen=True, forward=flaw is Flaw.FORWARD_LATE)
    if event.event_time <= watermark:
        return late("behind_watermark", record_seen=True, forward=False)

    seen = (*seen, (event.event_id, event.event_time))
    if flaw is Flaw.ARRIVAL_ORDER:
        history = list(current.history)
        emits: list[Emit] = []
        forwards: list[Event] = []
        _process(event, history, emits, forwards, cfg)
        floor = event.event_time - cfg.long_window_ms
        kept = tuple(h for h in history if h[0] > floor)
        cleanup = _cleanup_at(event.event_time + _cleanup_delay(cfg), cfg)
        return AccountStep(
            _state_or_none(seen, current.pending, kept), tuple(emits), tuple(forwards), (cleanup,)
        )
    # Every timer the event will need is registered here, never in on_timer (docs/design/0010).
    return AccountStep(
        AccountState(seen, (*current.pending, event), current.history),
        (),
        (),
        (event.event_time, _cleanup_at(event.event_time + _cleanup_delay(cfg), cfg)),
    )


def on_timer(
    state: AccountState | None, timestamp: int, watermark: int, cfg: Config
) -> AccountStep:
    current = state if state is not None else _EMPTY
    seen = _evict_seen(current.seen, watermark, cfg)
    due = [e for e in current.pending if e.event_time == timestamp]
    pending = tuple(e for e in current.pending if e.event_time != timestamp)
    if cfg.flaw is not Flaw.NO_TIEBREAK:
        due.sort(key=lambda e: (e.event_time, e.event_id))

    history = list(current.history)
    emits: list[Emit] = []
    forwards: list[Event] = []
    for event in due:
        _process(event, history, emits, forwards, cfg)
    floor = timestamp - cfg.long_window_ms
    kept = tuple(h for h in history if h[0] > floor)
    return AccountStep(_state_or_none(seen, pending, kept), tuple(emits), tuple(forwards), ())
