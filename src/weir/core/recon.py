from dataclasses import dataclass

from weir.core import records
from weir.core.config import Config, Flaw
from weir.core.model import Auth, Event, Settle
from weir.core.step import Emit


@dataclass(frozen=True)
class ReconState:
    auth: Auth | None
    settled: bool
    deadline: int | None
    pending: tuple[Event, ...]
    orphans: tuple[Settle, ...]


@dataclass(frozen=True)
class ReconStep:
    state: ReconState | None
    emits: tuple[Emit, ...]
    timers: tuple[int, ...]


_EMPTY = ReconState(None, False, None, (), ())


class _Machine:
    """Mutable working copy of a `ReconState` for the duration of one call."""

    def __init__(self, state: ReconState, cfg: Config) -> None:
        self.auth = state.auth
        self.settled = state.settled
        self.deadline = state.deadline
        self.pending = list(state.pending)
        self.orphans = list(state.orphans)
        self.cfg = cfg
        self.emits: list[Emit] = []
        self.timers: list[int] = []

    def emit(self, outcome: str, auth: Auth | None, settle: Settle | None, at: int) -> None:
        self.emits.append(Emit("recon", records.recon_record(outcome, auth, settle, at)))

    def order(self, items: list[Settle]) -> list[Settle]:
        if self.cfg.flaw is Flaw.NO_TIEBREAK:
            return sorted(items, key=lambda e: e.event_time)
        return sorted(items, key=lambda e: (e.event_time, e.event_id))

    def match(self, auth: Auth, settle: Settle, at: int) -> None:
        outcome = "matched" if auth.amount_minor == settle.amount_minor else "amount_mismatch"
        self.emit(outcome, auth, settle, at)

    def process(self, event: Event) -> None:
        ts = event.event_time
        if isinstance(event, Auth):
            if self.auth is not None:
                self.emit("duplicate_auth", event, None, ts)
                return
            self.auth = event
            self.deadline = ts + self.cfg.settle_window_ms
            claimed = self.order(self.orphans)
            self.orphans = []
            self.settled = bool(claimed)
            for i, orphan in enumerate(claimed):
                if i == 0:
                    self.match(event, orphan, ts)
                else:
                    self.emit("extra_settlement", event, orphan, ts)
        elif self.auth is not None and not self.settled:
            self.match(self.auth, event, ts)
            self.settled = True
        elif self.auth is not None:
            self.emit("extra_settlement", self.auth, event, ts)
        else:
            self.orphans.append(event)

    def expire(self, ts: int) -> None:
        if self.auth is not None and self.deadline is not None and self.deadline <= ts:
            if not self.settled:
                self.emit("unsettled", self.auth, None, self.deadline)
            self.auth, self.settled, self.deadline = None, False, None
        window = self.cfg.settle_window_ms
        expired = [o for o in self.orphans if o.event_time + window <= ts]
        if expired:
            for orphan in self.order(expired):
                self.emit("orphan_settlement", None, orphan, orphan.event_time + window)
            self.orphans = [o for o in self.orphans if o.event_time + window > ts]

    def finish(self) -> ReconStep:
        state: ReconState | None = None
        if self.auth is not None or self.pending or self.orphans:
            state = ReconState(
                self.auth, self.settled, self.deadline, tuple(self.pending), tuple(self.orphans)
            )
        return ReconStep(state, tuple(self.emits), tuple(self.timers))


def on_event(state: ReconState | None, event: Event, watermark: int, cfg: Config) -> ReconStep:
    machine = _Machine(state if state is not None else _EMPTY, cfg)
    if event.event_time <= watermark:
        machine.emits.append(Emit("late", records.late_record(event, "behind_watermark")))
        return machine.finish()
    if cfg.flaw is Flaw.ARRIVAL_ORDER:
        machine.process(event)
    else:
        machine.pending.append(event)
        machine.timers.append(event.event_time)
    # The expiry timer (an auth's deadline, or a settlement's orphan expiry) is registered here,
    # never in on_timer: by the time a timer processes the event the watermark may already be
    # past the expiry (docs/design/0010). Expiring checks the state, so a spare timer is a no-op.
    machine.timers.append(event.event_time + cfg.settle_window_ms)
    return machine.finish()


def on_timer(state: ReconState | None, timestamp: int, watermark: int, cfg: Config) -> ReconStep:
    machine = _Machine(state if state is not None else _EMPTY, cfg)
    due = [e for e in machine.pending if e.event_time == timestamp]
    machine.pending = [e for e in machine.pending if e.event_time != timestamp]
    if cfg.flaw is Flaw.NO_TIEBREAK:
        due.sort(key=lambda e: e.event_time)
    else:
        due.sort(key=lambda e: (e.event_time, e.event_id))
    for event in due:
        machine.process(event)
    machine.expire(timestamp)
    return machine.finish()
