"""Minimal single-process drivers for the state machines, used only by tests."""

import heapq
import json
from collections.abc import Iterable
from dataclasses import dataclass, field

from weir.core import account, recon
from weir.core.config import Config
from weir.core.model import Auth, Event, Settle
from weir.core.step import Emit

NO_WATERMARK = -(2**63)


@dataclass
class Run:
    emits: list[Emit] = field(default_factory=list)
    forwards: list[Event] = field(default_factory=list)
    timers: set[tuple[str, int]] = field(default_factory=set)  # every (key, timestamp) registered

    def payloads(self, topic: str) -> list[bytes]:
        return [e.payload for e in self.emits if e.topic == topic]

    def records(self, topic: str) -> list[dict[str, object]]:
        return [json.loads(p) for p in self.payloads(topic)]


class _Timers:
    """Pending (timestamp, key) timers, deduplicated as Flink does, popped in ascending order."""

    def __init__(self) -> None:
        self._heap: list[tuple[int, str]] = []
        self._pending: set[tuple[int, str]] = set()

    def add(self, key: str, timestamps: Iterable[int]) -> None:
        for timestamp in timestamps:
            if (timestamp, key) not in self._pending:
                self._pending.add((timestamp, key))
                heapq.heappush(self._heap, (timestamp, key))

    def __bool__(self) -> bool:
        return bool(self._heap)

    def first(self) -> int:
        return self._heap[0][0]

    def pop(self) -> tuple[int, str]:
        item = heapq.heappop(self._heap)
        self._pending.discard(item)
        return item


def run_accounts(events: Iterable[Event], cfg: Config, watermark: int = NO_WATERMARK) -> Run:
    """Feed every event in arrival order, then fire all timers in ascending order."""
    run = Run()
    states: dict[str, account.AccountState | None] = {}
    timers = _Timers()
    for event in events:
        key = event.account_id
        step = account.on_event(states.get(key), event, watermark, cfg)
        states[key] = step.state
        run.emits.extend(step.emits)
        run.forwards.extend(step.forwards)
        timers.add(key, step.timers)
        run.timers.update((key, t) for t in step.timers)
    while timers:
        ts, key = timers.pop()
        step = account.on_timer(states.get(key), ts, max(watermark, ts), cfg)
        assert step.timers == (), "on_timer registered a timer (docs/design/0010)"
        states[key] = step.state
        run.emits.extend(step.emits)
        run.forwards.extend(step.forwards)
        timers.add(key, step.timers)
    assert all(state is None for state in states.values()), "state leaked after all timers fired"
    return run


def run_accounts_live(events: Iterable[Event], cfg: Config) -> Run:
    """Feed every event in arrival order under a watermark that moves with the arrivals.

    As in the job, an event is processed under the watermark of the events before it, and the
    watermark it brings (the highest arrival time so far, minus the allowed lateness and 1 ms)
    then fires every timer at or behind it before the next event. What is left fires at the end.
    """
    run = Run()
    states: dict[str, account.AccountState | None] = {}
    timers = _Timers()
    watermark = NO_WATERMARK

    def fire(limit: int) -> None:
        while timers and timers.first() <= limit:
            ts, key = timers.pop()
            step = account.on_timer(states.get(key), ts, max(watermark, ts), cfg)
            assert step.timers == (), "on_timer registered a timer (docs/design/0010)"
            states[key] = step.state
            run.emits.extend(step.emits)
            run.forwards.extend(step.forwards)

    for event in sorted(events, key=lambda e: e.arrival_time):
        key = event.account_id
        step = account.on_event(states.get(key), event, watermark, cfg)
        states[key] = step.state
        run.emits.extend(step.emits)
        run.forwards.extend(step.forwards)
        timers.add(key, step.timers)
        run.timers.update((key, t) for t in step.timers)
        watermark = max(watermark, event.arrival_time - cfg.allowed_lateness_ms - 1)
        fire(watermark)
    fire(2**63 - 1)
    assert all(state is None for state in states.values()), "state leaked after all timers fired"
    return run


def run_recon(events: Iterable[Event], cfg: Config, watermark: int = NO_WATERMARK) -> Run:
    run = Run()
    states: dict[str, recon.ReconState | None] = {}
    timers = _Timers()
    for event in events:
        key = event.auth_id
        step = recon.on_event(states.get(key), event, watermark, cfg)
        states[key] = step.state
        run.emits.extend(step.emits)
        timers.add(key, step.timers)
        run.timers.update((key, t) for t in step.timers)
    while timers:
        ts, key = timers.pop()
        step = recon.on_timer(states.get(key), ts, max(watermark, ts), cfg)
        assert step.timers == (), "on_timer registered a timer (docs/design/0010)"
        states[key] = step.state
        run.emits.extend(step.emits)
        timers.add(key, step.timers)
    assert all(state is None for state in states.values()), "state leaked after all timers fired"
    return run


def auth(
    event_id: str,
    event_time: int,
    amount: int = 1000,
    merchant: str = "m1",
    account_id: str = "acct",
    auth_id: str | None = None,
    arrival: int | None = None,
) -> Auth:
    return Auth(
        event_id,
        auth_id or f"auth-{event_id}",
        account_id,
        merchant,
        amount,
        "USD",
        event_time,
        event_time if arrival is None else arrival,
    )


def settle(
    event_id: str,
    auth_id: str,
    event_time: int,
    amount: int = 1000,
    account_id: str = "acct",
    arrival: int | None = None,
) -> Settle:
    return Settle(
        event_id,
        auth_id,
        account_id,
        amount,
        "USD",
        event_time,
        event_time if arrival is None else arrival,
    )
