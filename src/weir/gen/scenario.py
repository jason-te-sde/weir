import random
import time
from dataclasses import dataclass, replace

from weir.core.codec import canonical, wire
from weir.core.config import Config
from weir.core.model import Auth, ProducedRecord, Settle
from weir.gen.ingest import partition_for

_MAX_LATE_LAG_MS = 7_200_000
_KAFKA_FUTURE_LIMIT_MS = 3_600_000
_HOUR = 3_600_000
_DAY = 86_400_000
_HOT_AUTHS = 2_000
_REJECTED_PER_REASON = 6


@dataclass(frozen=True)
class ScenarioSpec:
    seed: int
    accounts: int = 400
    merchants: int = 120
    duration_ms: int = 21_600_000
    partitions: int = 4
    base_arrival_ms: int = 1_767_225_600_000
    heartbeat_every_ms: int = 60_000
    # False leaves only the normal disorder: no late events, duplicates, ghost settlements,
    # scripted cases or rejected records.
    anomalies: bool = True
    auths_per_account: tuple[int, int] = (10, 100)


@dataclass(frozen=True)
class _Item:
    partition: int
    arrival: int
    seq: int
    value: bytes


class _Builder:
    def __init__(self, spec: ScenarioSpec, cfg: Config) -> None:
        self.spec = spec
        self.cfg = cfg
        self.rng = random.Random(spec.seed)
        self.items: list[_Item] = []
        self.next_id = 0
        self.max_event_time = 0

    def new_id(self) -> int:
        self.next_id += 1
        return self.next_id

    def merchant(self, index: int) -> str:
        return f"m-{index % self.spec.merchants:03d}"

    def lag(self, late: bool) -> int:
        lateness = self.cfg.allowed_lateness_ms
        if late:
            return self.rng.randint(lateness + 1, _MAX_LATE_LAG_MS)
        return self.rng.randint(0, lateness)

    def anomaly(self, probability: float) -> bool:
        """Roll for an anomaly; the roll is always drawn, so seeded scenarios keep their bytes."""
        roll = self.rng.random()
        return self.spec.anomalies and roll < probability

    def push(self, partition: int, arrival: int, value: bytes) -> None:
        self.items.append(_Item(partition, arrival, len(self.items), value))

    def add_event(self, event: Auth | Settle) -> None:
        self.max_event_time = max(self.max_event_time, event.event_time)
        partition = partition_for(event.account_id, self.spec.partitions)
        self.push(partition, event.arrival_time, canonical(wire(event)))

    def auth(
        self,
        account_id: str,
        merchant_id: str,
        amount: int,
        event_time: int,
        *,
        late: bool = False,
        arrival: int | None = None,
        event_id: str | None = None,
        auth_id: str | None = None,
    ) -> Auth:
        n = self.new_id()
        event = Auth(
            event_id or f"evt-{n:07d}",
            auth_id or f"pay-{n:07d}",
            account_id,
            merchant_id,
            amount,
            self.cfg.currency,
            event_time,
            event_time + self.lag(late) if arrival is None else arrival,
        )
        self.add_event(event)
        return event

    def settle(self, auth: Auth, amount: int, event_time: int, *, late: bool = False) -> Settle:
        n = self.new_id()
        event = Settle(
            f"evt-{n:07d}",
            auth.auth_id,
            auth.account_id,
            amount,
            self.cfg.currency,
            event_time,
            event_time + self.lag(late),
        )
        self.add_event(event)
        return event

    def duplicate(self, original: Auth | Settle, *, conflicting: bool = False) -> None:
        arrival = original.arrival_time + self.rng.randint(1, 120_000)
        copy = replace(original, arrival_time=arrival)
        if conflicting:
            copy = replace(copy, amount_minor=original.amount_minor + self.rng.randint(1, 500))
        self.add_event(copy)

    def amount(self) -> int:
        return max(100, min(400_000, int(self.rng.lognormvariate(8.0, 0.8))))

    def settle_gap(self) -> int:
        window = self.cfg.settle_window_ms
        if self.rng.random() < 0.05:
            return self.rng.randint(1_000, max(1_000, window - 1))
        return self.rng.randint(1_000, min(1_800_000, max(1_000, window - 1)))

    def settlements(self, auth: Auth) -> None:
        rng = self.rng
        roll = rng.random()
        if roll >= 0.82:
            return
        if roll < 0.70:
            amount = auth.amount_minor
        elif roll < 0.78:
            amount = auth.amount_minor + rng.choice((-1, 1, 250, 1_000))
            amount = max(1, amount)
        else:
            amount = auth.amount_minor
        if rng.random() < 0.03:
            when = auth.event_time - rng.randint(1, 30_000)
        else:
            when = auth.event_time + self.settle_gap()
        first = self.settle(auth, amount, when, late=self.anomaly(0.02))
        if roll >= 0.78:
            self.settle(auth, amount, when + rng.randint(1, 600_000))
        if self.anomaly(0.01):
            self.duplicate(first)

    def regular_accounts(self) -> None:
        rng = self.rng
        spec = self.spec
        for i in range(spec.accounts):
            account_id = f"acct-{i:04d}"
            favourites = [self.merchant(rng.randrange(spec.merchants)) for _ in range(3)]
            for _ in range(rng.randint(*spec.auths_per_account)):
                when = spec.base_arrival_ms + rng.randrange(spec.duration_ms)
                merchant = (
                    rng.choice(favourites)
                    if rng.random() < 0.9
                    else self.merchant(rng.randrange(spec.merchants))
                )
                auth = self.auth(
                    account_id, merchant, self.amount(), when, late=self.anomaly(0.015)
                )
                self.settlements(auth)
                roll = rng.random()
                if self.spec.anomalies and roll < 0.01:
                    self.duplicate(auth)
                elif self.spec.anomalies and roll < 0.013:
                    self.duplicate(auth, conflicting=True)
            if self.anomaly(0.5):
                # A settlement whose authorization never existed.
                n = self.new_id()
                ghost = Auth(
                    f"ghost-{n}",
                    f"pay-ghost-{n:07d}",
                    account_id,
                    favourites[0],
                    1_000,
                    self.cfg.currency,
                    0,
                    0,
                )
                when = spec.base_arrival_ms + rng.randrange(spec.duration_ms)
                self.settle(ghost, self.amount(), when)

    def scripted(self) -> None:
        if not self.spec.anomalies:
            return
        base = self.spec.base_arrival_ms
        rng = self.rng

        # Two auths of one account at the same event time, written in descending event_id order.
        low, high = self.new_id(), self.new_id()
        when = base + 1_000_000
        for n, arrival in ((high, when + 100), (low, when + 200)):
            self.auth(
                "acct-tie",
                self.merchant(1),
                2_000,
                when,
                arrival=arrival,
                event_id=f"evt-{n:07d}",
                auth_id=f"pay-{n:07d}",
            )

        # Auth pairs exactly one hour and exactly one day apart.
        start = base + 2_000_000
        self.auth("acct-1h", self.merchant(2), 1_500, start)
        self.auth("acct-1h", self.merchant(2), 1_500, start + _HOUR)
        self.auth("acct-24h", self.merchant(3), 1_500, start)
        self.auth("acct-24h", self.merchant(3), 1_500, start + _DAY)

        # Amount spike alone (review) and the hard cap (decline).
        start = base + 4_000_000
        for k in range(4):
            self.auth("acct-spike", self.merchant(4), 1_000, start + k * 60_000)
        self.auth("acct-spike", self.merchant(4), 20_000, start + 300_000)
        self.auth("acct-cap", self.merchant(5), 600_000, start)

        # Late events, a late settlement and duplicates of late and on-time events.
        start = base + 5_000_000
        late_auth = self.auth("acct-late", self.merchant(6), 3_000, start, late=True)
        self.settle(late_auth, 3_000, start + 60_000)
        self.duplicate(late_auth)
        on_time = self.auth("acct-late", self.merchant(6), 3_100, start + 120_000)
        self.settle(on_time, 3_100, start + 180_000, late=True)
        self.duplicate(on_time)
        self.duplicate(on_time, conflicting=True)
        settled = self.auth("acct-late", self.merchant(6), 3_200, start + 240_000)
        first = self.settle(settled, 3_200, start + 300_000)
        self.duplicate(first)
        self.settle(settled, 3_200, start + 360_000)

        # The hot account: card testing, 2,000 auths inside one hour.
        hot_start = base + 2 * _HOUR
        offsets = rng.sample(range(_HOUR), _HOT_AUTHS)
        hot_merchants = [self.merchant(rng.randrange(self.spec.merchants)) for _ in range(12)]
        for offset in offsets:
            auth = self.auth(
                "acct-hot", rng.choice(hot_merchants), rng.randint(100, 3_000), hot_start + offset
            )
            if rng.random() < 0.2:
                self.settle(auth, auth.amount_minor, auth.event_time + self.settle_gap())

    def rejected(self) -> None:
        if not self.spec.anomalies:
            return
        rng = self.rng
        spec = self.spec
        skew = self.cfg.future_skew_ms
        for reason in _REJECT_REASONS:
            for _ in range(_REJECTED_PER_REASON):
                arrival = spec.base_arrival_ms + rng.randrange(spec.duration_ms)
                n = self.new_id()
                good = {
                    "type": "auth",
                    "schema_version": self.cfg.schema_version,
                    "event_id": f"evt-{n:07d}",
                    "auth_id": f"pay-{n:07d}",
                    "account_id": f"acct-{rng.randrange(spec.accounts):04d}",
                    "merchant_id": self.merchant(rng.randrange(spec.merchants)),
                    "amount_minor": 1_000,
                    "currency": self.cfg.currency,
                    "event_time": arrival - rng.randint(0, self.cfg.allowed_lateness_ms),
                }
                value = _reject_value(reason, good, arrival, skew)
                self.push(rng.randrange(spec.partitions), arrival, value)


_REJECT_REASONS = (
    "not_utf8",
    "malformed_json",
    "empty",
    "not_an_object",
    "unknown_type",
    "unsupported_schema_version",
    "missing_field",
    "wrong_type",
    "bad_amount",
    "unsupported_currency",
    "implausible_event_time",
)


def _reject_value(reason: str, good: dict[str, object], arrival: int, skew: int) -> bytes:
    bad = dict(good)
    if reason == "not_utf8":
        return b"\xff\xfe" + canonical(good)[:20]
    if reason == "malformed_json":
        return canonical(good)[:-1]
    if reason == "empty":
        return b""
    if reason == "not_an_object":
        return b'["not","an","object"]'
    if reason == "unknown_type":
        bad["type"] = "refund"
    elif reason == "unsupported_schema_version":
        bad["schema_version"] = 2
    elif reason == "missing_field":
        del bad["merchant_id"]
    elif reason == "wrong_type":
        bad["amount_minor"] = "1000"
    elif reason == "bad_amount":
        bad["amount_minor"] = 0
    elif reason == "unsupported_currency":
        bad["currency"] = "EUR"
    elif reason == "implausible_event_time":
        bad["event_time"] = arrival + skew + 1
    else:
        raise ValueError(f"unknown rejection reason {reason!r}")
    return canonical(bad)


def generate(
    spec: ScenarioSpec, cfg: Config, now_ms: int | None = None
) -> tuple[ProducedRecord, ...]:
    """A seeded, byte-for-byte reproducible mix of events, anomalies and heartbeats."""
    if now_ms is None:
        now_ms = time.time_ns() // 1_000_000
    builder = _Builder(spec, cfg)
    builder.regular_accounts()
    builder.scripted()
    builder.rejected()

    last_data = max(item.arrival for item in builder.items)
    flush = (
        builder.max_event_time
        + max(cfg.long_window_ms, cfg.dedup_horizon_ms)
        + cfg.cleanup_grid_ms
        + cfg.settle_window_ms
        + cfg.allowed_lateness_ms
        + 2
    )
    if flush > now_ms + _KAFKA_FUTURE_LIMIT_MS:
        raise ValueError(
            f"final flush heartbeat at {flush} is more than {_KAFKA_FUTURE_LIMIT_MS} ms ahead of "
            f"now ({now_ms}); Kafka would reject it via log.message.timestamp.after.max.ms, "
            f"so shorten the scenario or the windows"
        )

    beat = canonical({"type": "heartbeat", "schema_version": cfg.schema_version})
    for partition in range(spec.partitions):
        t = spec.base_arrival_ms + spec.heartbeat_every_ms
        while t <= last_data:
            builder.push(partition, t, beat)
            t += spec.heartbeat_every_ms
        builder.push(partition, flush, beat)

    ordered = sorted(builder.items, key=lambda i: (i.partition, i.arrival, i.seq))
    offsets = [0] * spec.partitions
    out: list[ProducedRecord] = []
    for item in ordered:
        out.append(
            ProducedRecord(item.partition, offsets[item.partition], item.arrival, item.value)
        )
        offsets[item.partition] += 1
    return tuple(out)
