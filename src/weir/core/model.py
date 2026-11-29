from dataclasses import dataclass


@dataclass(frozen=True)
class Auth:
    event_id: str
    auth_id: str
    account_id: str
    merchant_id: str
    amount_minor: int
    currency: str
    event_time: int
    arrival_time: int


@dataclass(frozen=True)
class Settle:
    event_id: str
    auth_id: str
    account_id: str
    amount_minor: int
    currency: str
    event_time: int
    arrival_time: int


@dataclass(frozen=True)
class Heartbeat:
    arrival_time: int


@dataclass(frozen=True)
class Rejected:
    reason: str
    arrival_time: int
    raw: bytes | None


@dataclass(frozen=True)
class ProducedRecord:
    partition: int
    offset: int
    arrival_time: int
    value: bytes | None


Event = Auth | Settle
