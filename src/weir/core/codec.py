import json
from collections.abc import Mapping
from dataclasses import asdict
from typing import TYPE_CHECKING, Any

from weir.core.model import Auth, Event, Settle

if TYPE_CHECKING:
    from weir.core.account import AccountState
    from weir.core.recon import ReconState

SCHEMA_VERSION = 1


def canonical(obj: Mapping[str, object]) -> bytes:
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode(
        "utf-8"
    )


def wire(event: Event) -> dict[str, object]:
    fields = asdict(event)
    del fields["arrival_time"]
    kind = "auth" if isinstance(event, Auth) else "settle"
    return {"type": kind, "schema_version": SCHEMA_VERSION, **fields}


def _event_obj(event: Event) -> dict[str, object]:
    kind = "auth" if isinstance(event, Auth) else "settle"
    return {"type": kind, "schema_version": SCHEMA_VERSION, **asdict(event)}


def _event_from_obj(obj: dict[str, Any]) -> Event:
    fields = dict(obj)
    kind = fields.pop("type")
    del fields["schema_version"]
    if kind == "auth":
        return Auth(**fields)
    if kind == "settle":
        return Settle(**fields)
    raise ValueError(f"not an encoded event, type={kind!r}")


def encode_event(event: Event) -> bytes:
    return canonical(_event_obj(event))


def decode_event(data: bytes) -> Event:
    return _event_from_obj(json.loads(data.decode("utf-8")))


def _settle_from_obj(obj: dict[str, Any]) -> Settle:
    event = _event_from_obj(obj)
    if not isinstance(event, Settle):
        raise ValueError("expected an encoded settlement")
    return event


def _auth_from_obj(obj: dict[str, Any]) -> Auth:
    event = _event_from_obj(obj)
    if not isinstance(event, Auth):
        raise ValueError("expected an encoded authorization")
    return event


def encode_account(s: "AccountState") -> bytes:
    return canonical(
        {
            "seen": [list(pair) for pair in s.seen],
            "pending": [_event_obj(e) for e in s.pending],
            "history": [list(entry) for entry in s.history],
        }
    )


def decode_account(b: bytes) -> "AccountState":
    from weir.core.account import AccountState

    obj = json.loads(b.decode("utf-8"))
    return AccountState(
        seen=tuple((str(i), int(t)) for i, t in obj["seen"]),
        pending=tuple(_event_from_obj(e) for e in obj["pending"]),
        history=tuple((int(t), str(i), int(a), str(m)) for t, i, a, m in obj["history"]),
    )


def encode_recon(s: "ReconState") -> bytes:
    return canonical(
        {
            "auth": None if s.auth is None else _event_obj(s.auth),
            "settled": s.settled,
            "deadline": s.deadline,
            "pending": [_event_obj(e) for e in s.pending],
            "orphans": [_event_obj(o) for o in s.orphans],
        }
    )


def decode_recon(b: bytes) -> "ReconState":
    from weir.core.recon import ReconState

    obj = json.loads(b.decode("utf-8"))
    return ReconState(
        auth=None if obj["auth"] is None else _auth_from_obj(obj["auth"]),
        settled=bool(obj["settled"]),
        deadline=obj["deadline"],
        pending=tuple(_event_from_obj(e) for e in obj["pending"]),
        orphans=tuple(_settle_from_obj(o) for o in obj["orphans"]),
    )
