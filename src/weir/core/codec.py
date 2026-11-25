import json
from collections.abc import Mapping
from dataclasses import asdict

from weir.core.model import Auth, Event, Settle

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


def encode_event(event: Event) -> bytes:
    kind = "auth" if isinstance(event, Auth) else "settle"
    return canonical({"type": kind, "schema_version": SCHEMA_VERSION, **asdict(event)})


def decode_event(data: bytes) -> Event:
    obj = json.loads(data.decode("utf-8"))
    kind = obj.pop("type")
    del obj["schema_version"]
    if kind == "auth":
        return Auth(**obj)
    if kind == "settle":
        return Settle(**obj)
    raise ValueError(f"not an encoded event, type={kind!r}")
