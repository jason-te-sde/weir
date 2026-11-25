import json
from typing import Any

from weir.core.config import Config
from weir.core.model import Auth, Heartbeat, Rejected, Settle

_STRING_FIELDS = ("event_id", "auth_id", "account_id", "currency")


def _pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    obj: dict[str, Any] = {}
    for key, value in pairs:
        if key in obj:
            raise ValueError(f"duplicate key {key!r}")
        obj[key] = value
    return obj


def _refuse_constant(name: str) -> Any:
    raise ValueError(f"non-finite number {name}")


def _is_text(value: object) -> bool:
    if not isinstance(value, str) or not value:
        return False
    try:
        value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return True


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def decode(
    raw: bytes | None, arrival_time: int, cfg: Config
) -> Auth | Settle | Heartbeat | Rejected:
    def reject(reason: str) -> Rejected:
        return Rejected(reason, arrival_time, raw)

    if raw is None:
        return reject("null_value")
    try:
        text = raw.decode("utf-8")
    except UnicodeDecodeError:
        return reject("not_utf8")
    try:
        obj = json.loads(text, object_pairs_hook=_pairs, parse_constant=_refuse_constant)
    except (ValueError, RecursionError):
        return reject("malformed_json")
    if not isinstance(obj, dict):
        return reject("not_an_object")

    kind = obj.get("type")
    if kind not in ("auth", "settle", "heartbeat"):
        return reject("unknown_type")
    version = obj.get("schema_version")
    if not _is_int(version) or version != cfg.schema_version:
        return reject("unsupported_schema_version")
    if kind == "heartbeat":
        return Heartbeat(arrival_time)

    strings = _STRING_FIELDS + (("merchant_id",) if kind == "auth" else ())
    required = (*strings, "amount_minor", "event_time")
    if any(name not in obj for name in required):
        return reject("missing_field")
    if not all(_is_text(obj[name]) for name in strings):
        return reject("wrong_type")
    if not (_is_int(obj["amount_minor"]) and _is_int(obj["event_time"])):
        return reject("wrong_type")
    amount: int = obj["amount_minor"]
    event_time: int = obj["event_time"]
    if event_time < 0:
        return reject("wrong_type")
    if amount <= 0 or amount > cfg.max_amount_minor:
        return reject("bad_amount")
    if obj["currency"] != cfg.currency:
        return reject("unsupported_currency")
    if event_time > arrival_time + cfg.future_skew_ms:
        return reject("implausible_event_time")

    if kind == "auth":
        return Auth(
            obj["event_id"],
            obj["auth_id"],
            obj["account_id"],
            obj["merchant_id"],
            amount,
            obj["currency"],
            event_time,
            arrival_time,
        )
    return Settle(
        obj["event_id"],
        obj["auth_id"],
        obj["account_id"],
        amount,
        obj["currency"],
        event_time,
        arrival_time,
    )
