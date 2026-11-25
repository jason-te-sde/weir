import base64

from weir.core.codec import canonical, wire
from weir.core.features import Features
from weir.core.model import Auth, Event, Rejected, Settle


def decision_record(auth: Auth, f: Features, rules: tuple[str, ...], decision: str) -> bytes:
    return canonical(
        {
            "account_id": auth.account_id,
            "auth_id": auth.auth_id,
            "event_id": auth.event_id,
            "event_time": auth.event_time,
            "amount_minor": auth.amount_minor,
            "merchant_id": auth.merchant_id,
            "features": {
                "count_1h": f.count_1h,
                "sum_1h": f.sum_1h,
                "count_24h": f.count_24h,
                "sum_24h": f.sum_24h,
                "merchants_1h": f.merchants_1h,
                "ms_since_prev": f.ms_since_prev,
            },
            "rules": list(rules),
            "decision": decision,
        }
    )


def recon_record(outcome: str, auth: Auth | None, settle: Settle | None, event_time: int) -> bytes:
    anchor = auth if auth is not None else settle
    if anchor is None:
        raise ValueError(f"recon outcome {outcome!r} needs an auth or a settlement")
    return canonical(
        {
            "auth_id": anchor.auth_id,
            "account_id": anchor.account_id,
            "outcome": outcome,
            "auth_event_id": None if auth is None else auth.event_id,
            "settle_event_id": None if settle is None else settle.event_id,
            "auth_amount_minor": None if auth is None else auth.amount_minor,
            "settle_amount_minor": None if settle is None else settle.amount_minor,
            "event_time": event_time,
        }
    )


def late_record(event: Event, reason: str) -> bytes:
    if reason not in ("late", "behind_watermark"):
        raise ValueError(f"late reason {reason!r} is not 'late' or 'behind_watermark'")
    return canonical({"reason": reason, "arrival_time": event.arrival_time, "event": wire(event)})


def dlq_record(rejected: Rejected) -> bytes:
    raw: str | None
    encoding: str | None
    if rejected.raw is None:
        raw, encoding = None, None
    else:
        try:
            raw, encoding = rejected.raw.decode("utf-8"), "utf8"
        except UnicodeDecodeError:
            raw, encoding = base64.b64encode(rejected.raw).decode("ascii"), "base64"
    return canonical(
        {
            "reason": rejected.reason,
            "arrival_time": rejected.arrival_time,
            "raw": raw,
            "raw_encoding": encoding,
        }
    )


def duplicate_record(event: Event) -> bytes:
    return canonical(
        {
            "reason": "duplicate",
            "arrival_time": event.arrival_time,
            "raw": canonical(wire(event)).decode("utf-8"),
            "raw_encoding": "canonical",
        }
    )
