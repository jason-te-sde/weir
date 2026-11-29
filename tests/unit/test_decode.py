import json

import pytest
from hypothesis import given
from hypothesis import strategies as st

from weir.core.codec import canonical, decode_event, encode_event, wire
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Heartbeat, Rejected, Settle

CFG = Config()
DELETE = object()
GOOD_AUTH: dict[str, object] = {
    "type": "auth",
    "schema_version": 1,
    "event_id": "e1",
    "auth_id": "a1",
    "account_id": "acct",
    "merchant_id": "m1",
    "amount_minor": 1250,
    "currency": "USD",
    "event_time": 1_000,
}


def patched(base: dict[str, object], patch: dict[str, object]) -> bytes:
    obj = dict(base)
    for key, value in patch.items():
        if value is DELETE:
            obj.pop(key, None)
        else:
            obj[key] = value
    return json.dumps(obj).encode()


@pytest.mark.parametrize(
    "raw, reason",
    [
        (None, "null_value"),
        (b"\xff\xfe", "not_utf8"),
        (b"", "malformed_json"),
        (b'{"a": NaN}', "malformed_json"),
        (b'{"a": Infinity}', "malformed_json"),
        (b'{"type": "auth", "type": "auth"}', "malformed_json"),
        (b'{"x": {"k": 1, "k": 2}}', "malformed_json"),
        (b"[]", "not_an_object"),
        (b'{"schema_version": 1}', "unknown_type"),
        (b'{"type": "refund", "schema_version": 1}', "unknown_type"),
        (b'{"type": "auth"}', "unsupported_schema_version"),
        (b'{"type": "auth", "schema_version": 2}', "unsupported_schema_version"),
        (b'{"type": "auth", "schema_version": true}', "unsupported_schema_version"),
        (b'{"type": "heartbeat", "schema_version": true}', "unsupported_schema_version"),
    ],
)
def test_early_rejections(raw: bytes | None, reason: str) -> None:
    assert decode(raw, 2_000, CFG) == Rejected(reason, 2_000, raw)


@pytest.mark.parametrize(
    "patch, reason",
    [
        ({"merchant_id": DELETE}, "missing_field"),
        ({"account_id": ""}, "wrong_type"),
        ({"account_id": 5}, "wrong_type"),
        ({"amount_minor": True}, "wrong_type"),
        ({"amount_minor": 1.0}, "wrong_type"),
        ({"event_time": -1}, "wrong_type"),
        ({"event_time": True}, "wrong_type"),
        ({"event_time": 1.5}, "wrong_type"),
        ({"amount_minor": 0}, "bad_amount"),
        ({"amount_minor": 1_000_000_001}, "bad_amount"),
        ({"currency": "EUR"}, "unsupported_currency"),
        ({"event_time": 2_000 + 300_001}, "implausible_event_time"),
    ],
)
def test_field_rejections(patch: dict[str, object], reason: str) -> None:
    raw = patched(GOOD_AUTH, patch)
    assert decode(raw, 2_000, CFG) == Rejected(reason, 2_000, raw)


@pytest.mark.parametrize("field", ["event_id", "merchant_id", "currency"])
def test_lone_surrogate_in_string_field_is_rejected(field: str) -> None:
    raw = patched(GOOD_AUTH, {field: "\ud800"})
    assert decode(raw, 2_000, CFG) == Rejected("wrong_type", 2_000, raw)


def test_good_auth_decodes() -> None:
    raw = patched(GOOD_AUTH, {})
    assert decode(raw, 2_000, CFG) == Auth("e1", "a1", "acct", "m1", 1250, "USD", 1_000, 2_000)


def test_boundaries_accepted() -> None:
    raw = patched(
        GOOD_AUTH,
        {"amount_minor": 1_000_000_000, "event_time": 2_000 + 300_000, "note": "ignored"},
    )
    assert decode(raw, 2_000, CFG) == Auth(
        "e1", "a1", "acct", "m1", 1_000_000_000, "USD", 302_000, 2_000
    )


def test_heartbeat_needs_only_type_and_version() -> None:
    assert decode(b'{"type":"heartbeat","schema_version":1}', 7, CFG) == Heartbeat(7)


def test_settle_does_not_need_merchant() -> None:
    raw = patched({**GOOD_AUTH, "type": "settle"}, {"merchant_id": DELETE})
    assert decode(raw, 2_000, CFG) == Settle("e1", "a1", "acct", 1250, "USD", 1_000, 2_000)


def test_settle_missing_account_is_rejected() -> None:
    raw = patched({**GOOD_AUTH, "type": "settle"}, {"account_id": DELETE})
    assert decode(raw, 2_000, CFG) == Rejected("missing_field", 2_000, raw)


@given(st.binary(max_size=256))
def test_decode_never_raises(raw: bytes) -> None:
    result = decode(raw, 0, CFG)
    assert isinstance(result, Auth | Settle | Heartbeat | Rejected)
    if isinstance(result, Auth | Settle):
        canonical(wire(result))
        encode_event(result)


@given(st.text(max_size=8))
def test_accepted_events_always_encode(text: str) -> None:
    raw = json.dumps({**GOOD_AUTH, "event_id": text}).encode()
    result = decode(raw, 2_000, CFG)
    if isinstance(result, Auth):
        assert decode_event(encode_event(result)) == result
        canonical(wire(result))
