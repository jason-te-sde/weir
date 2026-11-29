import base64
import json

from tests.drivers import auth, settle
from weir.core import records
from weir.core.codec import canonical, wire
from weir.core.features import Features
from weir.core.model import Rejected

F = Features(1, 10, 2, 30, 1, None)


def test_decision_record_keys() -> None:
    a = auth("e", 5, amount=77)
    obj = json.loads(records.decision_record(a, F, ("velocity",), "review"))
    assert sorted(obj) == sorted(
        [
            "account_id", "auth_id", "event_id", "event_time", "amount_minor",
            "merchant_id", "features", "rules", "decision",
        ]
    )  # fmt: skip
    assert obj["features"] == {
        "count_1h": 1, "sum_1h": 10, "count_24h": 2, "sum_24h": 30,
        "merchants_1h": 1, "ms_since_prev": None,
    }  # fmt: skip
    assert obj["rules"] == ["velocity"] and obj["decision"] == "review"


def test_recon_record_absent_sides_are_null() -> None:
    a, s = auth("a", 5, auth_id="x"), settle("s", "x", 6, account_id="other")
    only_settle = json.loads(records.recon_record("orphan_settlement", None, s, 9))
    assert only_settle["account_id"] == "other"
    assert only_settle["auth_event_id"] is None and only_settle["auth_amount_minor"] is None
    only_auth = json.loads(records.recon_record("unsettled", a, None, 9))
    assert only_auth["account_id"] == "acct" and only_auth["settle_event_id"] is None
    both = json.loads(records.recon_record("matched", a, s, 9))
    assert both["account_id"] == "acct" and both["settle_amount_minor"] == 1000


def test_late_record_embeds_wire_event() -> None:
    a = auth("e", 5, arrival=8)
    assert records.late_record(a, "late") == canonical(
        {"reason": "late", "arrival_time": 8, "event": wire(a)}
    )


def test_dlq_record_encodings() -> None:
    text = json.loads(records.dlq_record(Rejected("malformed_json", 3, "{é".encode())))
    assert text == {
        "reason": "malformed_json",
        "arrival_time": 3,
        "raw": "{é",
        "raw_encoding": "utf8",
    }
    binary = json.loads(records.dlq_record(Rejected("not_utf8", 3, b"\xff\xfe")))
    assert binary["raw_encoding"] == "base64"
    assert base64.b64decode(binary["raw"]) == b"\xff\xfe"
    null = json.loads(records.dlq_record(Rejected("null_value", 3, None)))
    assert null["raw"] is None and null["raw_encoding"] is None


def test_duplicate_record_carries_canonical_text() -> None:
    a = auth("e", 5, arrival=8)
    obj = json.loads(records.duplicate_record(a))
    assert obj["reason"] == "duplicate" and obj["arrival_time"] == 8
    assert obj["raw_encoding"] == "canonical"
    assert obj["raw"] == canonical(wire(a)).decode()
