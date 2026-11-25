import json

from weir.core.codec import canonical, decode_event, encode_event, wire
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Settle

CFG = Config()
AUTH = Auth("e1", "a1", "acct", "m1", 1250, "USD", 1_000, 2_000)
SETTLE = Settle("e2", "a1", "acct", 1250, "USD", 1_500, 2_500)


def test_canonical_is_sorted_compact_utf8() -> None:
    assert canonical({"b": 1, "a": "é"}) == '{"a":"é","b":1}'.encode()


def test_wire_omits_arrival_time() -> None:
    assert "arrival_time" not in wire(AUTH)
    assert wire(SETTLE)["type"] == "settle"
    assert wire(SETTLE)["schema_version"] == 1


def test_wire_round_trip() -> None:
    for event in (AUTH, SETTLE):
        assert decode(canonical(wire(event)), event.arrival_time, CFG) == event


def test_event_codec_round_trip() -> None:
    for event in (AUTH, SETTLE):
        data = encode_event(event)
        assert decode_event(data) == event
        assert data.decode().startswith("{") and '"arrival_time"' in data.decode()
        assert canonical(json.loads(data)) == data
