"""Compare the stream's outputs with the batch recomputation.

Excluding late events the two must be equal. Including them, every difference must be
explained by a late event: a late event is the only thing the stream ignores and the batch
(run with `exclude_late=False`) does not.
"""

import json
from bisect import bisect_left
from collections import Counter, defaultdict
from collections.abc import Sequence
from typing import Any

from weir.core.config import Config
from weir.reference.runtime import Outputs


def mismatches(left: Sequence[bytes], right: Sequence[bytes]) -> int:
    """Records that are not matched one-for-one: the size of the multiset symmetric difference."""
    a, b = Counter(left), Counter(right)
    return sum(((a - b) + (b - a)).values())


def _only(left: Sequence[bytes], right: Sequence[bytes]) -> list[bytes]:
    return list((Counter(left) - Counter(right)).elements())


def _tally(differing: int, explained: int) -> dict[str, int]:
    return {"differing": differing, "explained": explained, "unexplained": differing - explained}


def _explain_decisions(
    stream: Sequence[bytes],
    batch: Sequence[bytes],
    late_events: list[dict[str, Any]],
    cfg: Config,
) -> dict[str, int]:
    stream_by_id = {json.loads(r)["event_id"]: r for r in stream}
    batch_by_id = {json.loads(r)["event_id"]: r for r in batch}
    late_ids = {e["event_id"] for e in late_events}

    # Per account, the late auths in (event_time, event_id) order.
    late_auths: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for event in late_events:
        if event["type"] == "auth":
            late_auths[event["account_id"]].append((event["event_time"], event["event_id"]))
    for entries in late_auths.values():
        entries.sort()

    def explained_by_late_auth(doc: dict[str, Any]) -> bool:
        entries = late_auths.get(doc["account_id"], [])
        before = bisect_left(entries, (doc["event_time"], doc["event_id"]))
        # The nearest preceding late auth has the largest event time of those that precede.
        return before > 0 and entries[before - 1][0] > doc["event_time"] - cfg.long_window_ms

    differing = explained = 0
    for event_id, raw in batch_by_id.items():
        if event_id not in stream_by_id:
            differing += 1
            explained += event_id in late_ids
        elif stream_by_id[event_id] != raw:
            differing += 1
            explained += explained_by_late_auth(json.loads(raw))
    differing += sum(1 for event_id in stream_by_id if event_id not in batch_by_id)
    return _tally(differing, explained)


def _explain_recon(
    stream: Sequence[bytes], batch: Sequence[bytes], late_events: list[dict[str, Any]]
) -> dict[str, int]:
    late_groups = {e["auth_id"] for e in late_events}
    differing = _only(stream, batch) + _only(batch, stream)
    explained = sum(1 for record in differing if json.loads(record)["auth_id"] in late_groups)
    return _tally(len(differing), explained)


def explain(
    stream: Outputs, batch_all: Outputs, late: Sequence[bytes], cfg: Config
) -> dict[str, dict[str, int]]:
    """Count the differences between the stream and the batch that included late events.

    Counting units differ: a decision is counted once per event id (it differs when its id is
    in only one side or its record differs), a recon difference once per record (the multiset
    symmetric difference).

    A differing decision is explained iff the same account has a late auth that precedes it in
    (event_time, event_id) order and has event_time > decision_time - long_window_ms: the
    features look back only over that window, so only such an auth can change them. A decision
    only the batch has is explained iff it is itself a late event; one only the stream has is
    never explained. A recon record is explained iff its auth or one of its settlements is a
    late event.
    """
    late_events = [json.loads(record)["event"] for record in late]
    return {
        "decisions": _explain_decisions(stream.decisions, batch_all.decisions, late_events, cfg),
        "recon": _explain_recon(stream.recon, batch_all.recon, late_events),
    }


def report(
    stream: Outputs,
    batch_excl: Outputs,
    batch_all: Outputs,
    late: Sequence[bytes],
    cfg: Config,
) -> dict[str, Any]:
    def side(name: str) -> dict[str, int]:
        want: tuple[bytes, ...] = getattr(stream, name)
        got: tuple[bytes, ...] = getattr(batch_excl, name)
        return {"stream": len(want), "batch": len(got), "mismatches": mismatches(want, got)}

    return {
        "excluding_late": {"decisions": side("decisions"), "recon": side("recon")},
        "including_late": explain(stream, batch_all, late, cfg),
        "late_events": len(late),
    }
