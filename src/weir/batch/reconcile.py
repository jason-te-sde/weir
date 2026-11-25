"""Compare the stream's outputs with the batch recomputation.

Excluding late events the two must be equal. Including them, every difference must be
explained by a late event: a late event is the only thing the stream ignores and the batch
(run with `exclude_late=False`) does not.
"""

import json
from collections import Counter, defaultdict
from collections.abc import Sequence
from typing import Any

from weir.core.config import Config
from weir.reference.runtime import Outputs


def _mismatches(left: Sequence[bytes], right: Sequence[bytes]) -> int:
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
    batch_docs = [json.loads(r) for r in batch]
    batch_by_id = {d["event_id"]: (d, r) for d, r in zip(batch_docs, batch, strict=True)}
    late_by_id = {e["event_id"]: e for e in late_events}

    # Every auth the batch saw, late or not, per account in the full order.
    ordered: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for doc in batch_docs:
        ordered[doc["account_id"]].append((doc["event_time"], doc["event_id"]))
    late_auths: dict[str, list[tuple[int, str]]] = defaultdict(list)
    for event in late_events:
        if event["type"] == "auth":
            late_auths[event["account_id"]].append((event["event_time"], event["event_id"]))
            if (event["event_time"], event["event_id"]) not in ordered[event["account_id"]]:
                ordered[event["account_id"]].append((event["event_time"], event["event_id"]))
    for entries in ordered.values():
        entries.sort()

    def predecessor(account: str, key: tuple[int, str]) -> str | None:
        before = [entry for entry in ordered[account] if entry < key]
        return before[-1][1] if before else None

    def explained_by_late_auth(doc: dict[str, Any]) -> bool:
        account, time = doc["account_id"], doc["event_time"]
        if any(t < time and time - t < cfg.long_window_ms for t, _ in late_auths.get(account, [])):
            return True
        previous = predecessor(account, (time, doc["event_id"]))
        return previous in late_by_id and late_by_id[previous]["event_time"] < time

    differing = explained = 0
    for event_id, (doc, raw) in batch_by_id.items():
        if event_id not in stream_by_id:
            differing += 1
            explained += event_id in late_by_id
        elif stream_by_id[event_id] != raw:
            differing += 1
            explained += explained_by_late_auth(doc)
    for event_id in stream_by_id:
        if event_id not in batch_by_id:
            differing += 1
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

    A decision differs when its event id is in only one side or its record differs. It is
    explained when the same account has a late auth that is earlier by event time and either
    within the long window of it or its immediate predecessor in the full order; a decision
    only the batch has is explained when it is itself a late event. A recon record differs when
    it is in only one side (counted per record) and is explained when its auth or one of its
    settlements is a late event.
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
        return {"stream": len(want), "batch": len(got), "mismatches": _mismatches(want, got)}

    return {
        "excluding_late": {"decisions": side("decisions"), "recon": side("recon")},
        "including_late": explain(stream, batch_all, late, cfg),
        "late_events": len(late),
    }
