from collections import Counter
from dataclasses import dataclass

from weir.reference.runtime import Outputs

TOPIC_FIELDS = ("decisions", "recon", "late", "dlq")


@dataclass
class Report:
    equal: bool
    per_topic: dict[str, tuple[int, int]]
    missing: dict[str, list[bytes]]
    unexpected: dict[str, list[bytes]]


def _first(counter: Counter[bytes], limit: int) -> list[bytes]:
    return sorted(counter.elements())[:limit]


def diff(expected: Outputs, actual: Outputs, limit: int = 5) -> Report:
    """Compare as per-topic multisets; `per_topic` holds (expected, actual) counts."""
    per_topic: dict[str, tuple[int, int]] = {}
    missing: dict[str, list[bytes]] = {}
    unexpected: dict[str, list[bytes]] = {}
    for name in TOPIC_FIELDS:
        want: tuple[bytes, ...] = getattr(expected, name)
        got: tuple[bytes, ...] = getattr(actual, name)
        per_topic[name] = (len(want), len(got))
        want_count, got_count = Counter(want), Counter(got)
        lacking = want_count - got_count
        extra = got_count - want_count
        if lacking:
            missing[name] = _first(lacking, limit)
        if extra:
            unexpected[name] = _first(extra, limit)
    return Report(not missing and not unexpected, per_topic, missing, unexpected)
