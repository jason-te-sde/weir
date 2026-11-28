"""The quickstart demo: a small scenario through the running stack, summarised for a reader."""

import json
from collections.abc import Sequence

from weir.gen.scenario import ScenarioSpec
from weir.harness.compare import Report

DEMO_SPEC = ScenarioSpec(seed=7, accounts=100, duration_ms=1_800_000)
# Records per second the demo replays at. All at once, a slow machine falls behind and its
# checkpoints expire (docs/testing.md); a paced replay keeps the job inside its limits.
DEMO_PRODUCE_RATE = 30.0
SAMPLE_COUNT = 5
_RISK_ORDER = {"decline": 0, "review": 1, "approve": 2}


def sample_decisions(decisions: Sequence[bytes], count: int = SAMPLE_COUNT) -> list[bytes]:
    """Pick `count` decisions: the riskiest outcomes first, then the earliest of the rest.

    The pick depends only on the records, not on their order, so the demo shows the same lines
    on every run of the same scenario.
    """
    ranked = sorted(
        ((json.loads(raw), raw) for raw in decisions),
        key=lambda pair: (pair[0]["event_time"], pair[0]["event_id"]),
    )
    chosen: list[bytes] = []
    for outcome in _RISK_ORDER:
        first = next((raw for doc, raw in ranked if doc["decision"] == outcome), None)
        if first is not None and len(chosen) < count:
            chosen.append(first)
    chosen += [raw for _doc, raw in ranked if raw not in chosen][: max(0, count - len(chosen))]
    return chosen


def describe_decision(raw: bytes) -> str:
    """One line for a decision record: outcome, account, event, amount, rules, a feature."""
    doc = json.loads(raw)
    dollars, cents = divmod(doc["amount_minor"], 100)
    rules = ",".join(doc["rules"]) or "none"
    return (
        f"{doc['decision']}  {doc['account_id']}  event {doc['event_id']}  "
        f"amount {dollars}.{cents:02d} USD  rules {rules}  count_1h {doc['features']['count_1h']}"
    )


def format_counts(report: Report) -> list[str]:
    """One line per output topic with the committed count; a difference names the expected one."""
    lines = []
    for name, (expected, committed) in report.per_topic.items():
        suffix = "" if expected == committed else f" (reference expects {expected})"
        lines.append(f"weir.{name}: {committed} records{suffix}")
    return lines
