import hashlib
import json

from weir.core.codec import canonical
from weir.reference.runtime import Outputs

DECISIONS = "weir.decisions"
RECON = "weir.recon"
_ALERTING_DECISIONS = frozenset({"review", "decline"})


def alert_for(topic: str, record: bytes) -> bytes | None:
    """The alert for one output record, or None when the record needs none.

    The id depends only on the topic and the record bytes, so publishing the same record twice
    yields the same id and a consumer can drop the repeat.
    """
    body = json.loads(record)
    if topic == DECISIONS:
        needs_alert = body["decision"] in _ALERTING_DECISIONS
    elif topic == RECON:
        needs_alert = body["outcome"] != "matched"
    else:
        raise ValueError(f"topic {topic!r} has no alerts; expected {DECISIONS!r} or {RECON!r}")
    if not needs_alert:
        return None
    alert_id = hashlib.sha256(topic.encode() + b"\n" + record).hexdigest()[:32]
    return canonical({"alert_id": alert_id, "kind": topic, "record": body})


def expected_alerts(outputs: Outputs) -> set[str]:
    """The alert ids a correct pipeline must end up delivering for these outputs."""
    ids: set[str] = set()
    for topic, records in ((DECISIONS, outputs.decisions), (RECON, outputs.recon)):
        for record in records:
            alert = alert_for(topic, record)
            if alert is not None:
                ids.add(json.loads(alert)["alert_id"])
    return ids
