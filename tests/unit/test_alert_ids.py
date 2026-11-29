import json

import pytest

from weir.alerts.ids import alert_for, expected_alerts
from weir.core.codec import canonical
from weir.reference.runtime import Outputs


def _decision(decision: str) -> bytes:
    return canonical({"auth_id": "a1", "decision": decision})


def _recon(outcome: str) -> bytes:
    return canonical({"auth_id": "a1", "outcome": outcome})


@pytest.mark.parametrize("decision", ["approve"])
def test_an_approved_decision_raises_no_alert(decision: str) -> None:
    assert alert_for("weir.decisions", _decision(decision)) is None


@pytest.mark.parametrize("decision", ["review", "decline"])
def test_review_and_decline_decisions_raise_an_alert(decision: str) -> None:
    alert = alert_for("weir.decisions", _decision(decision))
    assert alert is not None
    body = json.loads(alert)
    assert body["kind"] == "weir.decisions"
    assert body["record"] == {"auth_id": "a1", "decision": decision}
    assert len(body["alert_id"]) == 32


def test_a_matched_reconciliation_raises_no_alert() -> None:
    assert alert_for("weir.recon", _recon("matched")) is None


@pytest.mark.parametrize(
    "outcome",
    ["amount_mismatch", "unsettled", "orphan_settlement", "extra_settlement", "duplicate_auth"],
)
def test_every_other_reconciliation_outcome_raises_an_alert(outcome: str) -> None:
    assert alert_for("weir.recon", _recon(outcome)) is not None


def test_the_alert_id_is_stable_and_differs_between_topics() -> None:
    record = canonical({"auth_id": "a1", "decision": "review", "outcome": "amount_mismatch"})
    first = alert_for("weir.decisions", record)
    assert alert_for("weir.decisions", record) == first
    other = alert_for("weir.recon", record)
    assert first is not None and other is not None
    assert json.loads(first)["alert_id"] != json.loads(other)["alert_id"]


def test_a_topic_without_alerts_is_refused_with_its_name() -> None:
    with pytest.raises(ValueError, match="weir.late"):
        alert_for("weir.late", b"{}")


def test_expected_alerts_collects_the_ids_of_both_topics() -> None:
    outputs = Outputs(
        decisions=(_decision("approve"), _decision("review"), _decision("decline")),
        recon=(_recon("matched"), _recon("amount_mismatch")),
        late=(b"{}",),
        dlq=(b"{}",),
    )
    ids = expected_alerts(outputs)
    assert len(ids) == 3
    review = alert_for("weir.decisions", _decision("review"))
    assert review is not None
    assert json.loads(review)["alert_id"] in ids
