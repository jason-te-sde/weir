import json
import random
from collections import defaultdict

import pytest

from tests.oracles import oracle_decisions, oracle_recon
from weir.core.decode import decode
from weir.core.model import Auth, ProducedRecord, Settle
from weir.reference.runtime import Outputs, run

from .conftest import CFG2H


def test_interleaving_does_not_matter(
    default_scenario: tuple[ProducedRecord, ...], default_outputs: Outputs
) -> None:
    rng = random.Random(7)
    queues: dict[int, list[ProducedRecord]] = defaultdict(list)
    for rec in default_scenario:
        queues[rec.partition].append(rec)
    shuffled: list[ProducedRecord] = []
    while queues:
        partition = rng.choice(sorted(queues))
        shuffled.append(queues[partition].pop(0))
        if not queues[partition]:
            del queues[partition]
    assert shuffled != list(default_scenario)
    assert run(shuffled, CFG2H) == default_outputs


def test_reference_matches_oracles(
    default_scenario: tuple[ProducedRecord, ...], default_outputs: Outputs
) -> None:
    by_account: dict[str, list[Auth]] = defaultdict(list)
    by_auth_id: dict[str, tuple[list[Auth], list[Settle]]] = defaultdict(lambda: ([], []))
    seen: set[str] = set()
    for rec in default_scenario:
        item = decode(rec.value, rec.arrival_time, CFG2H)
        if not isinstance(item, (Auth, Settle)):
            continue
        if item.event_id in seen:
            continue
        seen.add(item.event_id)
        if item.arrival_time - item.event_time > CFG2H.allowed_lateness_ms:
            continue
        if isinstance(item, Auth):
            by_account[item.account_id].append(item)
            by_auth_id[item.auth_id][0].append(item)
        else:
            by_auth_id[item.auth_id][1].append(item)

    expected_decisions = [
        d for auths in by_account.values() for d in oracle_decisions(auths, CFG2H)
    ]
    expected_recon = [
        r for auths, settles in by_auth_id.values() for r in oracle_recon(auths, settles, CFG2H)
    ]
    assert default_outputs.decisions == tuple(sorted(expected_decisions))
    assert default_outputs.recon == tuple(sorted(expected_recon))


def test_no_behind_watermark_in_reference(default_outputs: Outputs) -> None:
    reasons = {json.loads(b)["reason"] for b in default_outputs.late}
    assert reasons == {"late"}


def test_outputs_are_sorted(default_outputs: Outputs) -> None:
    for out in (
        default_outputs.decisions,
        default_outputs.recon,
        default_outputs.late,
        default_outputs.dlq,
    ):
        assert list(out) == sorted(out)


def test_a_partition_whose_offsets_do_not_ascend_is_refused() -> None:
    first = ProducedRecord(0, 1, 10, b"{}")
    second = ProducedRecord(0, 0, 20, b"{}")
    with pytest.raises(ValueError, match=r"offset 0 of partition 0.*offset 1"):
        run([first, second], CFG2H)
