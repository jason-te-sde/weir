import json
from collections import defaultdict
from collections.abc import Iterator

import pytest

from tests.drivers import run_accounts, run_recon
from weir.core.config import Config
from weir.core.decode import decode
from weir.core.model import Auth, Heartbeat, ProducedRecord, Rejected, Settle
from weir.flink.settings import CHECKPOINT_TIMEOUT_MS
from weir.gen.ingest import partition_for
from weir.gen.scenario import ScenarioSpec, generate
from weir.reference.runtime import Outputs, run

from .conftest import CFG2H

BASE = 1_767_225_600_000
HOUR = 3_600_000
DAY = 86_400_000
LATE_LIMIT = 7_200_000
# On the three-machine soak the final flush heartbeat fired about 40,000 account timers across the
# two account subtasks, and the checkpoint barrier behind them waited 92 to 115 s in the runs that
# passed: about 5 ms per timer if they split evenly, each a round trip to the Python worker with
# one-element bundles (docs/design/0013). 6 ms leaves a margin for an uneven split.
MS_PER_TIMER = 6


def _decoded(
    records: tuple[ProducedRecord, ...],
) -> Iterator[tuple[ProducedRecord, Auth | Settle | Heartbeat | Rejected]]:
    for rec in records:
        yield rec, decode(rec.value, rec.arrival_time, CFG2H)


def _lag(event: Auth | Settle) -> int:
    return event.arrival_time - event.event_time


def test_partition_for_is_sha256_prefix_modulo() -> None:
    import hashlib

    for account in ("acct-0001", "acct-hot", "x"):
        expected = int(hashlib.sha256(account.encode()).hexdigest()[:8], 16) % 4
        assert partition_for(account, 4) == expected
    assert partition_for("acct-0001", 1) == 0


def test_same_seed_same_bytes(default_scenario: tuple[ProducedRecord, ...]) -> None:
    assert generate(ScenarioSpec(1), CFG2H) == default_scenario


def test_different_seed_differs(default_scenario: tuple[ProducedRecord, ...]) -> None:
    assert generate(ScenarioSpec(2), CFG2H) != default_scenario


def test_arrival_monotone_and_offsets_dense_per_partition(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    keys = [(r.partition, r.offset) for r in default_scenario]
    assert keys == sorted(keys), "records are not sorted by (partition, offset)"
    by_partition: dict[int, list[ProducedRecord]] = defaultdict(list)
    for rec in default_scenario:
        by_partition[rec.partition].append(rec)
    assert sorted(by_partition) == [0, 1, 2, 3]
    for partition, recs in by_partition.items():
        assert [r.offset for r in recs] == list(range(len(recs))), partition
        arrivals = [r.arrival_time for r in recs]
        assert arrivals == sorted(arrivals), f"arrival decreases on partition {partition}"


def test_accounts_stay_on_their_partition(default_scenario: tuple[ProducedRecord, ...]) -> None:
    for rec, item in _decoded(default_scenario):
        if isinstance(item, (Auth, Settle)):
            assert rec.partition == partition_for(item.account_id, 4), item.event_id


def test_lateness_ranges(default_scenario: tuple[ProducedRecord, ...]) -> None:
    lags = [_lag(i) for _, i in _decoded(default_scenario) if isinstance(i, (Auth, Settle))]
    on_time = [x for x in lags if x <= CFG2H.allowed_lateness_ms]
    late = [x for x in lags if x > CFG2H.allowed_lateness_ms]
    assert min(lags) >= 0
    assert max(lags) <= LATE_LIMIT
    assert on_time and late
    assert len(late) < len(on_time) / 5, "late events should be the minority"


def test_event_ids_are_unique_across_accounts(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    accounts: dict[str, set[str]] = defaultdict(set)
    for _, item in _decoded(default_scenario):
        if isinstance(item, (Auth, Settle)):
            accounts[item.event_id].add(item.account_id)
    assert all(len(v) == 1 for v in accounts.values())


def test_size_is_between_40k_and_60k_records(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    assert 40_000 <= len(default_scenario) <= 60_000, len(default_scenario)


def test_heartbeats_every_interval_and_final_flush(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    spec = ScenarioSpec(1)
    beats: dict[int, list[int]] = defaultdict(list)
    max_event_time = 0
    for rec, item in _decoded(default_scenario):
        if isinstance(item, Heartbeat):
            beats[rec.partition].append(rec.arrival_time)
            assert rec.value == b'{"schema_version":1,"type":"heartbeat"}'
        elif isinstance(item, (Auth, Settle)):
            max_event_time = max(max_event_time, item.event_time)
    flush = (
        max_event_time
        + CFG2H.long_window_ms
        + CFG2H.cleanup_grid_ms
        + CFG2H.settle_window_ms
        + CFG2H.allowed_lateness_ms
        + 2
    )
    last_data = max(
        r.arrival_time for r, i in _decoded(default_scenario) if not isinstance(i, Heartbeat)
    )
    for partition in range(4):
        times = beats[partition]
        assert times[-1] == flush, partition
        periodic = times[:-1]
        expected = list(
            range(BASE + spec.heartbeat_every_ms, last_data + 1, spec.heartbeat_every_ms)
        )
        assert periodic == expected, partition
        last = [r for r in default_scenario if r.partition == partition][-1]
        assert last.arrival_time == flush


def test_timers_left_for_the_final_flush_fit_well_inside_the_checkpoint_timeout(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    # A watermark advance fires every timer it passes before the operator reads the checkpoint
    # barrier behind it (docs/design/0013). Even if one subtask had all of them, the timers that
    # only the final flush fires must take at most a quarter of the checkpoint timeout.
    flush = max(r.arrival_time for r in default_scenario)
    last_regular = min(
        max(r.arrival_time for r in default_scenario if r.partition == p and r.arrival_time < flush)
        for p in range(ScenarioSpec(1).partitions)
    )
    watermark = last_regular - CFG2H.allowed_lateness_ms - 1
    events = [e for _, e in _decoded(default_scenario) if isinstance(e, (Auth, Settle))]
    accounts = run_accounts(events, CFG2H)
    recons = run_recon(accounts.forwards, CFG2H)
    final = flush - CFG2H.allowed_lateness_ms - 1
    assert max(t for run_ in (accounts, recons) for _, t in run_.timers) <= final
    left = sum(1 for run_ in (accounts, recons) for _, t in run_.timers if t > watermark)
    assert left * MS_PER_TIMER <= CHECKPOINT_TIMEOUT_MS // 4, (
        f"{left} timers left for the final flush: about {left * MS_PER_TIMER / 1000:.0f} s "
        f"ahead of a checkpoint barrier, against a {CHECKPOINT_TIMEOUT_MS / 1000:.0f} s timeout"
    )


def test_flush_too_far_ahead_raises() -> None:
    with pytest.raises(ValueError, match=r"log\.message\.timestamp\.after\.max\.ms"):
        generate(ScenarioSpec(1), CFG2H, now_ms=1_767_225_600_000)


def _auths_by_account(
    records: tuple[ProducedRecord, ...],
) -> dict[str, list[tuple[ProducedRecord, Auth]]]:
    out: dict[str, list[tuple[ProducedRecord, Auth]]] = defaultdict(list)
    for rec, item in _decoded(records):
        if isinstance(item, Auth):
            out[item.account_id].append((rec, item))
    return out


def _missing(checks: dict[str, bool]) -> list[str]:
    return [name for name, ok in checks.items() if not ok]


def test_every_required_case_appears(
    default_scenario: tuple[ProducedRecord, ...], default_outputs: Outputs
) -> None:
    decisions = [json.loads(b) for b in default_outputs.decisions]
    recon = [json.loads(b) for b in default_outputs.recon]
    dlq = [json.loads(b) for b in default_outputs.dlq]
    checks: dict[str, bool] = {}

    seen_decisions = {d["decision"] for d in decisions}
    for value in ("approve", "review", "decline"):
        checks[f"decision {value}"] = value in seen_decisions
    seen_rules = {r for d in decisions for r in d["rules"]}
    for rule in ("velocity", "amount_spike", "merchant_fanout", "hard_cap"):
        checks[f"rule {rule}"] = rule in seen_rules
    seen_outcomes = {r["outcome"] for r in recon}
    for outcome in (
        "matched",
        "amount_mismatch",
        "unsettled",
        "orphan_settlement",
        "extra_settlement",
    ):
        checks[f"recon outcome {outcome}"] = outcome in seen_outcomes
    seen_reasons = {d["reason"] for d in dlq}
    for reason in (
        "not_utf8",
        "malformed_json",
        "not_an_object",
        "unknown_type",
        "unsupported_schema_version",
        "missing_field",
        "wrong_type",
        "bad_amount",
        "unsupported_currency",
        "implausible_event_time",
        "duplicate",
    ):
        checks[f"dlq reason {reason}"] = reason in seen_reasons

    first: dict[str, tuple[ProducedRecord, Auth | Settle]] = {}
    dup_on_time = dup_late = conflicting = late_settle = False
    for rec, item in _decoded(default_scenario):
        if not isinstance(item, (Auth, Settle)):
            continue
        if item.event_id not in first:
            first[item.event_id] = (rec, item)
            if isinstance(item, Settle) and _lag(item) > CFG2H.allowed_lateness_ms:
                late_settle = True
            continue
        original_rec, original = first[item.event_id]
        if item.account_id == original.account_id and rec.value != original_rec.value:
            conflicting = True
        elif rec.value == original_rec.value:
            if _lag(original) > CFG2H.allowed_lateness_ms:
                dup_late = True
            else:
                dup_on_time = True
    checks["duplicate of an on-time event"] = dup_on_time
    checks["duplicate of a late event"] = dup_late
    checks["conflicting duplicate"] = conflicting
    checks["late settlement"] = late_settle

    tie = one_hour = one_day = hot = False
    for items in _auths_by_account(default_scenario).values():
        times = sorted(a.event_time for _, a in items)
        by_time: dict[int, list[str]] = defaultdict(list)
        for _, a in items:
            by_time[a.event_time].append(a.event_id)
        for ids in by_time.values():
            distinct = list(dict.fromkeys(ids))
            if len(distinct) >= 2 and distinct == sorted(distinct, reverse=True):
                tie = True
        stamps = set(times)
        one_hour = one_hour or any(t + HOUR in stamps for t in stamps)
        one_day = one_day or any(t + DAY in stamps for t in stamps)
        hot = hot or any(times[i + 1_999] - times[i] < HOUR for i in range(len(times) - 1_999))
    checks["two auths of one account with equal event_time in descending event_id order"] = tie
    checks["auth pair exactly 1 h apart"] = one_hour
    checks["auth pair exactly 24 h apart"] = one_day
    checks["hot account with 2,000 auths in one hour"] = hot

    missing = _missing(checks)
    assert not missing, f"scenario lacks: {missing}"


def test_flush_waits_for_the_longer_of_the_long_window_and_the_dedup_horizon() -> None:
    cfg = Config(settle_window_ms=7_200_000, dedup_horizon_ms=2 * DAY)
    now = 4_000_000_000_000
    records = generate(ScenarioSpec(1, accounts=20), cfg, now_ms=now)
    max_event_time = max(
        item.event_time
        for _, item in _decoded_with(records, cfg)
        if isinstance(item, (Auth, Settle))
    )
    flush = max_event_time + 2 * DAY + cfg.cleanup_grid_ms + 7_200_000 + cfg.allowed_lateness_ms + 2
    assert {r.arrival_time for r in records if r.partition == 0}.issuperset({flush})
    assert max(r.arrival_time for r in records) == flush


def _decoded_with(
    records: tuple[ProducedRecord, ...], cfg: Config
) -> Iterator[tuple[ProducedRecord, Auth | Settle | Heartbeat | Rejected]]:
    for rec in records:
        yield rec, decode(rec.value, rec.arrival_time, cfg)


def test_anomalies_off_leaves_only_normal_disorder() -> None:
    records = generate(ScenarioSpec(1, accounts=60, anomalies=False), CFG2H)
    out = run(records, CFG2H)
    assert out.late == () and out.dlq == ()
    seen: set[str] = set()
    for _, item in _decoded(records):
        if isinstance(item, (Auth, Settle)):
            assert item.event_id not in seen, "a duplicate"
            seen.add(item.event_id)
            assert 0 <= _lag(item) <= CFG2H.allowed_lateness_ms
        assert not isinstance(item, Rejected)
    assert not any(
        i.account_id in {"acct-hot", "acct-late"}
        for _, i in _decoded(records)
        if isinstance(i, (Auth, Settle))
    )


def test_anomalies_default_to_on_and_do_not_change_the_seeded_bytes(
    default_scenario: tuple[ProducedRecord, ...],
) -> None:
    assert ScenarioSpec(1).anomalies is True
    assert generate(ScenarioSpec(1, anomalies=True), CFG2H) == default_scenario


def test_auths_per_account_sets_the_size() -> None:
    records = generate(
        ScenarioSpec(1, accounts=100, anomalies=False, auths_per_account=(3, 3)), CFG2H
    )
    auths = [i for _, i in _decoded(records) if isinstance(i, Auth)]
    assert len(auths) == 300
